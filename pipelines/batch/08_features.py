"""
S6.1b — RQ2 Forecasting Feature Table on Full Grid with Target-Slot & LODO Historical Profile (`pipelines/batch/08_features.py`).

Updates per REVIEW #5:
  - Adds target-slot historical profiles `hist_r_h1` (slot `t+1`) and `hist_r_h2` (slot `t+2`)
    with fallback flags `hist_h1_fallback`, `hist_h2_fallback`.
  - Computes ALL historical features (`hist_r_t`, `hist_r_h1`, `hist_r_h2`, and cell-mean fallback)
    using **leave-one-day-out (LODO)** on TRAIN rows (`date_vn <= splits.train_end`), requiring
    `n_other_days >= temporal.min_profile_days` (3), using pure Spark SQL array functions.
  - VAL and TEST rows use the train-only historical profile (`data/lake/baselines/hist_profile/`).
  - Lags (`t-1`, `t-2`) and leads (`t+1`, `t+2`) built STRICTLY via join on `global_slot +/- k`.

Outputs:
  - `data/lake/features/` (Parquet, partitioned by `split`)
  - `results/rq2/features_summary.json`
"""
from __future__ import annotations

import math
import os
import sys
import time
from pathlib import Path
from typing import List, Set, Tuple

from pyspark.sql import Column, SparkSession, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import _git_sha, write_result


def _cell_center(cell_id: str, lat_min: float, lng_min: float, step: float) -> Tuple[float, float]:
    _, r_str, c_str = cell_id.split("_")
    return round(lat_min + (int(r_str) + 0.5) * step, 6), round(lng_min + (int(c_str) + 0.5) * step, 6)


def _point_in_polygon(x: float, y: float, polygon: List[List[float]]) -> bool:
    pts = polygon[:-1] if polygon[0] == polygon[-1] else polygon
    inside = False
    n = len(pts)
    for i in range(n):
        x1, y1 = float(pts[i][0]), float(pts[i][1])
        x2, y2 = float(pts[(i + 1) % n][0]), float(pts[(i + 1) % n][1])
        if (y1 > y) != (y2 > y):
            x_int = x1 + (y - y1) * (x2 - x1) / (y2 - y1)
            if x < x_int:
                inside = not inside
    return inside


def _dist_point_to_polygon_km(lng: float, lat: float, polygon: List[List[float]]) -> float:
    if _point_in_polygon(lng, lat, polygon):
        return 0.0
    pts = polygon[:-1] if polygon[0] == polygon[-1] else polygon
    km_per_deg_lat = 110.61
    km_per_deg_lng = 111.32 * math.cos(math.radians(lat))
    px, py = lng * km_per_deg_lng, lat * km_per_deg_lat
    min_d = float("inf")
    n = len(pts)
    for i in range(n):
        ax, ay = float(pts[i][0]) * km_per_deg_lng, float(pts[i][1]) * km_per_deg_lat
        bx, by = float(pts[(i + 1) % n][0]) * km_per_deg_lng, float(pts[(i + 1) % n][1]) * km_per_deg_lat
        abx, aby = bx - ax, by - ay
        ab_len2 = abx * abx + aby * aby
        if ab_len2 == 0.0:
            d = math.hypot(px - ax, py - ay)
        else:
            t = max(0.0, min(1.0, ((px - ax) * abx + (py - ay) * aby) / ab_len2))
            d = math.hypot(px - (ax + t * abx), py - (ay + t * aby))
        if d < min_d:
            min_d = d
    return round(min_d, 4)


def _lodo_median_expr(arr_col_name: str, date_col_name: str, min_days: int) -> Column:
    """
    Pure Spark SQL Catalyst expression: given an array of struct(d: string, r: double)
    from all train days in (cell_id, day_type, slot_15m), filters out d == date_col_name,
    requires size >= min_days, sorts r values, and returns exact median (else NULL).
    """
    filtered = f"array_sort(transform(filter(`{arr_col_name}`, x -> x.d != `{date_col_name}`), x -> x.r))"
    return F.expr(
        f"CASE WHEN `{arr_col_name}` IS NULL OR size({filtered}) < {min_days} THEN NULL "
        f"WHEN size({filtered}) % 2 = 1 THEN element_at({filtered}, cast((size({filtered}) + 1) / 2 as int)) "
        f"ELSE 0.5 * (element_at({filtered}, cast(size({filtered}) / 2 as int)) + "
        f"element_at({filtered}, cast(size({filtered}) / 2 + 1 as int))) END"
    )


def main() -> None:
    t0 = time.time()
    run_git_sha = _git_sha()
    cfg = load_config()

    cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    seg_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    hp_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "hist_profile"
    feat_dir = REPO_ROOT / cfg["paths"]["lake_features"]

    sp = cfg["spatial"]
    th = cfg["thresholds"]
    temp = cfg["temporal"]
    fc = cfg["forecasting"]
    cal = cfg["calendar"]
    splits = cfg["splits"]

    lat_min, lng_min, step = float(sp["lat_min"]), float(sp["lng_min"]), float(sp["grid_deg_step"])
    min_dist_m = float(th["min_cell_slot_dist_m"])
    cong_th = float(th["moderate_min"])
    terminal_dwell_share_th = float(th["terminal_cell_dwell_share"])
    ring_km = float(th["rq4_ring_km"])
    min_train_slots = int(fc["min_train_slots_per_cell"])
    min_target_buses = int(fc["min_target_buses"])
    min_profile_days = int(temp["min_profile_days"])  # 3
    start_h = int(temp["service_start_hour"])         # 5
    end_h = int(temp["service_end_hour"])             # 22

    train_start, train_end = str(splits["train_start"]), str(splits["train_end"])
    val_start, val_end = str(splits["val_start"]), str(splits["val_end"])
    test_start, test_end = str(splits["test_start"]), str(splits["test_end"])
    test_event_dates = set(splits["test_strata"]["test_event"])
    test_holiday_dates = set(splits["test_strata"]["test_holiday"])
    holidays: Set[str] = {h["date"] for h in cal["public_holidays"]}
    parade_dates: Set[str] = {e["date"] for e in cal["parade_closure_events"]}
    polygon = cal["parade_closure_polygon_wgs84"]
    reg_start = str(cal["polygon_diversion_regime"]["start"])
    reg_end = str(cal["polygon_diversion_regime"]["end"])

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S6.1b-Features-LODO")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # ------------------------------------------------------------------
    # 1. Terminal flags & non-terminal v_ff cells
    # ------------------------------------------------------------------
    print("[S6.1b] Loading non-terminal v_ff cells & train-only hist_profile...")
    seg_no_out = spark.read.parquet(str(seg_dir)).filter(~F.col("is_outage_slot"))
    terminal_df = (
        seg_no_out.groupBy("cell_id")
        .agg(
            F.sum(F.when(F.col("is_dwell_seg") | F.col("is_layover"), F.col("dt_sec")).otherwise(0.0)).alias("dl_dt"),
            F.sum("dt_sec").alias("tot_dt"),
        )
        .withColumn("is_terminal_cell", (F.col("dl_dt") / F.col("tot_dt")) > F.lit(terminal_dwell_share_th))
        .select("cell_id", "is_terminal_cell")
    )
    ff_nt = (
        spark.read.parquet(str(ff_dir))
        .filter(F.col("v_ff_kmh").isNotNull())
        .select("cell_id", "v_ff_kmh", "ff_source")
        .join(F.broadcast(terminal_df), on="cell_id", how="left")
        .filter(~F.coalesce(F.col("is_terminal_cell"), F.lit(False)))
        .select("cell_id", "v_ff_kmh", "ff_source")
        .cache()
    )

    cs_obs = (
        spark.read.parquet(str(cs_dir))
        .filter(
            (~F.col("is_outage_slot"))
            & (F.col("total_dist_m") >= F.lit(min_dist_m))
            & (F.col("date_vn") >= F.lit(train_start))
            & (F.col("date_vn") <= F.lit(test_end))
        )
        .join(F.broadcast(ff_nt), on="cell_id", how="inner")
        .withColumn("r", F.col("v_sm_kmh") / F.col("v_ff_kmh"))
        .withColumn("day_index", F.datediff(F.to_date("date_vn"), F.to_date(F.lit(train_start))))
        .withColumn("global_slot", F.col("day_index") * F.lit(96) + F.col("slot_15m"))
        .cache()
    )
    rows_in = int(cs_obs.count())

    # Train-only eligible cells + full train cell sum/count (for LODO cell-mean fallback)
    train_obs = cs_obs.filter(F.col("date_vn") <= F.lit(train_end)).cache()
    elig_cells_df = (
        train_obs.groupBy("cell_id")
        .agg(
            F.count("*").alias("train_n_slots"),
            F.sum("r").alias("train_cell_sum_r"),
            F.avg("r").alias("train_cell_mean_r"),
        )
        .filter(F.col("train_n_slots") >= F.lit(min_train_slots))
        .cache()
    )
    elig_cell_ids = [str(r["cell_id"]) for r in elig_cells_df.select("cell_id").collect()]
    print(f"  Eligible forecasting cells (>= {min_train_slots} train slots, non-terminal): {len(elig_cell_ids):,}")

    # Per-(cell, date) sum & count in train for exact LODO cell-mean fallback
    train_cell_day_df = (
        train_obs.groupBy("cell_id", "date_vn")
        .agg(F.sum("r").alias("day_sum_r"), F.count("*").alias("day_cnt_r"))
    )

    # LODO array table: for each (cell_id, day_type, slot_15m) in TRAIN, collect struct(d, r)
    print(f"[S6.1b] Building LODO historical profile lookup (min_profile_days={min_profile_days})...")
    lodo_arr_df = (
        train_obs.join(F.broadcast(elig_cells_df.select("cell_id")), on="cell_id", how="inner")
        .groupBy("cell_id", "day_type", "slot_15m")
        .agg(F.collect_list(F.struct(F.col("date_vn").alias("d"), F.col("r").alias("r"))).alias("dr_arr"))
        .cache()
    )

    # Standard train-only hist_profile for VAL & TEST (from S3.2b baselines)
    hp_df = (
        spark.read.parquet(str(hp_dir))
        .select("cell_id", "day_type", "slot_15m", F.col("v_hist_median_kmh").alias("hist_v_sm_kmh"))
        .join(F.broadcast(ff_nt.select("cell_id", "v_ff_kmh")), on="cell_id", how="inner")
        .withColumn("hist_r", F.col("hist_v_sm_kmh") / F.col("v_ff_kmh"))
        .select("cell_id", "day_type", "slot_15m", "hist_r")
        .cache()
    )

    # Spatial zone & (row, col)
    cell_meta_rows = []
    for cid in elig_cell_ids:
        _, r_s, c_s = cid.split("_")
        clat, clng = _cell_center(cid, lat_min, lng_min, step)
        d_km = _dist_point_to_polygon_km(clng, clat, polygon)
        z = "polygon" if d_km == 0.0 else ("ring_1km" if d_km <= ring_km else "rest")
        cell_meta_rows.append((cid, int(r_s), int(c_s), z))
    cell_meta_df = spark.createDataFrame(cell_meta_rows, ["cell_id", "cell_row", "cell_col", "zone"]).cache()

    obs_elig = (
        cs_obs.join(F.broadcast(elig_cells_df.select("cell_id")), on="cell_id", how="inner")
        .join(F.broadcast(cell_meta_df.select("cell_id", "cell_row", "cell_col")), on="cell_id", how="inner")
        .select("cell_id", "cell_row", "cell_col", "global_slot", "r", "n_buses")
        .cache()
    )

    # ------------------------------------------------------------------
    # 2. 8-neighbor average r_t
    # ------------------------------------------------------------------
    print("[S6.1b] Computing 8-neighbor spatial average r_t...")
    offsets = [(dr, dc) for dr in (-1, 0, 1) for dc in (-1, 0, 1) if not (dr == 0 and dc == 0)]
    offsets_df = spark.createDataFrame(offsets, ["dr", "dc"])
    nbr8_df = (
        obs_elig.select("global_slot", "cell_row", "cell_col", "r")
        .crossJoin(F.broadcast(offsets_df))
        .withColumn("target_row", F.col("cell_row") + F.col("dr"))
        .withColumn("target_col", F.col("cell_col") + F.col("dc"))
        .groupBy("global_slot", "target_row", "target_col")
        .agg(F.avg("r").alias("nbr8_mean_r_t"))
        .withColumnRenamed("target_row", "cell_row")
        .withColumnRenamed("target_col", "cell_col")
    )

    # ------------------------------------------------------------------
    # 3. Full grid + global_slot +/- k joins + LODO hist (train) / standard hist (val+test)
    # ------------------------------------------------------------------
    print("[S6.1b] Building full grid & joining lags, leads, and LODO/train target-slot hist profiles...")
    dates_df = (
        cs_obs.select("date_vn", "day_index", "day_type")
        .distinct()
        .filter((F.col("date_vn") >= F.lit(train_start)) & (F.col("date_vn") <= F.lit(test_end)))
    )
    slots_list = list(range(start_h * 4, (end_h + 1) * 4))  # 20..91 (05:00..22:45; +2 <= 93, same day)
    slots_df = spark.createDataFrame([(s, s // 4) for s in slots_list], ["slot_15m", "hour_vn"])

    grid = (
        cell_meta_df.crossJoin(F.broadcast(dates_df))
        .crossJoin(F.broadcast(slots_df))
        .withColumn("global_slot", F.col("day_index") * F.lit(96) + F.col("slot_15m"))
        .withColumn("slot_h1", F.col("slot_15m") + F.lit(1))
        .withColumn("slot_h2", F.col("slot_15m") + F.lit(2))
        .join(F.broadcast(ff_nt.select("cell_id", "v_ff_kmh", "ff_source")), on="cell_id", how="inner")
        .join(F.broadcast(elig_cells_df.select("cell_id", "train_n_slots", "train_cell_sum_r", "train_cell_mean_r")), on="cell_id", how="inner")
    )

    # Join leads FIRST to filter to valid target rows
    obs_h1 = obs_elig.select(
        "cell_id", (F.col("global_slot") - F.lit(1)).alias("global_slot"),
        F.col("r").alias("target_r_h1"), F.col("n_buses").alias("target_n_buses_h1"),
    )
    obs_h2 = obs_elig.select(
        "cell_id", (F.col("global_slot") - F.lit(2)).alias("global_slot"),
        F.col("r").alias("target_r_h2"), F.col("n_buses").alias("target_n_buses_h2"),
    )
    grid_t = (
        grid.join(obs_h1, on=["cell_id", "global_slot"], how="left")
        .join(obs_h2, on=["cell_id", "global_slot"], how="left")
        .withColumn("target_valid_h1", F.col("target_r_h1").isNotNull() & (F.col("target_n_buses_h1") >= F.lit(min_target_buses)))
        .withColumn("target_valid_h2", F.col("target_r_h2").isNotNull() & (F.col("target_n_buses_h2") >= F.lit(min_target_buses)))
        .filter(F.col("target_valid_h1") | F.col("target_valid_h2"))
        .withColumn(
            "split",
            F.when(F.col("date_vn") <= F.lit(train_end), F.lit("train"))
            .when(F.col("date_vn") <= F.lit(val_end), F.lit("val"))
            .otherwise(F.lit("test")),
        )
    )

    # Split TRAIN vs VAL+TEST for LODO vs standard train hist profile
    g_train = (
        grid_t.filter(F.col("split") == F.lit("train"))
        .join(train_cell_day_df, on=["cell_id", "date_vn"], how="left")
        .withColumn(
            "fallback_cell_mean_r",
            (F.col("train_cell_sum_r") - F.coalesce(F.col("day_sum_r"), F.lit(0.0)))
            / (F.col("train_n_slots") - F.coalesce(F.col("day_cnt_r"), F.lit(0))),
        )
        .join(lodo_arr_df.withColumnRenamed("dr_arr", "arr_t"), on=["cell_id", "day_type", "slot_15m"], how="left")
        .join(
            lodo_arr_df.select("cell_id", "day_type", F.col("slot_15m").alias("slot_h1"), F.col("dr_arr").alias("arr_h1")),
            on=["cell_id", "day_type", "slot_h1"], how="left",
        )
        .join(
            lodo_arr_df.select("cell_id", "day_type", F.col("slot_15m").alias("slot_h2"), F.col("dr_arr").alias("arr_h2")),
            on=["cell_id", "day_type", "slot_h2"], how="left",
        )
        .withColumn("hist_r_t_raw", _lodo_median_expr("arr_t", "date_vn", min_profile_days))
        .withColumn("hist_r_h1_raw", _lodo_median_expr("arr_h1", "date_vn", min_profile_days))
        .withColumn("hist_r_h2_raw", _lodo_median_expr("arr_h2", "date_vn", min_profile_days))
        .drop("day_sum_r", "day_cnt_r", "arr_t", "arr_h1", "arr_h2")
    )

    g_val_test = (
        grid_t.filter(F.col("split") != F.lit("train"))
        .withColumn("fallback_cell_mean_r", F.col("train_cell_mean_r"))
        .join(hp_df.withColumnRenamed("hist_r", "hist_r_t_raw"), on=["cell_id", "day_type", "slot_15m"], how="left")
        .join(
            hp_df.select("cell_id", "day_type", F.col("slot_15m").alias("slot_h1"), F.col("hist_r").alias("hist_r_h1_raw")),
            on=["cell_id", "day_type", "slot_h1"], how="left",
        )
        .join(
            hp_df.select("cell_id", "day_type", F.col("slot_15m").alias("slot_h2"), F.col("hist_r").alias("hist_r_h2_raw")),
            on=["cell_id", "day_type", "slot_h2"], how="left",
        )
    )

    grid_hist = g_train.unionByName(g_val_test)

    # Join t, t-1, t-2 and 8-neighbor strictly on global_slot
    obs_t = obs_elig.select("cell_id", "global_slot", F.col("r").alias("r_t_raw"), F.col("n_buses").alias("n_buses_t_raw"))
    obs_l1 = obs_elig.select("cell_id", (F.col("global_slot") + F.lit(1)).alias("global_slot"), F.col("r").alias("r_lag1_raw"))
    obs_l2 = obs_elig.select("cell_id", (F.col("global_slot") + F.lit(2)).alias("global_slot"), F.col("r").alias("r_lag2_raw"))

    feat_df = (
        grid_hist
        .join(obs_t, on=["cell_id", "global_slot"], how="left")
        .join(obs_l1, on=["cell_id", "global_slot"], how="left")
        .join(obs_l2, on=["cell_id", "global_slot"], how="left")
        .join(nbr8_df, on=["global_slot", "cell_row", "cell_col"], how="left")
        .withColumn("hist_t_fallback", F.when(F.col("hist_r_t_raw").isNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("hist_h1_fallback", F.when(F.col("hist_r_h1_raw").isNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("hist_h2_fallback", F.when(F.col("hist_r_h2_raw").isNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("hist_r_t", F.coalesce(F.col("hist_r_t_raw"), F.col("fallback_cell_mean_r")))
        .withColumn("hist_r_h1", F.coalesce(F.col("hist_r_h1_raw"), F.col("fallback_cell_mean_r")))
        .withColumn("hist_r_h2", F.coalesce(F.col("hist_r_h2_raw"), F.col("fallback_cell_mean_r")))
        .withColumn("r_t_missing", F.when(F.col("r_t_raw").isNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("lag1_missing", F.when(F.col("r_lag1_raw").isNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("lag2_missing", F.when(F.col("r_lag2_raw").isNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("nbr8_missing", F.when(F.col("nbr8_mean_r_t").isNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("r_t", F.coalesce(F.col("r_t_raw"), F.col("hist_r_t")))
        .withColumn("r_lag1", F.coalesce(F.col("r_lag1_raw"), F.col("hist_r_t")))
        .withColumn("r_lag2", F.coalesce(F.col("r_lag2_raw"), F.col("hist_r_t")))
        .withColumn("nbr8_mean_r_t", F.coalesce(F.col("nbr8_mean_r_t"), F.col("hist_r_t")))
        .withColumn("n_buses_t", F.coalesce(F.col("n_buses_t_raw"), F.lit(0)))
        .withColumn(
            "day_type_idx",
            F.when(F.col("day_type") == F.lit("weekday"), F.lit(0))
            .when(F.col("day_type") == F.lit("sat"), F.lit(1))
            .otherwise(F.lit(2)),
        )
        .withColumn("is_holiday", F.when(F.col("date_vn").isin(list(holidays)), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("is_event", F.when(F.col("date_vn").isin(list(parade_dates)), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("is_diversion_regime", F.when(F.col("date_vn").between(reg_start, reg_end), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("target_congested_h1", F.when(F.col("target_r_h1") < F.lit(cong_th), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("target_congested_h2", F.when(F.col("target_r_h2") < F.lit(cong_th), F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "test_stratum",
            F.when(F.col("split") != F.lit("test"), F.lit("non_test"))
            .when(F.col("date_vn").isin(list(test_event_dates & test_holiday_dates)), F.lit("test_event_and_holiday"))
            .when(F.col("date_vn").isin(list(test_event_dates)), F.lit("test_event"))
            .when(F.col("date_vn").isin(list(test_holiday_dates)), F.lit("test_holiday"))
            .otherwise(F.lit("test_normal")),
        )
        .select(
            "cell_id", "date_vn", "slot_15m", "hour_vn", "global_slot",
            "zone", "v_ff_kmh", "ff_source", "day_type", "day_type_idx",
            "is_holiday", "is_event", "is_diversion_regime",
            "r_t", "r_lag1", "r_lag2", "r_t_missing", "lag1_missing", "lag2_missing",
            "n_buses_t", "nbr8_mean_r_t", "nbr8_missing",
            "hist_r_t", "hist_t_fallback", "hist_r_h1", "hist_h1_fallback", "hist_r_h2", "hist_h2_fallback",
            "target_r_h1", "target_n_buses_h1", "target_congested_h1", "target_valid_h1",
            "target_r_h2", "target_n_buses_h2", "target_congested_h2", "target_valid_h2",
            "split", "test_stratum",
        )
    )

    print(f"[S6.1b] Writing feature table to {feat_dir} (partitioned by split)...")
    feat_df.write.mode("overwrite").partitionBy("split").parquet(str(feat_dir))

    # Summary stats including LODO verification: MAE(hist_r_t vs r_t) on train vs val
    saved = spark.read.parquet(str(feat_dir))
    split_rows = (
        saved.groupBy("split")
        .agg(
            F.count("*").alias("n_rows"),
            F.min("date_vn").alias("min_date"),
            F.max("date_vn").alias("max_date"),
            F.sum(F.col("target_valid_h1").cast("int")).alias("n_valid_h1"),
            F.sum(F.col("target_valid_h2").cast("int")).alias("n_valid_h2"),
            F.avg(F.when(F.col("r_t_missing") == 0, F.abs(F.col("hist_r_t") - F.col("r_t")))).alias("mae_hist_vs_rt"),
            F.avg("hist_h1_fallback").alias("hist_h1_fb_rate"),
            F.avg("hist_h2_fallback").alias("hist_h2_fb_rate"),
        )
        .collect()
    )
    by_split = {
        str(r["split"]): {
            "n_rows": int(r["n_rows"]),
            "date_range": [str(r["min_date"]), str(r["max_date"])],
            "n_valid_h1": int(r["n_valid_h1"]),
            "n_valid_h2": int(r["n_valid_h2"]),
            "mae_hist_r_t_vs_obs_r_t": round(float(r["mae_hist_vs_rt"]), 4),
            "hist_h1_fallback_pct": round(100.0 * float(r["hist_h1_fb_rate"]), 2),
            "hist_h2_fallback_pct": round(100.0 * float(r["hist_h2_fb_rate"]), 2),
        }
        for r in split_rows
    }

    for df_c in [obs_elig, elig_cells_df, cell_meta_df, lodo_arr_df, hp_df, train_obs, cs_obs, ff_nt]:
        df_c.unpersist()
    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    write_result(
        "features_summary.json",
        {
            "eligible_cells_count": len(elig_cell_ids),
            "min_train_slots_per_cell": min_train_slots,
            "min_target_buses": min_target_buses,
            "min_profile_days_lodo": min_profile_days,
            "train_hist_mode": "leave_one_day_out",
            "val_test_hist_mode": "train_only_hist_profile",
            "by_split": by_split,
            "total_runtime_s": total_runtime_s,
        },
        script="pipelines/batch/08_features.py",
        input_ref="data/lake/cell_slot + data/lake/baselines/{free_flow,hist_profile} + data/lake/segments",
        date_range=[train_start, test_end],
        filters=f"non-terminal v_ff cells with >= {min_train_slots} train slots, LODO hist on train, global_slot +/- k join",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
        subdir="rq2",
        git_sha=run_git_sha,
    )
    print(f"[S6.1b] DONE in {total_runtime_s}s | splits={by_split}")


if __name__ == "__main__":
    main()
