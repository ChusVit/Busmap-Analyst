"""
S6.1 — RQ2 Forecasting Feature Table on Full Grid (`pipelines/batch/08_features.py`).

Anti-leakage & design (per PLAN.md S6.1–S6.2 & REVIEW #4):
  - Eligible cells: non-terminal cells with `v_ff` and `>= forecasting.min_train_slots_per_cell` (100)
    observed slots (`total_dist_m >= 150m`, `NOT is_outage_slot`) in TRAIN (`date_vn <= splits.train_end`).
  - Full grid: `cell_id x date_vn x slot_15m` (`hour_vn` in `service_start_hour..service_end_hour`, 05:00-22:00).
  - `global_slot = day_index * 96 + slot_15m`.
  - Lags (`t-1`, `t-2`) and leads (`t+1`, `t+2`) built STRICTLY via join on `global_slot +/- k`
    (NEVER row-order `lag()`/`lead()`).
  - Missing lags filled with train-only historical profile `hist_r_t` + explicit `*_missing` flags.
  - 8-neighbor spatial average `nbr8_mean_r_t` computed at time `t` from `(row, col)` of `cell_id`.
  - Retains rows where at least one horizon (`+15m` or `+30m`) has observed target with
    `target_n_buses >= forecasting.min_target_buses` (2).
  - Adds `zone` (`polygon`/`ring_1km`/`rest`), `is_diversion_regime` (`2025-04-18..2025-04-30`),
    `split` (`train`/`val`/`test`), and `test_stratum` for S6.3 stratified evaluation.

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
from typing import Dict, List, Set, Tuple

from pyspark.sql import SparkSession, functions as F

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
    start_h = int(temp["service_start_hour"])  # 5
    end_h = int(temp["service_end_hour"])      # 22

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
        SparkSession.builder.appName("CO5135-S6.1-Features")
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
    print("[S6.1] Loading non-terminal v_ff cells & train-only hist_profile...")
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

    # Observed cell-slots (non-outage, >= 150m, within train..test_end)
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

    # Select cells with >= min_train_slots_per_cell in TRAIN only (no leakage!)
    elig_cells_df = (
        cs_obs.filter(F.col("date_vn") <= F.lit(train_end))
        .groupBy("cell_id")
        .agg(
            F.count("*").alias("train_n_slots"),
            F.avg("r").alias("train_cell_mean_r"),
        )
        .filter(F.col("train_n_slots") >= F.lit(min_train_slots))
        .cache()
    )
    elig_cell_ids = [str(r["cell_id"]) for r in elig_cells_df.select("cell_id").collect()]
    print(f"  Eligible forecasting cells (>= {min_train_slots} train slots, non-terminal): {len(elig_cell_ids):,}")

    # Assign spatial zone & (row, col) to each eligible cell
    cell_meta_rows = []
    for cid in elig_cell_ids:
        _, r_s, c_s = cid.split("_")
        clat, clng = _cell_center(cid, lat_min, lng_min, step)
        d_km = _dist_point_to_polygon_km(clng, clat, polygon)
        z = "polygon" if d_km == 0.0 else ("ring_1km" if d_km <= ring_km else "rest")
        cell_meta_rows.append((cid, int(r_s), int(c_s), z))
    cell_meta_df = spark.createDataFrame(cell_meta_rows, ["cell_id", "cell_row", "cell_col", "zone"]).cache()

    # Train-only historical profile (from S3.2b baselines)
    hp_df = (
        spark.read.parquet(str(hp_dir))
        .select("cell_id", "day_type", "slot_15m", F.col("v_hist_median_kmh").alias("hist_v_sm_kmh"))
        .join(F.broadcast(ff_nt.select("cell_id", "v_ff_kmh")), on="cell_id", how="inner")
        .withColumn("hist_r", F.col("hist_v_sm_kmh") / F.col("v_ff_kmh"))
        .select("cell_id", "day_type", "slot_15m", "hist_r")
    )

    # Filter cs_obs to eligible cells only
    obs_elig = (
        cs_obs.join(F.broadcast(elig_cells_df.select("cell_id")), on="cell_id", how="inner")
        .join(F.broadcast(cell_meta_df.select("cell_id", "cell_row", "cell_col")), on="cell_id", how="inner")
        .select("cell_id", "cell_row", "cell_col", "global_slot", "r", "n_buses", "v_sm_kmh")
        .cache()
    )

    # ------------------------------------------------------------------
    # 2. Compute 8-neighbor average r_t at each (global_slot, cell_row, cell_col)
    # ------------------------------------------------------------------
    print("[S6.1] Computing 8-neighbor spatial average r_t...")
    offsets = [(dr, dc) for dr in (-1, 0, 1) for dc in (-1, 0, 1) if not (dr == 0 and dc == 0)]
    offsets_df = spark.createDataFrame(offsets, ["dr", "dc"])
    nbr8_df = (
        obs_elig.select("global_slot", "cell_row", "cell_col", "r")
        .crossJoin(F.broadcast(offsets_df))
        .withColumn("target_row", F.col("cell_row") + F.col("dr"))
        .withColumn("target_col", F.col("cell_col") + F.col("dc"))
        .groupBy("global_slot", "target_row", "target_col")
        .agg(F.avg("r").alias("nbr8_mean_r_t"), F.count("*").alias("nbr8_obs_cnt"))
        .withColumnRenamed("target_row", "cell_row")
        .withColumnRenamed("target_col", "cell_col")
    )

    # ------------------------------------------------------------------
    # 3. Build full grid (cell x date x service slots 05:00-22:00) & join strictly on global_slot +/- k
    # ------------------------------------------------------------------
    print("[S6.1] Building full grid & joining lags (t-1, t-2) and leads (t+1, t+2) by global_slot...")
    dates_df = (
        cs_obs.select("date_vn", "day_index", "day_type")
        .distinct()
        .filter((F.col("date_vn") >= F.lit(train_start)) & (F.col("date_vn") <= F.lit(test_end)))
    )
    slots_list = list(range(start_h * 4, (end_h + 1) * 4))  # 20..91 (05:00..22:45)
    slots_df = spark.createDataFrame([(s, s // 4) for s in slots_list], ["slot_15m", "hour_vn"])

    grid = (
        cell_meta_df.crossJoin(F.broadcast(dates_df))
        .crossJoin(F.broadcast(slots_df))
        .withColumn("global_slot", F.col("day_index") * F.lit(96) + F.col("slot_15m"))
        .join(F.broadcast(ff_nt.select("cell_id", "v_ff_kmh", "ff_source")), on="cell_id", how="inner")
        .join(F.broadcast(elig_cells_df.select("cell_id", "train_cell_mean_r")), on="cell_id", how="inner")
    )

    # Join leads FIRST and filter to rows where at least one target (+15m or +30m) is valid (reduces shuffle size!)
    obs_h1 = obs_elig.select(
        "cell_id",
        (F.col("global_slot") - F.lit(1)).alias("global_slot"),
        F.col("r").alias("target_r_h1"),
        F.col("n_buses").alias("target_n_buses_h1"),
    )
    obs_h2 = obs_elig.select(
        "cell_id",
        (F.col("global_slot") - F.lit(2)).alias("global_slot"),
        F.col("r").alias("target_r_h2"),
        F.col("n_buses").alias("target_n_buses_h2"),
    )
    grid_with_targets = (
        grid.join(obs_h1, on=["cell_id", "global_slot"], how="left")
        .join(obs_h2, on=["cell_id", "global_slot"], how="left")
        .withColumn(
            "target_valid_h1",
            F.col("target_r_h1").isNotNull() & (F.col("target_n_buses_h1") >= F.lit(min_target_buses)),
        )
        .withColumn(
            "target_valid_h2",
            F.col("target_r_h2").isNotNull() & (F.col("target_n_buses_h2") >= F.lit(min_target_buses)),
        )
        .filter(F.col("target_valid_h1") | F.col("target_valid_h2"))
    )

    # Join t, t-1, t-2 strictly on global_slot
    obs_t = obs_elig.select(
        "cell_id", "global_slot",
        F.col("r").alias("r_t_raw"),
        F.col("n_buses").alias("n_buses_t_raw"),
    )
    obs_l1 = obs_elig.select(
        "cell_id",
        (F.col("global_slot") + F.lit(1)).alias("global_slot"),
        F.col("r").alias("r_lag1_raw"),
    )
    obs_l2 = obs_elig.select(
        "cell_id",
        (F.col("global_slot") + F.lit(2)).alias("global_slot"),
        F.col("r").alias("r_lag2_raw"),
    )

    feat_df = (
        grid_with_targets
        .join(obs_t, on=["cell_id", "global_slot"], how="left")
        .join(obs_l1, on=["cell_id", "global_slot"], how="left")
        .join(obs_l2, on=["cell_id", "global_slot"], how="left")
        .join(hp_df, on=["cell_id", "day_type", "slot_15m"], how="left")
        .join(nbr8_df, on=["global_slot", "cell_row", "cell_col"], how="left")
        .withColumn("hist_r_t", F.coalesce(F.col("hist_r"), F.col("train_cell_mean_r")))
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
        .withColumn(
            "is_diversion_regime",
            F.when(F.col("date_vn").between(reg_start, reg_end), F.lit(1)).otherwise(F.lit(0)),
        )
        .withColumn("target_congested_h1", F.when(F.col("target_r_h1") < F.lit(cong_th), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("target_congested_h2", F.when(F.col("target_r_h2") < F.lit(cong_th), F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "split",
            F.when(F.col("date_vn") <= F.lit(train_end), F.lit("train"))
            .when(F.col("date_vn") <= F.lit(val_end), F.lit("val"))
            .otherwise(F.lit("test")),
        )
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
            "n_buses_t", "nbr8_mean_r_t", "nbr8_missing", "hist_r_t",
            "target_r_h1", "target_n_buses_h1", "target_congested_h1", "target_valid_h1",
            "target_r_h2", "target_n_buses_h2", "target_congested_h2", "target_valid_h2",
            "split", "test_stratum",
        )
    )

    print(f"[S6.1] Writing feature table to {feat_dir} (partitioned by split)...")
    feat_df.write.mode("overwrite").partitionBy("split").parquet(str(feat_dir))

    # Summary stats on written table
    saved = spark.read.parquet(str(feat_dir))
    split_rows = (
        saved.groupBy("split")
        .agg(
            F.count("*").alias("n_rows"),
            F.min("date_vn").alias("min_date"),
            F.max("date_vn").alias("max_date"),
            F.sum(F.col("target_valid_h1").cast("int")).alias("n_valid_h1"),
            F.sum(F.col("target_valid_h2").cast("int")).alias("n_valid_h2"),
            F.avg("r_t_missing").alias("r_t_miss_rate"),
            F.avg("lag1_missing").alias("lag1_miss_rate"),
            F.avg("lag2_missing").alias("lag2_miss_rate"),
        )
        .collect()
    )
    by_split = {
        str(r["split"]): {
            "n_rows": int(r["n_rows"]),
            "date_range": [str(r["min_date"]), str(r["max_date"])],
            "n_valid_h1": int(r["n_valid_h1"]),
            "n_valid_h2": int(r["n_valid_h2"]),
            "r_t_missing_pct": round(100.0 * float(r["r_t_miss_rate"]), 2),
            "lag1_missing_pct": round(100.0 * float(r["lag1_miss_rate"]), 2),
            "lag2_missing_pct": round(100.0 * float(r["lag2_miss_rate"]), 2),
        }
        for r in split_rows
    }

    obs_elig.unpersist()
    elig_cells_df.unpersist()
    cell_meta_df.unpersist()
    cs_obs.unpersist()
    ff_nt.unpersist()
    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    write_result(
        "features_summary.json",
        {
            "eligible_cells_count": len(elig_cell_ids),
            "min_train_slots_per_cell": min_train_slots,
            "min_target_buses": min_target_buses,
            "service_hours_ict": [start_h, end_h],
            "by_split": by_split,
            "total_runtime_s": total_runtime_s,
        },
        script="pipelines/batch/08_features.py",
        input_ref="data/lake/cell_slot + data/lake/baselines/{free_flow,hist_profile} + data/lake/segments",
        date_range=[train_start, test_end],
        filters=f"non-terminal v_ff cells with >= {min_train_slots} train slots, global_slot +/- k join",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
        subdir="rq2",
        git_sha=run_git_sha,
    )
    print(f"[S6.1] DONE in {total_runtime_s}s | splits={by_split}")


if __name__ == "__main__":
    main()
