"""
S3.4 — Methodological Evidence Script (`pipelines/batch/03_method_evidence.py`).

Reproduces all 5 empirical evidence blocks cited in `PLAN.md` Facts so that every number
referenced in reports traces to a repo script + `results/03_method_evidence.json` (Rule 1 / Lesson 21):
  1. `thin_slot_bias`: thin (<150m) vs thick (>=150m) daytime train weekday cell-slots
  2. `reliability_filter_speed_bias`: retention by speed band for dt>=60, dist>=150, n_buses>=2
  3. `vff_unit_consistency`: P85(v_seg) vs P85(v_sm) on common cells & daytime r < 0.4 impact
  4. `layover_location`: engine-on/door-closed layover concentration in top-50 & top-200 depot cells
  5. `aux_copy_direction`: moving duplicate-fix pair direction (earlier vs later vs ambiguous <3 km/h)
     and cross-shard share on 26/03 & 18/04 from staging.

Output: `results/03_method_evidence.json` (with `_meta`).
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path
from typing import Any, Dict

from pyspark.sql import SparkSession, Window, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.baselines import assert_train_only, compute_free_flow
from pipelines.common.cleaning import add_vn_time_cols, dedup_exact_global, haversine_m_expr, normalize_coords_cols
from pipelines.common.config import load_config
from pipelines.common.results import write_result


def _rel_diff_pct(actual: float, ref: float) -> float:
    if ref == 0:
        return 0.0
    return round(100.0 * (actual - ref) / ref, 2)


def main() -> None:
    t0 = time.time()
    timings: Dict[str, float] = {}
    cfg = load_config()

    staging_dir = REPO_ROOT / cfg["paths"]["lake_staging"]
    seg_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"

    train_end = str(cfg["splits"]["train_end"])
    cal = cfg["calendar"]
    temp = cfg["temporal"]
    th = cfg["thresholds"]
    cl = cfg["cleaning"]
    prof = cfg["profiling"]

    ff_hours = [int(h) for h in temp["free_flow_hours"]]
    ff_pct = float(temp["free_flow_percentile"])
    min_ff_slots = int(temp["min_ff_cell_slots"])
    min_dist_m = float(th["min_cell_slot_dist_m"])
    severe_th = float(th["congested_min"])  # 0.40
    dup_win_sec = int(cl["dup_fix_window_sec"])
    nd_round = int(cl["near_dup_round_decimals"])
    coord_round = int(prof["coord_round_decimals"])

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S3.4-MethodEvidence")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    train_cs_df = spark.read.parquet(str(cs_dir)).filter(F.col("date_vn") <= F.lit(train_end)).cache()
    assert_train_only(train_cs_df, train_end)
    ff_df = spark.read.parquet(str(ff_dir)).filter(F.col("v_ff_kmh").isNotNull()).select("cell_id", "v_ff_kmh").cache()

    # ==================================================================
    # Block 1: thin_slot_bias (train, weekday, 7-18h, NOT outage, cells with v_ff)
    # ==================================================================
    ts = time.time()
    print("[S3.4] Block 1: thin_slot_bias...")
    day_train = (
        train_cs_df.filter(
            (F.col("day_type") == F.lit("weekday"))
            & F.col("hour_vn").between(7, 18)
            & (~F.col("is_outage_slot"))
        )
        .join(F.broadcast(ff_df), on="cell_id", how="inner")
        .withColumn("r", F.col("v_sm_kmh") / F.col("v_ff_kmh"))
        .withColumn("is_thin", F.col("total_dist_m") < F.lit(min_dist_m))
        .cache()
    )

    grp_rows = (
        day_train.groupBy("is_thin")
        .agg(
            F.count("*").alias("n_slots"),
            F.sum(F.when(F.col("r") < F.lit(severe_th), 1).otherwise(0)).alias("n_r_lt_04"),
            F.sum(F.when(F.col("r") > F.lit(1.2), 1).otherwise(0)).alias("n_r_gt_12"),
            F.avg("n_segments").alias("mean_n_seg"),
            F.avg("total_dt_sec").alias("mean_dt_sec"),
            F.expr("percentile(v_sm_kmh, 0.50)").alias("med_v_sm"),
            F.expr("percentile(r, 0.50)").alias("med_r"),
        )
        .collect()
    )
    b1_map = {}
    for r in grp_rows:
        lbl = "thin_lt_150m" if r["is_thin"] else "thick_ge_150m"
        n = int(r["n_slots"])
        b1_map[lbl] = {
            "n_slots": n,
            "pct_r_lt_0_4": round(100.0 * int(r["n_r_lt_04"]) / n, 4),
            "pct_r_gt_1_2": round(100.0 * int(r["n_r_gt_12"]) / n, 4),
            "mean_n_segments": round(float(r["mean_n_seg"]), 3),
            "mean_total_dt_sec": round(float(r["mean_dt_sec"]), 2),
            "median_v_sm_kmh": round(float(r["med_v_sm"]), 3),
            "median_r": round(float(r["med_r"]), 4),
        }

    # Paired comparison: same (cell_id, slot_15m)
    thin_cs = (
        day_train.filter(F.col("is_thin"))
        .groupBy("cell_id", "slot_15m")
        .agg(F.expr("percentile(v_sm_kmh, 0.50)").alias("v_thin"))
    )
    thick_cs = (
        day_train.filter(~F.col("is_thin"))
        .groupBy("cell_id", "slot_15m")
        .agg(F.expr("percentile(v_sm_kmh, 0.50)").alias("v_thick"))
    )
    paired_row = (
        thin_cs.join(thick_cs, on=["cell_id", "slot_15m"], how="inner")
        .filter(F.col("v_thick") > 0)
        .withColumn("ratio", F.col("v_thin") / F.col("v_thick"))
        .agg(
            F.count("*").alias("n_pairs"),
            F.expr("percentile(ratio, 0.50)").alias("med_ratio"),
        )
        .collect()[0]
    )
    med_ratio_thin_thick = round(float(paired_row["med_ratio"]), 4)
    thin_slot_bias = {
        "scope": "train, weekday, hour_vn 7..18, NOT is_outage_slot, cells with v_ff",
        **b1_map,
        "paired_same_cell_slot": {
            "n_cell_slot_pairs": int(paired_row["n_pairs"]),
            "median_v_thin_over_v_thick": med_ratio_thin_thick,
            "thin_slower_pct": round(100.0 * (1.0 - med_ratio_thin_thick), 2),
        },
    }
    day_train.unpersist()
    timings["block1_thin_slot_bias_s"] = round(time.time() - ts, 2)

    # ==================================================================
    # Block 2: reliability_filter_speed_bias
    # ==================================================================
    ts = time.time()
    print("[S3.4] Block 2: reliability_filter_speed_bias...")
    ff_pool = (
        train_cs_df.filter(
            (F.col("day_type") == F.lit("weekday"))
            & F.col("hour_vn").isin(ff_hours)
            & (~F.col("is_outage_slot"))
        )
        .withColumn(
            "speed_band",
            F.when(F.col("v_sm_kmh") < 20.0, F.lit("lt_20"))
            .when(F.col("v_sm_kmh") < 35.0, F.lit("20_to_35"))
            .otherwise(F.lit("ge_35")),
        )
        .cache()
    )

    band_rows = (
        ff_pool.groupBy("speed_band")
        .agg(
            F.count("*").alias("total"),
            F.sum(F.when(F.col("total_dt_sec") >= 60, 1).otherwise(0)).alias("keep_dt60"),
            F.sum(F.when(F.col("total_dist_m") >= min_dist_m, 1).otherwise(0)).alias("keep_dist150"),
            F.sum(F.when(F.col("n_buses") >= 2, 1).otherwise(0)).alias("keep_nb2"),
        )
        .collect()
    )
    retention_by_band = {}
    for r in band_rows:
        tot = int(r["total"])
        retention_by_band[str(r["speed_band"])] = {
            "total_slots": tot,
            "dt_ge_60s_retention_pct": round(100.0 * int(r["keep_dt60"]) / tot, 2),
            "dist_ge_150m_retention_pct": round(100.0 * int(r["keep_dist150"]) / tot, 2),
            "n_buses_ge_2_retention_pct": round(100.0 * int(r["keep_nb2"]) / tot, 2),
        }

    # Primary weekday 5-6h v_ff on common cells across {none, dt>=60, dt>=120, dist>=150, n_buses>=2}
    def _primary_vff(cond_expr, alias_name: str):
        return (
            ff_pool.filter(cond_expr)
            .groupBy("cell_id")
            .agg(
                F.count("*").alias("_n"),
                F.expr(f"percentile(v_sm_kmh, {ff_pct})").alias(alias_name),
            )
            .filter(F.col("_n") >= F.lit(min_ff_slots))
            .select("cell_id", alias_name)
        )

    v0 = _primary_vff(F.lit(True), "v0")
    v_dt60 = _primary_vff(F.col("total_dt_sec") >= 60, "v_dt60")
    v_dt120 = _primary_vff(F.col("total_dt_sec") >= 120, "v_dt120")
    v_dist150 = _primary_vff(F.col("total_dist_m") >= min_dist_m, "v_dist150")
    v_nb2 = _primary_vff(F.col("n_buses") >= 2, "v_nb2")

    comm_b2 = (
        v0.join(v_dt60, "cell_id")
        .join(v_dt120, "cell_id")
        .join(v_dist150, "cell_id")
        .join(v_nb2, "cell_id")
        .agg(
            F.count("*").alias("n_common"),
            F.expr("percentile(v0, 0.50)").alias("med_v0"),
            F.expr("percentile(v_dt60, 0.50)").alias("med_dt60"),
            F.expr("percentile(v_dt120, 0.50)").alias("med_dt120"),
            F.expr("percentile(v_dist150, 0.50)").alias("med_dist150"),
            F.expr("percentile(v_nb2, 0.50)").alias("med_nb2"),
            F.expr("percentile(v_dt60 / v0, 0.50)").alias("rat_dt60"),
            F.expr("percentile(v_dt120 / v0, 0.50)").alias("rat_dt120"),
            F.expr("percentile(v_dist150 / v0, 0.50)").alias("rat_dist150"),
            F.expr("percentile(v_nb2 / v0, 0.50)").alias("rat_nb2"),
        )
        .collect()[0]
    )
    reliability_filter_speed_bias = {
        "scope": "train, weekday, free_flow_hours [5, 6], NOT is_outage_slot",
        "retention_pct_by_speed_band": retention_by_band,
        "common_cells_primary_v_ff": {
            "common_cells_count": int(comm_b2["n_common"]),
            "median_v_ff_unfiltered_kmh": round(float(comm_b2["med_v0"]), 3),
            "median_v_ff_dt_ge_60s_kmh": round(float(comm_b2["med_dt60"]), 3),
            "median_v_ff_dt_ge_120s_kmh": round(float(comm_b2["med_dt120"]), 3),
            "median_v_ff_dist_ge_150m_kmh": round(float(comm_b2["med_dist150"]), 3),
            "median_v_ff_nbuses_ge_2_kmh": round(float(comm_b2["med_nb2"]), 3),
            "median_ratio_dt60_vs_unfiltered": round(float(comm_b2["rat_dt60"]), 4),
            "median_ratio_dt120_vs_unfiltered": round(float(comm_b2["rat_dt120"]), 4),
            "median_ratio_dist150_vs_unfiltered": round(float(comm_b2["rat_dist150"]), 4),
            "median_ratio_nb2_vs_unfiltered": round(float(comm_b2["rat_nb2"]), 4),
        },
    }
    ff_pool.unpersist()
    timings["block2_reliability_speed_bias_s"] = round(time.time() - ts, 2)

    # ==================================================================
    # Block 3: vff_unit_consistency (P85 v_seg vs P85 v_sm on common cells)
    # ==================================================================
    ts = time.time()
    print("[S3.4] Block 3: vff_unit_consistency...")
    seg_train_ff = (
        spark.read.parquet(str(seg_dir))
        .filter(
            (F.col("date_vn") <= F.lit(train_end))
            & (F.col("day_type") == F.lit("weekday"))
            & F.col("hour_vn").isin(ff_hours)
            & (~F.col("is_dwell_seg"))
            & (~F.col("is_layover"))
            & (~F.col("is_outage_slot"))
        )
        .groupBy("cell_id")
        .agg(
            F.count("*").alias("_n_seg"),
            F.expr(f"percentile(v_seg_kmh, {ff_pct})").alias("v_ff_seg"),
        )
        .filter(F.col("_n_seg") >= F.lit(min_ff_slots))
        .select("cell_id", "v_ff_seg")
    )
    cs_train_ff = (
        train_cs_df.filter(
            (F.col("day_type") == F.lit("weekday"))
            & F.col("hour_vn").isin(ff_hours)
            & (~F.col("is_outage_slot"))
        )
        .groupBy("cell_id")
        .agg(
            F.count("*").alias("_n_cs"),
            F.expr(f"percentile(v_sm_kmh, {ff_pct})").alias("v_ff_sm"),
        )
        .filter(F.col("_n_cs") >= F.lit(min_ff_slots))
        .select("cell_id", "v_ff_sm")
    )
    both_ff = seg_train_ff.join(cs_train_ff, on="cell_id", how="inner").cache()
    b3_ratio = (
        both_ff.withColumn("ratio", F.col("v_ff_seg") / F.col("v_ff_sm"))
        .agg(
            F.count("*").alias("n_common"),
            F.expr("percentile(v_ff_seg, 0.50)").alias("med_seg"),
            F.expr("percentile(v_ff_sm, 0.50)").alias("med_sm"),
            F.expr("percentile(ratio, array(0.50, 0.95, 0.99))").alias("rat_pcts"),
        )
        .collect()[0]
    )
    rat_p = [round(float(x), 4) for x in b3_ratio["rat_pcts"]]

    b3_day = (
        train_cs_df.filter(
            (F.col("day_type") == F.lit("weekday"))
            & F.col("hour_vn").between(7, 18)
            & (~F.col("is_outage_slot"))
        )
        .join(F.broadcast(both_ff), on="cell_id", how="inner")
        .withColumn("r_seg", F.col("v_sm_kmh") / F.col("v_ff_seg"))
        .withColumn("r_sm", F.col("v_sm_kmh") / F.col("v_ff_sm"))
        .agg(
            F.count("*").alias("n_slots"),
            F.expr("percentile(r_seg, 0.50)").alias("med_r_seg"),
            F.expr("percentile(r_sm, 0.50)").alias("med_r_sm"),
            F.sum(F.when(F.col("r_seg") < F.lit(severe_th), 1).otherwise(0)).alias("lt04_seg"),
            F.sum(F.when(F.col("r_sm") < F.lit(severe_th), 1).otherwise(0)).alias("lt04_sm"),
        )
        .collect()[0]
    )
    n_b3_slots = int(b3_day["n_slots"])
    vff_unit_consistency = {
        "common_cells_count": int(b3_ratio["n_common"]),
        "median_v_ff_seg_kmh": round(float(b3_ratio["med_seg"]), 3),
        "median_v_ff_sm_kmh": round(float(b3_ratio["med_sm"]), 3),
        "v_ff_seg_over_v_ff_sm_p50": rat_p[0],
        "v_ff_seg_over_v_ff_sm_p95": rat_p[1],
        "v_ff_seg_over_v_ff_sm_p99": rat_p[2],
        "daytime_weekday_train_slots": n_b3_slots,
        "using_v_ff_seg": {
            "median_r": round(float(b3_day["med_r_seg"]), 4),
            "pct_r_lt_0_4": round(100.0 * int(b3_day["lt04_seg"]) / n_b3_slots, 4),
        },
        "using_v_ff_sm": {
            "median_r": round(float(b3_day["med_r_sm"]), 4),
            "pct_r_lt_0_4": round(100.0 * int(b3_day["lt04_sm"]) / n_b3_slots, 4),
        },
    }
    both_ff.unpersist()
    train_cs_df.unpersist()
    ff_df.unpersist()
    timings["block3_vff_unit_consistency_s"] = round(time.time() - ts, 2)

    # ==================================================================
    # Block 4: layover_location (engine-on, door-closed layover concentration)
    # ==================================================================
    ts = time.time()
    print("[S3.4] Block 4: layover_location...")
    seg_all = spark.read.parquet(str(seg_dir)).filter(~F.col("is_outage_slot"))
    cell_dl = (
        seg_all.groupBy("cell_id")
        .agg(
            F.sum(F.when(F.col("is_dwell_seg") | F.col("is_layover"), F.col("dt_sec")).otherwise(0)).alias("dl_dt"),
            F.sum(F.when(F.col("is_layover") & (~F.col("is_dwell_seg")), F.col("dt_sec")).otherwise(0)).alias("lay_on_dt"),
            F.sum(
                F.when(
                    F.col("is_layover") & (~F.col("is_dwell_seg")) & (F.col("hour_vn").isin([7, 8, 17, 18])),
                    F.col("dt_sec"),
                ).otherwise(0)
            ).alias("lay_on_peak4h_dt"),
            F.sum(
                F.when(
                    F.col("is_layover") & (~F.col("is_dwell_seg")) & (F.col("hour_vn").isin([7, 8, 9, 17, 18, 19])),
                    F.col("dt_sec"),
                ).otherwise(0)
            ).alias("lay_on_peak6h_dt"),
        )
        .collect()
    )
    depot_top200 = {r["cell_id"] for r in sorted(cell_dl, key=lambda x: int(x["dl_dt"]), reverse=True)[:200]}
    sorted_lay_on = sorted(cell_dl, key=lambda x: int(x["lay_on_dt"]), reverse=True)
    top50_lay_on = sorted_lay_on[:50]

    tot_lay_on_dt = sum(int(r["lay_on_dt"]) for r in cell_dl)
    top50_lay_on_dt = sum(int(r["lay_on_dt"]) for r in top50_lay_on)
    top50_in_depot_dt = sum(int(r["lay_on_dt"]) for r in top50_lay_on if r["cell_id"] in depot_top200)
    top50_in_depot_cells = sum(1 for r in top50_lay_on if r["cell_id"] in depot_top200)
    outside_depot_peak4h_dt = sum(int(r["lay_on_peak4h_dt"]) for r in cell_dl if r["cell_id"] not in depot_top200)
    outside_depot_peak6h_dt = sum(int(r["lay_on_peak6h_dt"]) for r in cell_dl if r["cell_id"] not in depot_top200)

    layover_location = {
        "total_engine_on_layover_bus_hours": round(tot_lay_on_dt / 3600.0, 2),
        "pct_time_in_top50_cells": round(100.0 * top50_lay_on_dt / tot_lay_on_dt, 2),
        "top50_cells_in_depot_top200_count": top50_in_depot_cells,
        "pct_top50_time_in_depot_top200": round(100.0 * top50_in_depot_dt / top50_lay_on_dt, 2),
        "pct_total_time_outside_depot_peak_7_9_17_19_exclusive": round(100.0 * outside_depot_peak4h_dt / tot_lay_on_dt, 2),
        "pct_total_time_outside_depot_peak_7_9_17_19_inclusive": round(100.0 * outside_depot_peak6h_dt / tot_lay_on_dt, 2),
    }
    timings["block4_layover_location_s"] = round(time.time() - ts, 2)

    # ==================================================================
    # Block 5: aux_copy_direction (from staging on 2025-03-26 & 2025-04-18)
    # ==================================================================
    ts = time.time()
    aux_check_dates = [str(d) for d in cfg["etl_validation"]["aux_check_dates"]]
    eval_dir_date = aux_check_dates[0]
    target_aux_dates = [aux_check_dates[0], aux_check_dates[-1]]
    print(f"[S3.4] Block 5: aux_copy_direction ({target_aux_dates} from staging)...")
    # Filter staging roughly by UTC epoch covering 2025-03-25..2025-03-27 and 2025-04-17..2025-04-19
    is_absurd, _, _, in_bbox, lat_col, lng_col = normalize_coords_cols(cfg)
    st_sub = add_vn_time_cols(spark.read.parquet(str(staging_dir)), cfg).filter(F.col("date_vn").isin(target_aux_dates))
    st_dedup = (
        dedup_exact_global(st_sub, coord_round_decimals=coord_round)
        .filter((~is_absurd) & in_bbox)
        .withColumn("lat", lat_col)
        .withColumn("lng", lng_col)
        .withColumn("speed_kmh", F.coalesce(F.col("speed").cast("double"), F.lit(0.0)))
        .select("vehicle", "date_vn", "datetime", "lat", "lng", "speed_kmh", "shard_id")
        .cache()
    )

    # Same-shard share of moving dup-fix pairs on 2025-03-26 & 2025-04-18
    r1_lat = F.round(F.col("lat"), nd_round)
    r1_lng = F.round(F.col("lng"), nd_round)
    w_r1 = Window.partitionBy("vehicle", "date_vn", r1_lat, r1_lng, "speed_kmh").orderBy("datetime")
    pairs_shard = (
        st_dedup.filter(F.col("speed_kmh") > 0)
        .withColumn("prev_dt", F.lag("datetime").over(w_r1))
        .withColumn("prev_shard", F.lag("shard_id").over(w_r1))
        .filter(F.col("prev_dt").isNotNull() & ((F.col("datetime") - F.col("prev_dt")) <= F.lit(dup_win_sec)))
        .groupBy("date_vn")
        .agg(
            F.count("*").alias("n_pairs"),
            F.sum(F.when(F.col("shard_id") == F.col("prev_shard"), 1).otherwise(0)).alias("same_shard"),
        )
        .collect()
    )
    shard_by_date = {}
    for r in pairs_shard:
        n_p = int(r["n_pairs"])
        ss = int(r["same_shard"])
        shard_by_date[str(r["date_vn"])] = {
            "n_moving_dup_pairs": n_p,
            "same_shard_pairs": ss,
            "same_shard_pct": round(100.0 * ss / n_p, 2),
            "cross_shard_pct": round(100.0 * (n_p - ss) / n_p, 2),
        }

    # Direction test on first aux_check_date: compare earlier vs later copy using incoming/outgoing speed error
    d26 = st_dedup.filter(F.col("date_vn") == F.lit(eval_dir_date))
    w_v = Window.partitionBy("vehicle").orderBy("datetime")
    d26_seq = (
        d26.withColumn("seq_id", F.row_number().over(w_v))
        .withColumn("prev_t", F.lag("datetime").over(w_v))
        .withColumn("prev_lat", F.lag("lat").over(w_v))
        .withColumn("prev_lng", F.lag("lng").over(w_v))
        .withColumn("prev_spd", F.lag("speed_kmh").over(w_v))
        .withColumn("next_t", F.lead("datetime").over(w_v))
        .withColumn("next_lat", F.lead("lat").over(w_v))
        .withColumn("next_lng", F.lead("lng").over(w_v))
        .withColumn("next_spd", F.lead("speed_kmh").over(w_v))
    )
    # Identify consecutive R1 pairs in the moving group (where p1 & p2 are the 2 copies)
    w_r1_26 = Window.partitionBy("vehicle", F.round("lat", nd_round), F.round("lng", nd_round), "speed_kmh").orderBy("datetime")
    p_pairs = (
        d26_seq.filter(F.col("speed_kmh") > 0)
        .withColumn("t1", F.lag("datetime").over(w_r1_26))
        .withColumn("prev_t1", F.lag("prev_t").over(w_r1_26))
        .withColumn("prev_lat1", F.lag("prev_lat").over(w_r1_26))
        .withColumn("prev_lng1", F.lag("prev_lng").over(w_r1_26))
        .withColumn("prev_spd1", F.lag("prev_spd").over(w_r1_26))
        .filter(F.col("t1").isNotNull() & ((F.col("datetime") - F.col("t1")) <= F.lit(dup_win_sec)))
        # Keep pairs with valid non-duplicate neighbors prev (before p1) and next (after p2) within 60s
        .filter(
            F.col("prev_t1").isNotNull()
            & F.col("next_t").isNotNull()
            & ((F.col("t1") - F.col("prev_t1")).between(1, 60))
            & ((F.col("datetime") - F.col("prev_t1")).between(1, 60))
            & ((F.col("next_t") - F.col("t1")).between(1, 60))
            & ((F.col("next_t") - F.col("datetime")).between(1, 60))
        )
        .withColumn("dist_in", haversine_m_expr(F.col("prev_lat1"), F.col("prev_lng1"), F.col("lat"), F.col("lng")))
        .withColumn("dist_out", haversine_m_expr(F.col("lat"), F.col("lng"), F.col("next_lat"), F.col("next_lng")))
        .withColumn("exp_in", (F.col("prev_spd1") + F.col("speed_kmh")) / F.lit(2.0))
        .withColumn("exp_out", (F.col("speed_kmh") + F.col("next_spd")) / F.lit(2.0))
        .withColumn("v_in_1", (F.col("dist_in") / (F.col("t1") - F.col("prev_t1"))) * F.lit(3.6))
        .withColumn("v_out_1", (F.col("dist_out") / (F.col("next_t") - F.col("t1"))) * F.lit(3.6))
        .withColumn("v_in_2", (F.col("dist_in") / (F.col("datetime") - F.col("prev_t1"))) * F.lit(3.6))
        .withColumn("v_out_2", (F.col("dist_out") / (F.col("next_t") - F.col("datetime"))) * F.lit(3.6))
        .withColumn("err_1", F.abs(F.col("v_in_1") - F.col("exp_in")) + F.abs(F.col("v_out_1") - F.col("exp_out")))
        .withColumn("err_2", F.abs(F.col("v_in_2") - F.col("exp_in")) + F.abs(F.col("v_out_2") - F.col("exp_out")))
        .agg(
            F.count("*").alias("n_eval"),
            F.sum(F.when(F.abs(F.col("err_1") - F.col("err_2")) < 3.0, 1).otherwise(0)).alias("n_ambig"),
            F.sum(F.when((F.col("err_2") - F.col("err_1")) >= 3.0, 1).otherwise(0)).alias("n_early"),
            F.sum(F.when((F.col("err_1") - F.col("err_2")) >= 3.0, 1).otherwise(0)).alias("n_late"),
        )
        .collect()[0]
    )
    n_eval = int(p_pairs["n_eval"])
    n_ambig = int(p_pairs["n_ambig"])
    n_early = int(p_pairs["n_early"])
    n_late = int(p_pairs["n_late"])
    n_dec = n_early + n_late
    aux_copy_direction = {
        "evaluation_date": eval_dir_date,
        "evaluated_pairs_with_valid_neighbors": n_eval,
        "ambiguous_diff_lt_3kmh_count": n_ambig,
        "ambiguous_pct_of_all": round(100.0 * n_ambig / n_eval, 2) if n_eval else None,
        "decidable_pairs": n_dec,
        "earlier_better_count": n_early,
        "later_better_count": n_late,
        "earlier_better_pct_of_decidable": round(100.0 * n_early / n_dec, 2) if n_dec else None,
        "later_better_pct_of_decidable": round(100.0 * n_late / n_dec, 2) if n_dec else None,
        "same_vs_cross_shard_by_date": shard_by_date,
    }
    st_dedup.unpersist()
    timings["block5_aux_copy_direction_s"] = round(time.time() - ts, 2)

    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    # Gate comparison against PLAN Facts (±10% relative tolerance)
    gate_checks = {
        "b1_thin_r_lt_04_vs_26_8": {"actual": thin_slot_bias["thin_lt_150m"]["pct_r_lt_0_4"], "ref": 26.8, "rel_diff_pct": _rel_diff_pct(thin_slot_bias["thin_lt_150m"]["pct_r_lt_0_4"], 26.8)},
        "b1_thick_r_lt_04_vs_6_0": {"actual": thin_slot_bias["thick_ge_150m"]["pct_r_lt_0_4"], "ref": 6.0, "rel_diff_pct": _rel_diff_pct(thin_slot_bias["thick_ge_150m"]["pct_r_lt_0_4"], 6.0)},
        "b1_thin_slower_pct_vs_14": {"actual": thin_slot_bias["paired_same_cell_slot"]["thin_slower_pct"], "ref": 14.0, "rel_diff_pct": _rel_diff_pct(thin_slot_bias["paired_same_cell_slot"]["thin_slower_pct"], 14.0)},
        "b2_dt60_lt20_vs_82_9": {"actual": retention_by_band["lt_20"]["dt_ge_60s_retention_pct"], "ref": 82.9, "rel_diff_pct": _rel_diff_pct(retention_by_band["lt_20"]["dt_ge_60s_retention_pct"], 82.9)},
        "b2_dt60_ge35_vs_44_6": {"actual": retention_by_band["ge_35"]["dt_ge_60s_retention_pct"], "ref": 44.6, "rel_diff_pct": _rel_diff_pct(retention_by_band["ge_35"]["dt_ge_60s_retention_pct"], 44.6)},
        "b3_daytime_r_lt04_seg_vs_11_5": {"actual": vff_unit_consistency["using_v_ff_seg"]["pct_r_lt_0_4"], "ref": 11.5, "rel_diff_pct": _rel_diff_pct(vff_unit_consistency["using_v_ff_seg"]["pct_r_lt_0_4"], 11.5)},
        "b3_daytime_r_lt04_sm_vs_7_5": {"actual": vff_unit_consistency["using_v_ff_sm"]["pct_r_lt_0_4"], "ref": 7.5, "rel_diff_pct": _rel_diff_pct(vff_unit_consistency["using_v_ff_sm"]["pct_r_lt_0_4"], 7.5)},
        "b4_top50_pct_vs_95": {"actual": layover_location["pct_time_in_top50_cells"], "ref": 95.0, "rel_diff_pct": _rel_diff_pct(layover_location["pct_time_in_top50_cells"], 95.0)},
        "b4_top50_depot_pct_vs_99": {"actual": layover_location["pct_top50_time_in_depot_top200"], "ref": 99.0, "rel_diff_pct": _rel_diff_pct(layover_location["pct_top50_time_in_depot_top200"], 99.0)},
        "b5_earlier_pct_vs_69": {"actual": aux_copy_direction["earlier_better_pct_of_decidable"], "ref": 69.0, "rel_diff_pct": _rel_diff_pct(aux_copy_direction["earlier_better_pct_of_decidable"], 69.0)},
        "b5_cross_shard_last_aux_vs_80": {"actual": shard_by_date[target_aux_dates[-1]]["cross_shard_pct"], "ref": 80.0, "rel_diff_pct": _rel_diff_pct(shard_by_date[target_aux_dates[-1]]["cross_shard_pct"], 80.0)},
    }

    result_data = {
        "thin_slot_bias": thin_slot_bias,
        "reliability_filter_speed_bias": reliability_filter_speed_bias,
        "vff_unit_consistency": vff_unit_consistency,
        "layover_location": layover_location,
        "aux_copy_direction": aux_copy_direction,
        "gate_comparison_vs_plan_facts": gate_checks,
        "stage_timings_s": timings,
        "total_runtime_s": total_runtime_s,
    }

    out_json = write_result(
        "03_method_evidence.json",
        result_data,
        script="pipelines/batch/03_method_evidence.py",
        input_ref="data/lake/cell_slot + data/lake/segments + data/lake/baselines/free_flow + data/lake/staging",
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters="5 methodological evidence blocks per PLAN.md S3.4",
        rows_in=None,
        runtime_s=total_runtime_s,
    )
    print(f"[S3.4] DONE in {total_runtime_s}s! Wrote {out_json}")
    for k, v in gate_checks.items():
        print(f"  {k}: actual={v['actual']} vs ref={v['ref']} (rel_diff={v['rel_diff_pct']}%)")


if __name__ == "__main__":
    main()
