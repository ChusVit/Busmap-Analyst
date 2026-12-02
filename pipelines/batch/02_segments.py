"""
S2.2 — Segment Construction & Space-Mean Speed Validation (`pipelines/batch/02_segments.py`).

Reads ONLY from cleaned pings Parquet lake (`data/lake/pings/` from S2.1).
All parameters are loaded from `config/project.yaml`.

Steps (`PLAN.md` S2.2):
  1. Window `partitionBy(vehicle, date_vn).orderBy(datetime)` -> `dt_sec`, Haversine `dist_m`, `v_seg_kmh`.
  2. Valid segments: `0 < dt_sec <= cleaning.max_segment_dt_sec (60s)` and `v_seg_kmh <= cleaning.max_valid_speed_kmh (85 km/h)`.
  3. Assign segment to grid cell of its midpoint `(mid_lat, mid_lng)` and to 15-min slot of its start time.
  4. `is_dwell_seg`: door open at either end OR `ignition == False` at either end.
  5. `is_layover`: contiguous valid segments with `v_seg_kmh < cleaning.layover_speed_kmh (1 km/h)`
     and total contiguous duration > `cleaning.layover_min_minutes (5 min = 300s)`.
  6. Output `data/lake/segments/` partitioned by `date_vn` (Snappy Parquet).
  7. Write `results/02_speed_validation.json` with `_meta` provenance block, speed correlation (`speed` vs `v_seg`),
     and % valid / % dwell / % layover / % moving breakdown.
"""
from __future__ import annotations

import os
import shutil
import sys
import time
from pathlib import Path
from typing import Any, Dict

from pyspark.sql import SparkSession, Window, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.cleaning import haversine_m_expr
from pipelines.common.config import load_config
from pipelines.common.results import write_result


def _speed_corr_metrics(df, speed_col: str) -> Dict[str, Any]:
    """Computes Pearson r, MAE, RMSE, bias, and sample count between v_seg_kmh and speed_col."""
    diff = F.col("v_seg_kmh") - F.col(speed_col)
    row = (
        df.agg(
            F.count("*").alias("n"),
            F.corr("v_seg_kmh", speed_col).alias("pearson_r"),
            F.avg(F.abs(diff)).alias("mae_kmh"),
            F.sqrt(F.avg(diff * diff)).alias("rmse_kmh"),
            F.avg(diff).alias("bias_vseg_minus_reported_kmh"),
            F.avg("v_seg_kmh").alias("mean_v_seg_kmh"),
            F.avg(speed_col).alias("mean_reported_kmh"),
        )
        .collect()[0]
    )
    return {
        "n_segments": int(row["n"]),
        "pearson_r": round(float(row["pearson_r"]), 4) if row["pearson_r"] is not None else None,
        "mae_kmh": round(float(row["mae_kmh"]), 4) if row["mae_kmh"] is not None else None,
        "rmse_kmh": round(float(row["rmse_kmh"]), 4) if row["rmse_kmh"] is not None else None,
        "bias_vseg_minus_reported_kmh": round(float(row["bias_vseg_minus_reported_kmh"]), 4)
        if row["bias_vseg_minus_reported_kmh"] is not None
        else None,
        "mean_v_seg_kmh": round(float(row["mean_v_seg_kmh"]), 4) if row["mean_v_seg_kmh"] is not None else None,
        "mean_reported_kmh": round(float(row["mean_reported_kmh"]), 4) if row["mean_reported_kmh"] is not None else None,
    }


def main() -> None:
    t0 = time.time()
    timings: Dict[str, float] = {}
    cfg = load_config()

    pings_dir = REPO_ROOT / cfg["paths"]["lake_pings"]
    out_seg_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    assert pings_dir.exists(), f"Cleaned pings directory not found: {pings_dir}"

    sp = cfg["spatial"]
    cl = cfg["cleaning"]
    cal = cfg["calendar"]

    lat_min = float(sp["lat_min"])
    lng_min = float(sp["lng_min"])
    grid_step = float(sp["grid_deg_step"])

    max_seg_dt = int(cl["max_segment_dt_sec"])
    max_spd = float(cl["max_valid_speed_kmh"])
    layover_spd = float(cl["layover_speed_kmh"])
    layover_min_sec = int(cl["layover_min_minutes"]) * 60

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S2.2-Segments")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # ------------------------------------------------------------------
    # Stage 1: Read pings & compute raw consecutive pairs + validity breakdown
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.2] Stage 1: Reading cleaned pings and building consecutive segments...")
    pings_df = spark.read.parquet(str(pings_dir))
    rows_in = int(pings_df.count())

    w_vd = Window.partitionBy("vehicle", "date_vn").orderBy("datetime")
    pairs_df = (
        pings_df.withColumn("start_ts", F.lag("datetime").over(w_vd))
        .withColumn("prev_lat", F.lag("lat").over(w_vd))
        .withColumn("prev_lng", F.lag("lng").over(w_vd))
        .withColumn("reported_speed_start", F.lag("speed_kmh").over(w_vd))
        .withColumn("prev_ignition", F.lag("ignition").over(w_vd))
        .withColumn("prev_door_up", F.lag("door_up").over(w_vd))
        .withColumn("prev_door_down", F.lag("door_down").over(w_vd))
        .withColumn("prev_hour_vn", F.lag("hour_vn").over(w_vd))
        .withColumn("prev_slot_15m", F.lag("slot_15m").over(w_vd))
        .withColumn("prev_slot_start", F.lag("slot_start").over(w_vd))
        .withColumn("prev_is_outage", F.lag("is_outage_slot").over(w_vd))
        .filter(F.col("start_ts").isNotNull())
        .withColumn("end_ts", F.col("datetime"))
        .withColumn("dt_sec", (F.col("end_ts") - F.col("start_ts")).cast("int"))
        .withColumn("dist_m", haversine_m_expr(F.col("prev_lat"), F.col("prev_lng"), F.col("lat"), F.col("lng")))
        .withColumn(
            "v_seg_kmh",
            F.when(F.col("dt_sec") > 0, (F.col("dist_m") / F.col("dt_sec")) * F.lit(3.6)),
        )
    )

    is_valid_dt = (F.col("dt_sec") > 0) & (F.col("dt_sec") <= F.lit(max_seg_dt))
    is_valid_v = F.col("v_seg_kmh") <= F.lit(max_spd)
    is_valid_seg = is_valid_dt & is_valid_v

    # Compute raw pair validity counts in one pass
    pair_stats = (
        pairs_df.agg(
            F.count("*").alias("total_raw_pairs"),
            F.sum(F.when(F.col("dt_sec") <= 0, 1).otherwise(0)).alias("invalid_dt_le_0"),
            F.sum(F.when(F.col("dt_sec") > F.lit(max_seg_dt), 1).otherwise(0)).alias("invalid_dt_gt_max"),
            F.sum(F.when(is_valid_dt & (~is_valid_v), 1).otherwise(0)).alias("invalid_v_gt_max"),
            F.sum(F.when(is_valid_seg, 1).otherwise(0)).alias("valid_segments"),
        )
        .collect()[0]
    )
    total_raw_pairs = int(pair_stats["total_raw_pairs"])
    invalid_dt_le_0 = int(pair_stats["invalid_dt_le_0"])
    invalid_dt_gt_max = int(pair_stats["invalid_dt_gt_max"])
    invalid_v_gt_max = int(pair_stats["invalid_v_gt_max"])
    valid_segments_expected = int(pair_stats["valid_segments"])
    assert total_raw_pairs - invalid_dt_le_0 - invalid_dt_gt_max - invalid_v_gt_max == valid_segments_expected
    timings["stage1_pair_counts_s"] = round(time.time() - ts_stage, 2)
    print(
        f"  raw_pairs={total_raw_pairs:,} -> valid={valid_segments_expected:,} "
        f"({100.0 * valid_segments_expected / total_raw_pairs:.2f}%) | "
        f"dt>{max_seg_dt}s={invalid_dt_gt_max:,} | v>{max_spd}={invalid_v_gt_max:,} [{timings['stage1_pair_counts_s']}s]"
    )

    # ------------------------------------------------------------------
    # Stage 2: Valid segments + midpoint cell + dwell + contiguous layover -> write Parquet
    # Process in batches of date_vn partitions (all windows partitionBy(vehicle, date_vn))
    # to avoid stacked-WindowExec OOM on 90M rows in local[8] / 10g driver.
    # ------------------------------------------------------------------
    ts_stage = time.time()
    all_dates = sorted(
        p.name.split("=", 1)[1]
        for p in pings_dir.glob("date_vn=*")
        if p.is_dir()
    )
    batch_size = 6
    print(
        f"[S2.2] Stage 2: Computing midpoint cells, dwell, layover (>{layover_min_sec}s) "
        f"in batches of {batch_size} dates ({len(all_dates)} dates) -> {out_seg_dir}..."
    )
    if out_seg_dir.exists():
        shutil.rmtree(out_seg_dir)
    out_seg_dir.parent.mkdir(parents=True, exist_ok=True)

    w_seg = Window.partitionBy("vehicle", "date_vn").orderBy("start_ts")
    w_run = Window.partitionBy("vehicle", "date_vn", "_run_id")

    for i in range(0, len(all_dates), batch_size):
        chunk = all_dates[i : i + batch_size]
        chunk_pairs = pairs_df.filter(F.col("date_vn").isin(chunk))
        valid_df = (
            chunk_pairs.filter(is_valid_seg)
            .withColumn("mid_lat", (F.col("prev_lat") + F.col("lat")) / F.lit(2.0))
            .withColumn("mid_lng", (F.col("prev_lng") + F.col("lng")) / F.lit(2.0))
            .withColumn(
                "cell_id",
                F.concat(
                    F.lit("hcmc_"),
                    F.floor((F.col("mid_lat") - F.lit(lat_min)) / F.lit(grid_step)).cast("string"),
                    F.lit("_"),
                    F.floor((F.col("mid_lng") - F.lit(lng_min)) / F.lit(grid_step)).cast("string"),
                ),
            )
            .withColumn("reported_speed_end", F.col("speed_kmh"))
            .withColumn("reported_speed_avg", (F.col("reported_speed_start") + F.col("speed_kmh")) / F.lit(2.0))
            .withColumn(
                "is_dwell_seg",
                (~F.col("prev_ignition"))
                | (~F.col("ignition"))
                | F.col("prev_door_up")
                | F.col("prev_door_down")
                | F.col("door_up")
                | F.col("door_down"),
            )
            .withColumn("is_outage_slot", F.col("prev_is_outage") | F.col("is_outage_slot"))
            .withColumn("hour_vn", F.col("prev_hour_vn"))
            .withColumn("slot_15m", F.col("prev_slot_15m"))
            .withColumn("slot_start", F.col("prev_slot_start"))
        )

        is_slow = F.col("v_seg_kmh") < F.lit(layover_spd)
        valid_with_runs = (
            valid_df.withColumn("_is_slow", is_slow)
            .withColumn("_prev_is_slow", F.lag("_is_slow").over(w_seg))
            .withColumn("_prev_end_ts", F.lag("end_ts").over(w_seg))
            .withColumn(
                "_new_run",
                F.when(
                    (~F.col("_is_slow"))
                    | (~F.coalesce(F.col("_prev_is_slow"), F.lit(False)))
                    | (F.col("start_ts") != F.col("_prev_end_ts"))
                    | F.col("_prev_end_ts").isNull(),
                    F.lit(1),
                ).otherwise(F.lit(0)),
            )
            .withColumn("_run_id", F.sum("_new_run").over(w_seg))
        )
        chunk_seg_df = (
            valid_with_runs.withColumn("_run_dur_sec", F.sum("dt_sec").over(w_run))
            .withColumn("is_layover", F.col("_is_slow") & (F.col("_run_dur_sec") > F.lit(layover_min_sec)))
            .select(
                "vehicle",
                "start_ts",
                "end_ts",
                "dt_sec",
                "dist_m",
                "v_seg_kmh",
                "reported_speed_start",
                "reported_speed_end",
                "reported_speed_avg",
                "mid_lat",
                "mid_lng",
                "cell_id",
                "hour_vn",
                "slot_15m",
                "slot_start",
                "day_type",
                "is_dwell_seg",
                "is_layover",
                "is_outage_slot",
                "is_aux_stream_vd",
                "date_vn",
            )
        )
        (
            chunk_seg_df.repartition("date_vn")
            .sortWithinPartitions("vehicle", "start_ts")
            .write.mode("append")
            .partitionBy("date_vn")
            .parquet(str(out_seg_dir))
        )
        print(f"  Written batch {i // batch_size + 1}/{(len(all_dates) + batch_size - 1) // batch_size}: {chunk[0]}..{chunk[-1]}")
    timings["stage2_write_segments_s"] = round(time.time() - ts_stage, 2)

    # ------------------------------------------------------------------
    # Stage 3: Verify on disk & compute speed validation metrics
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.2] Stage 3: Verifying written segments and computing speed validation metrics...")
    seg_disk = spark.read.parquet(str(out_seg_dir))

    flag_row = (
        seg_disk.agg(
            F.count("*").alias("valid_on_disk"),
            F.sum(F.when(F.col("is_dwell_seg"), 1).otherwise(0)).alias("dwell_cnt"),
            F.sum(F.when(F.col("is_layover"), 1).otherwise(0)).alias("layover_cnt"),
            F.sum(F.when(F.col("is_dwell_seg") & F.col("is_layover"), 1).otherwise(0)).alias("both_dwell_layover"),
            F.sum(F.when((~F.col("is_dwell_seg")) & (~F.col("is_layover")), 1).otherwise(0)).alias("moving_cnt"),
            F.sum(F.when(F.col("is_outage_slot"), 1).otherwise(0)).alias("outage_cnt"),
            F.countDistinct("cell_id").alias("distinct_cells"),
        )
        .collect()[0]
    )
    valid_on_disk = int(flag_row["valid_on_disk"])
    assert valid_on_disk == valid_segments_expected, f"Disk segments {valid_on_disk} != {valid_segments_expected}"
    dwell_cnt = int(flag_row["dwell_cnt"])
    layover_cnt = int(flag_row["layover_cnt"])
    both_cnt = int(flag_row["both_dwell_layover"])
    moving_cnt = int(flag_row["moving_cnt"])
    outage_cnt = int(flag_row["outage_cnt"])
    distinct_cells = int(flag_row["distinct_cells"])

    moving_df = seg_disk.filter((~F.col("is_dwell_seg")) & (~F.col("is_layover")))
    moving_clean_df = moving_df.filter(~F.col("is_outage_slot"))
    moving_clean_non_aux_df = moving_clean_df.filter(~F.col("is_aux_stream_vd"))

    corr_avg_all = _speed_corr_metrics(moving_df, "reported_speed_avg")
    corr_end_all = _speed_corr_metrics(moving_df, "reported_speed_end")
    corr_start_all = _speed_corr_metrics(moving_df, "reported_speed_start")
    corr_avg_clean = _speed_corr_metrics(moving_clean_df, "reported_speed_avg")
    corr_avg_clean_non_aux = _speed_corr_metrics(moving_clean_non_aux_df, "reported_speed_avg")

    # Moving segments with reported speed > 0 (since protobuf omitted speed -> 0)
    moving_pos_spd = moving_df.filter(F.col("reported_speed_avg") > 0.0)
    corr_avg_pos = _speed_corr_metrics(moving_pos_spd, "reported_speed_avg")

    dist_row = (
        moving_df.agg(
            F.expr("percentile_approx(v_seg_kmh, array(0.05, 0.25, 0.50, 0.75, 0.95))").alias("v_pcts"),
            F.expr("percentile_approx(dt_sec, array(0.05, 0.50, 0.95))").alias("dt_pcts"),
            F.expr("percentile_approx(dist_m, array(0.05, 0.50, 0.95))").alias("dist_pcts"),
            F.sum("dist_m").alias("total_dist_m"),
            F.sum("dt_sec").alias("total_dt_sec"),
        )
        .collect()[0]
    )
    v_pcts = [round(float(x), 3) for x in dist_row["v_pcts"]]
    dt_pcts = [round(float(x), 2) for x in dist_row["dt_pcts"]]
    dist_pcts = [round(float(x), 2) for x in dist_row["dist_pcts"]]
    space_mean_overall = round((float(dist_row["total_dist_m"]) / float(dist_row["total_dt_sec"])) * 3.6, 4)

    parquet_files = list(out_seg_dir.rglob("*.parquet"))
    total_bytes = sum(p.stat().st_size for p in parquet_files)
    partition_dirs = sorted(p.name for p in out_seg_dir.glob("date_vn=*") if p.is_dir())
    timings["stage3_validation_s"] = round(time.time() - ts_stage, 2)

    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    result_data: Dict[str, Any] = {
        "segment_funnel": {
            "pings_in": rows_in,
            "total_raw_consecutive_pairs": total_raw_pairs,
            "invalid_dt_le_0": invalid_dt_le_0,
            "invalid_dt_gt_max": invalid_dt_gt_max,
            "invalid_dt_gt_max_pct": round(100.0 * invalid_dt_gt_max / total_raw_pairs, 4),
            "invalid_v_gt_max": invalid_v_gt_max,
            "invalid_v_gt_max_pct_of_raw": round(100.0 * invalid_v_gt_max / total_raw_pairs, 4),
            "valid_segments": valid_on_disk,
            "valid_segments_pct_of_raw_pairs": round(100.0 * valid_on_disk / total_raw_pairs, 4),
            "distinct_midpoint_cells": distinct_cells,
        },
        "segment_flags": {
            "dwell_segments": dwell_cnt,
            "dwell_pct_of_valid": round(100.0 * dwell_cnt / valid_on_disk, 4),
            "layover_segments": layover_cnt,
            "layover_pct_of_valid": round(100.0 * layover_cnt / valid_on_disk, 4),
            "both_dwell_and_layover": both_cnt,
            "moving_segments_non_dwell_non_layover": moving_cnt,
            "moving_pct_of_valid": round(100.0 * moving_cnt / valid_on_disk, 4),
            "outage_slot_segments": outage_cnt,
            "outage_slot_pct_of_valid": round(100.0 * outage_cnt / valid_on_disk, 4),
        },
        "speed_validation_moving_segments": {
            "v_seg_vs_reported_avg_all_moving": corr_avg_all,
            "v_seg_vs_reported_end_all_moving": corr_end_all,
            "v_seg_vs_reported_start_all_moving": corr_start_all,
            "v_seg_vs_reported_avg_non_outage": corr_avg_clean,
            "v_seg_vs_reported_avg_non_outage_non_aux": corr_avg_clean_non_aux,
            "v_seg_vs_reported_avg_positive_reported_speed": corr_avg_pos,
            "milestone_1_reference_r": 0.95,
        },
        "moving_segments_distribution": {
            "space_mean_speed_overall_kmh": space_mean_overall,
            "v_seg_kmh_percentiles": {"p5": v_pcts[0], "p25": v_pcts[1], "p50": v_pcts[2], "p75": v_pcts[3], "p95": v_pcts[4]},
            "dt_sec_percentiles": {"p5": dt_pcts[0], "p50": dt_pcts[1], "p95": dt_pcts[2]},
            "dist_m_percentiles": {"p5": dist_pcts[0], "p50": dist_pcts[1], "p95": dist_pcts[2]},
        },
        "storage_and_runtime": {
            "output_parquet_dir": cfg["paths"]["lake_segments"],
            "output_parquet_size_gb": round(total_bytes / (1024 ** 3), 4),
            "output_parquet_files": len(parquet_files),
            "output_partitions_count": len(partition_dirs),
            "stage_timings_s": timings,
            "total_runtime_s": total_runtime_s,
        },
    }

    out_json = write_result(
        "02_speed_validation.json",
        result_data,
        script="pipelines/batch/02_segments.py",
        input_ref=cfg["paths"]["lake_pings"],
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters=f"0 < dt <= {max_seg_dt}s, v_seg <= {max_spd} km/h; moving = ~is_dwell_seg & ~is_layover (layover < {layover_spd} km/h > {layover_min_sec}s)",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
    )
    print(f"[S2.2] DONE in {total_runtime_s}s! Wrote {out_json}")
    print(
        f"  valid={valid_on_disk:,} ({result_data['segment_funnel']['valid_segments_pct_of_raw_pairs']}%) | "
        f"dwell={result_data['segment_flags']['dwell_pct_of_valid']}% | "
        f"layover={result_data['segment_flags']['layover_pct_of_valid']}% | "
        f"moving={result_data['segment_flags']['moving_pct_of_valid']}%"
    )
    print(
        f"  corr(v_seg, reported_avg)={corr_avg_all['pearson_r']} | "
        f"corr(v_seg, reported_end)={corr_end_all['pearson_r']} | "
        f"space_mean={space_mean_overall} km/h"
    )


if __name__ == "__main__":
    main()
