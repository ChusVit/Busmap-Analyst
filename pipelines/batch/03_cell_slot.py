"""
S3.1 — Cell x 15-min Space-Mean Speed Aggregation (`pipelines/batch/03_cell_slot.py`).

Reads ONLY from `data/lake/segments/` (S2.2). All parameters loaded from `config/project.yaml`.
Filters moving segments (`~is_dwell_seg & ~is_layover`) and aggregates by `(cell_id, date_vn, slot_15m)`:
  - `v_sm_kmh = (sum(dist_m) / sum(dt_sec)) * 3.6`  (exact space-mean speed)
  - `n_buses = countDistinct(vehicle)`
  - `n_segments = count(*)`
  - `total_dt_sec = sum(dt_sec)`
  - `total_dist_m = sum(dist_m)`
  - `is_outage_slot` (boolean) & `aux_stream_seg_count` (for downstream sensitivity checks)

Outputs:
  - `data/lake/cell_slot/` partitioned by `date_vn` (Snappy Parquet)
  - `results/03_cell_slot_summary.json` with `_meta` provenance block

NOTE: Does NOT compute any train/test baselines or free-flow `v_ff` (that is S3.2).
"""
from __future__ import annotations

import os
import shutil
import sys
import time
from pathlib import Path
from typing import Any, Dict

from pyspark.sql import SparkSession, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import write_result


def main() -> None:
    t0 = time.time()
    timings: Dict[str, float] = {}
    cfg = load_config()

    seg_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    out_cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    assert seg_dir.exists(), f"Segments directory not found: {seg_dir}"

    cal = cfg["calendar"]
    th = cfg["thresholds"]
    med_min_buses = int(th["confidence_medium_min_buses"])
    high_min_buses = int(th["confidence_high_min_buses"])

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S3.1-CellSlot")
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
    # Stage 1: Read segments, filter moving, aggregate by (cell_id, date_vn, slot_15m)
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S3.1] Stage 1: Reading segments, filtering moving (~dwell & ~layover), aggregating cell x 15-min...")
    seg_df = spark.read.parquet(str(seg_dir))
    rows_in = int(seg_df.count())

    moving_df = seg_df.filter((~F.col("is_dwell_seg")) & (~F.col("is_layover")))

    cell_slot_df = (
        moving_df.groupBy("cell_id", "date_vn", "slot_15m", "slot_start", "hour_vn", "day_type")
        .agg(
            F.sum("dist_m").alias("total_dist_m"),
            F.sum("dt_sec").cast("long").alias("total_dt_sec"),
            F.countDistinct("vehicle").cast("int").alias("n_buses"),
            F.count("*").cast("int").alias("n_segments"),
            (F.max(F.col("is_outage_slot").cast("int")) > F.lit(0)).alias("is_outage_slot"),
            F.sum(F.when(F.col("is_aux_stream_vd"), 1).otherwise(0)).cast("int").alias("aux_stream_seg_count"),
            F.avg("reported_speed_avg").alias("mean_reported_speed_kmh"),
        )
        .filter(F.col("total_dt_sec") > F.lit(0))
        .withColumn("v_sm_kmh", (F.col("total_dist_m") / F.col("total_dt_sec")) * F.lit(3.6))
        .select(
            "cell_id",
            "slot_15m",
            "slot_start",
            "hour_vn",
            "day_type",
            "v_sm_kmh",
            "n_buses",
            "n_segments",
            "total_dt_sec",
            "total_dist_m",
            "mean_reported_speed_kmh",
            "is_outage_slot",
            "aux_stream_seg_count",
            "date_vn",
        )
    )

    if out_cs_dir.exists():
        shutil.rmtree(out_cs_dir)
    out_cs_dir.parent.mkdir(parents=True, exist_ok=True)
    (
        cell_slot_df.repartition("date_vn")
        .sortWithinPartitions("cell_id", "slot_15m")
        .write.mode("overwrite")
        .partitionBy("date_vn")
        .parquet(str(out_cs_dir))
    )
    timings["stage1_aggregate_and_write_s"] = round(time.time() - ts_stage, 2)

    # ------------------------------------------------------------------
    # Stage 2: Verify on disk & summarize coverage/distribution
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S3.1] Stage 2: Verifying written cell_slot Parquet lake and computing summary stats...")
    cs_disk = spark.read.parquet(str(out_cs_dir))

    ov = (
        cs_disk.agg(
            F.count("*").alias("total_cell_slots"),
            F.countDistinct("cell_id").alias("distinct_cells"),
            F.countDistinct("date_vn").alias("distinct_dates_vn"),
            F.sum("n_segments").alias("total_moving_segments_sum"),
            F.sum("total_dist_m").alias("total_dist_m_sum"),
            F.sum("total_dt_sec").alias("total_dt_sec_sum"),
            F.sum(F.when(F.col("n_buses") >= F.lit(med_min_buses), 1).otherwise(0)).alias("slots_ge_med_buses"),
            F.sum(F.when(F.col("n_buses") >= F.lit(high_min_buses), 1).otherwise(0)).alias("slots_ge_high_buses"),
            F.sum(F.when(F.col("is_outage_slot"), 1).otherwise(0)).alias("outage_cell_slots"),
            F.sum(F.when(F.col("aux_stream_seg_count") > 0, 1).otherwise(0)).alias("aux_touched_cell_slots"),
            F.expr("percentile_approx(v_sm_kmh, array(0.05, 0.25, 0.50, 0.75, 0.95))").alias("v_sm_pcts"),
            F.avg("v_sm_kmh").alias("mean_v_sm_kmh"),
            F.expr("percentile_approx(n_buses, array(0.50, 0.75, 0.95))").alias("nb_pcts"),
            F.expr("percentile_approx(n_segments, array(0.50, 0.75, 0.95))").alias("ns_pcts"),
            F.expr("percentile_approx(total_dt_sec, array(0.50, 0.75, 0.95))").alias("dt_pcts"),
        )
        .collect()[0]
    )

    total_cs = int(ov["total_cell_slots"])
    distinct_cells = int(ov["distinct_cells"])
    distinct_dates = int(ov["distinct_dates_vn"])
    total_moving_sum = int(ov["total_moving_segments_sum"])
    overall_v_sm = round((float(ov["total_dist_m_sum"]) / float(ov["total_dt_sec_sum"])) * 3.6, 4)
    v_pcts = [round(float(x), 3) for x in ov["v_sm_pcts"]]
    nb_pcts = [int(round(float(x))) for x in ov["nb_pcts"]]
    ns_pcts = [int(round(float(x))) for x in ov["ns_pcts"]]
    dt_pcts = [int(round(float(x))) for x in ov["dt_pcts"]]

    # Per-cell slot count distribution (informs S3.2 minimum cell coverage threshold)
    cell_cov_row = (
        cs_disk.filter(~F.col("is_outage_slot"))
        .groupBy("cell_id")
        .agg(
            F.count("*").alias("n_slots"),
            F.sum(F.when(F.col("n_buses") >= F.lit(med_min_buses), 1).otherwise(0)).alias("n_slots_ge2"),
        )
        .agg(
            F.count("*").alias("cells_total_non_outage"),
            F.sum(F.when(F.col("n_slots") >= 100, 1).otherwise(0)).alias("cells_ge_100_slots"),
            F.sum(F.when(F.col("n_slots") >= 500, 1).otherwise(0)).alias("cells_ge_500_slots"),
            F.sum(F.when(F.col("n_slots") >= 1000, 1).otherwise(0)).alias("cells_ge_1000_slots"),
            F.sum(F.when(F.col("n_slots_ge2") >= 100, 1).otherwise(0)).alias("cells_ge_100_slots_ge2buses"),
            F.sum(F.when(F.col("n_slots_ge2") >= 500, 1).otherwise(0)).alias("cells_ge_500_slots_ge2buses"),
        )
        .collect()[0]
    )

    parquet_files = list(out_cs_dir.rglob("*.parquet"))
    total_bytes = sum(p.stat().st_size for p in parquet_files)
    partition_dirs = sorted(p.name for p in out_cs_dir.glob("date_vn=*") if p.is_dir())
    timings["stage2_verify_summary_s"] = round(time.time() - ts_stage, 2)

    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    result_data: Dict[str, Any] = {
        "overview": {
            "valid_segments_in": rows_in,
            "moving_segments_aggregated": total_moving_sum,
            "total_cell_slot_rows": total_cs,
            "distinct_cells": distinct_cells,
            "distinct_dates_vn": distinct_dates,
            "overall_network_space_mean_kmh": overall_v_sm,
            "mean_cell_slot_v_sm_kmh": round(float(ov["mean_v_sm_kmh"]), 4),
            "outage_cell_slots": int(ov["outage_cell_slots"]),
            "outage_cell_slots_pct": round(100.0 * int(ov["outage_cell_slots"]) / total_cs, 4),
            "aux_touched_cell_slots": int(ov["aux_touched_cell_slots"]),
            "aux_touched_cell_slots_pct": round(100.0 * int(ov["aux_touched_cell_slots"]) / total_cs, 4),
        },
        "confidence_breakdown": {
            f"n_buses_ge_{med_min_buses}_count": int(ov["slots_ge_med_buses"]),
            f"n_buses_ge_{med_min_buses}_pct": round(100.0 * int(ov["slots_ge_med_buses"]) / total_cs, 4),
            f"n_buses_ge_{high_min_buses}_count": int(ov["slots_ge_high_buses"]),
            f"n_buses_ge_{high_min_buses}_pct": round(100.0 * int(ov["slots_ge_high_buses"]) / total_cs, 4),
        },
        "distributions": {
            "v_sm_kmh_percentiles": {"p5": v_pcts[0], "p25": v_pcts[1], "p50": v_pcts[2], "p75": v_pcts[3], "p95": v_pcts[4]},
            "n_buses_percentiles": {"p50": nb_pcts[0], "p75": nb_pcts[1], "p95": nb_pcts[2]},
            "n_segments_percentiles": {"p50": ns_pcts[0], "p75": ns_pcts[1], "p95": ns_pcts[2]},
            "total_dt_sec_percentiles": {"p50": dt_pcts[0], "p75": dt_pcts[1], "p95": dt_pcts[2]},
        },
        "cell_coverage_non_outage": {
            "cells_total_non_outage": int(cell_cov_row["cells_total_non_outage"]),
            "cells_ge_100_slots": int(cell_cov_row["cells_ge_100_slots"]),
            "cells_ge_500_slots": int(cell_cov_row["cells_ge_500_slots"]),
            "cells_ge_1000_slots": int(cell_cov_row["cells_ge_1000_slots"]),
            "cells_ge_100_slots_ge2buses": int(cell_cov_row["cells_ge_100_slots_ge2buses"]),
            "cells_ge_500_slots_ge2buses": int(cell_cov_row["cells_ge_500_slots_ge2buses"]),
        },
        "storage_and_runtime": {
            "output_parquet_dir": cfg["paths"]["lake_cell_slot"],
            "output_parquet_size_gb": round(total_bytes / (1024 ** 3), 4),
            "output_parquet_files": len(parquet_files),
            "output_partitions_count": len(partition_dirs),
            "stage_timings_s": timings,
            "total_runtime_s": total_runtime_s,
        },
    }

    out_json = write_result(
        "03_cell_slot_summary.json",
        result_data,
        script="pipelines/batch/03_cell_slot.py",
        input_ref=cfg["paths"]["lake_segments"],
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters="moving segments (~is_dwell_seg & ~is_layover); grouped by (cell_id, date_vn, slot_15m); v_sm = sum(dist)/sum(dt)*3.6",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
    )
    print(f"[S3.1] DONE in {total_runtime_s}s! Wrote {out_json}")
    print(
        f"  moving_segs={total_moving_sum:,} -> cell_slots={total_cs:,} | "
        f"cells={distinct_cells:,} | v_sm_overall={overall_v_sm} km/h | "
        f"size={result_data['storage_and_runtime']['output_parquet_size_gb']} GB"
    )


if __name__ == "__main__":
    main()
