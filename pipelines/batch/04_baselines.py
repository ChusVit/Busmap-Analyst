"""
S3.2 — Train-Only Free-Flow (`v_ff`) & Historical Profile Baselines (`pipelines/batch/04_baselines.py`).

Reads ONLY train partitions (`date_vn <= splits.train_end`) from `data/lake/cell_slot/` (S3.1).
Delegates all baseline calculations to single-source functions in `pipelines/common/baselines.py`.

Outputs:
  - `data/lake/baselines/free_flow/` (Snappy Parquet)
  - `data/lake/baselines/hist_profile/` (Snappy Parquet)
  - `results/04_baselines_summary.json` (with `_meta`, `v_ff` distribution, `ff_source` counts,
    and sensitivity table over `min_cell_slot_dt_sec in {0, 60, 120}`)
"""
from __future__ import annotations

import os
import shutil
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

from pyspark.sql import SparkSession, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.baselines import assert_train_only, compute_free_flow, compute_hist_profile
from pipelines.common.config import load_config
from pipelines.common.results import write_result


def _daytime_congestion_sensitivity(train_cs_df, ff_df, cfg: Dict[str, Any], min_dt_sec: int) -> Dict[str, Any]:
    """Computes v_ff summary and daytime (7-19h, weekday, train, non-outage) r < 0.4 / r < 0.6 rates."""
    th = cfg["thresholds"]
    severe_th = float(th["congested_min"])   # 0.40
    cong_th = float(th["moderate_min"])      # 0.60

    ff_stats = (
        ff_df.agg(
            F.sum(F.when(F.col("ff_source") == "free_flow_hours", 1).otherwise(0)).alias("n_primary"),
            F.sum(F.when(F.col("ff_source") == "fallback_hours", 1).otherwise(0)).alias("n_fallback"),
            F.sum(F.when(F.col("ff_source") == "none", 1).otherwise(0)).alias("n_none"),
            F.sum(F.when(F.col("v_ff_kmh").isNotNull(), 1).otherwise(0)).alias("n_with_ff"),
            F.expr("percentile(v_ff_kmh, array(0.05, 0.50, 0.95))").alias("v_ff_pcts"),
        )
        .collect()[0]
    )
    pcts = [round(float(x), 3) for x in ff_stats["v_ff_pcts"]]

    # Daytime: 07:00-18:59 (hour_vn in 7..18), weekday, train, non-outage, total_dt_sec >= min_dt_sec
    daytime = (
        train_cs_df.filter(
            (F.col("day_type") == F.lit("weekday"))
            & F.col("hour_vn").between(7, 18)
            & (~F.col("is_outage_slot"))
            & (F.col("total_dt_sec") >= F.lit(min_dt_sec))
        )
        .join(F.broadcast(ff_df.filter(F.col("v_ff_kmh").isNotNull()).select("cell_id", "v_ff_kmh")), on="cell_id", how="inner")
        .withColumn("r", F.col("v_sm_kmh") / F.col("v_ff_kmh"))
        .agg(
            F.count("*").alias("n_slots"),
            F.sum(F.when(F.col("r") < F.lit(severe_th), 1).otherwise(0)).alias("n_r_lt_04"),
            F.sum(F.when(F.col("r") < F.lit(cong_th), 1).otherwise(0)).alias("n_r_lt_06"),
            F.expr("percentile(r, 0.50)").alias("r_p50"),
        )
        .collect()[0]
    )
    n_slots = int(daytime["n_slots"])
    return {
        "min_cell_slot_dt_sec": min_dt_sec,
        "cells_with_v_ff": int(ff_stats["n_with_ff"]),
        "cells_free_flow_hours": int(ff_stats["n_primary"]),
        "cells_fallback_hours": int(ff_stats["n_fallback"]),
        "cells_none": int(ff_stats["n_none"]),
        "v_ff_p5_kmh": pcts[0],
        "v_ff_p50_kmh": pcts[1],
        "v_ff_p95_kmh": pcts[2],
        "daytime_weekday_train_slots": n_slots,
        "pct_r_lt_0_4": round(100.0 * int(daytime["n_r_lt_04"]) / n_slots, 4) if n_slots else None,
        "pct_r_lt_0_6": round(100.0 * int(daytime["n_r_lt_06"]) / n_slots, 4) if n_slots else None,
        "daytime_r_p50": round(float(daytime["r_p50"]), 4) if daytime["r_p50"] is not None else None,
    }


def main() -> None:
    t0 = time.time()
    timings: Dict[str, float] = {}
    cfg = load_config()

    cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    baselines_dir = REPO_ROOT / cfg["paths"]["baselines_dir"]
    ff_out_dir = baselines_dir / "free_flow"
    hp_out_dir = baselines_dir / "hist_profile"
    assert cs_dir.exists(), f"cell_slot directory not found: {cs_dir}"

    train_start = str(cfg["splits"]["train_start"])
    train_end = str(cfg["splits"]["train_end"])
    min_dt_default = int(cfg["thresholds"]["min_cell_slot_dt_sec"])

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S3.2-Baselines")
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
    # Stage 1: Anti-leakage read — prune date_vn <= splits.train_end IMMEDIATELY on read
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print(f"[S3.2] Stage 1: Reading cell_slot partitions strictly with date_vn <= {train_end}...")
    train_cs_df = spark.read.parquet(str(cs_dir)).filter(F.col("date_vn") <= F.lit(train_end)).cache()
    max_date_used, train_days_used, train_dates_used = assert_train_only(train_cs_df, train_end)
    rows_in = int(train_cs_df.count())
    timings["stage1_read_train_s"] = round(time.time() - ts_stage, 2)
    print(
        f"  ANTI-LEAKAGE PASS: train_days_used={train_days_used} "
        f"({train_dates_used[0]}..{max_date_used} <= {train_end}), rows_in={rows_in:,} [{timings['stage1_read_train_s']}s]"
    )

    # ------------------------------------------------------------------
    # Stage 2: Compute free-flow (v_ff) & historical profile and write Parquet
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print(f"[S3.2] Stage 2: Computing free_flow & hist_profile (min_cell_slot_dt_sec={min_dt_default})...")
    ff_df = compute_free_flow(train_cs_df, cfg, min_dt_sec=min_dt_default)
    hp_df = compute_hist_profile(train_cs_df, cfg, min_dt_sec=min_dt_default)

    if ff_out_dir.exists():
        shutil.rmtree(ff_out_dir)
    if hp_out_dir.exists():
        shutil.rmtree(hp_out_dir)
    baselines_dir.mkdir(parents=True, exist_ok=True)

    ff_df.coalesce(1).orderBy("cell_id").write.mode("overwrite").parquet(str(ff_out_dir))
    hp_df.coalesce(4).sortWithinPartitions("cell_id", "day_type", "slot_15m").write.mode("overwrite").parquet(str(hp_out_dir))
    timings["stage2_compute_write_s"] = round(time.time() - ts_stage, 2)

    # ------------------------------------------------------------------
    # Stage 3: Verify written baselines & run sensitivity over min_dt in {0, 60, 120}
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S3.2] Stage 3: Summarizing baselines & running sensitivity for min_cell_slot_dt_sec in {0, 60, 120}...")
    ff_disk = spark.read.parquet(str(ff_out_dir))
    hp_disk = spark.read.parquet(str(hp_out_dir))

    ff_ov = (
        ff_disk.agg(
            F.count("*").alias("total_train_cells"),
            F.sum(F.when(F.col("ff_source") == "free_flow_hours", 1).otherwise(0)).alias("n_primary"),
            F.sum(F.when(F.col("ff_source") == "fallback_hours", 1).otherwise(0)).alias("n_fallback"),
            F.sum(F.when(F.col("ff_source") == "none", 1).otherwise(0)).alias("n_none"),
            F.sum(F.when(F.col("v_ff_kmh").isNotNull(), 1).otherwise(0)).alias("n_with_ff"),
            F.expr("percentile(v_ff_kmh, array(0.05, 0.25, 0.50, 0.75, 0.95))").alias("v_ff_pcts"),
            F.avg("v_ff_kmh").alias("v_ff_mean"),
        )
        .collect()[0]
    )
    ff_pcts = [round(float(x), 3) for x in ff_ov["v_ff_pcts"]]

    by_src_rows = (
        ff_disk.filter(F.col("v_ff_kmh").isNotNull())
        .groupBy("ff_source")
        .agg(
            F.count("*").alias("n_cells"),
            F.expr("percentile(v_ff_kmh, array(0.05, 0.50, 0.95))").alias("pcts"),
        )
        .collect()
    )
    by_src_summary = {
        str(r["ff_source"]): {
            "n_cells": int(r["n_cells"]),
            "p5_kmh": round(float(r["pcts"][0]), 3),
            "p50_kmh": round(float(r["pcts"][1]), 3),
            "p95_kmh": round(float(r["pcts"][2]), 3),
        }
        for r in by_src_rows
    }

    hp_ov = (
        hp_disk.agg(
            F.count("*").alias("total_groups"),
            F.sum(F.when(F.col("v_hist_median_kmh").isNotNull(), 1).otherwise(0)).alias("valid_groups"),
            F.sum(F.when(F.col("v_hist_median_kmh").isNull(), 1).otherwise(0)).alias("null_groups"),
            F.countDistinct(F.when(F.col("v_hist_median_kmh").isNotNull(), F.col("cell_id"))).alias("valid_cells"),
            F.expr("percentile(v_hist_median_kmh, array(0.05, 0.50, 0.95))").alias("hp_pcts"),
        )
        .collect()[0]
    )
    hp_pcts = [round(float(x), 3) for x in hp_ov["hp_pcts"]]

    sensitivity_rows: List[Dict[str, Any]] = []
    for dt_val in [0, 60, 120]:
        ff_s = ff_disk if dt_val == min_dt_default else compute_free_flow(train_cs_df, cfg, min_dt_sec=dt_val)
        sensitivity_rows.append(_daytime_congestion_sensitivity(train_cs_df, ff_s, cfg, dt_val))

    train_cs_df.unpersist()
    timings["stage3_summary_sensitivity_s"] = round(time.time() - ts_stage, 2)

    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    result_data: Dict[str, Any] = {
        "train_leakage_check": {
            "train_start_config": train_start,
            "train_end_config": train_end,
            "min_date_used": train_dates_used[0],
            "max_date_used": max_date_used,
            "train_days_used": train_days_used,
            "assert_max_date_le_train_end": max_date_used <= train_end,
            "train_cell_slot_rows_in": rows_in,
        },
        "free_flow_summary": {
            "min_cell_slot_dt_sec": min_dt_default,
            "min_ff_cell_slots": int(cfg["temporal"]["min_ff_cell_slots"]),
            "free_flow_hours": [int(h) for h in cfg["temporal"]["free_flow_hours"]],
            "free_flow_fallback_hours": [int(h) for h in cfg["temporal"]["free_flow_fallback_hours"]],
            "free_flow_percentile": float(cfg["temporal"]["free_flow_percentile"]),
            "total_train_cells": int(ff_ov["total_train_cells"]),
            "cells_with_v_ff": int(ff_ov["n_with_ff"]),
            "milestone_1_cells_reference": 1894,
            "cells_by_ff_source": {
                "free_flow_hours": int(ff_ov["n_primary"]),
                "fallback_hours": int(ff_ov["n_fallback"]),
                "none": int(ff_ov["n_none"]),
            },
            "v_ff_kmh_percentiles": {
                "p5": ff_pcts[0],
                "p25": ff_pcts[1],
                "p50": ff_pcts[2],
                "p75": ff_pcts[3],
                "p95": ff_pcts[4],
                "mean": round(float(ff_ov["v_ff_mean"]), 3),
            },
            "by_ff_source": by_src_summary,
        },
        "hist_profile_summary": {
            "min_profile_days": int(cfg["temporal"]["min_profile_days"]),
            "total_groups": int(hp_ov["total_groups"]),
            "valid_groups_ge_min_days": int(hp_ov["valid_groups"]),
            "null_groups_lt_min_days": int(hp_ov["null_groups"]),
            "distinct_cells_with_valid_profile": int(hp_ov["valid_cells"]),
            "v_hist_median_kmh_percentiles": {"p5": hp_pcts[0], "p50": hp_pcts[1], "p95": hp_pcts[2]},
        },
        "sensitivity_min_cell_slot_dt_sec": sensitivity_rows,
        "storage_and_runtime": {
            "free_flow_dir": str(ff_out_dir.relative_to(REPO_ROOT)),
            "hist_profile_dir": str(hp_out_dir.relative_to(REPO_ROOT)),
            "stage_timings_s": timings,
            "total_runtime_s": total_runtime_s,
        },
    }

    out_json = write_result(
        "04_baselines_summary.json",
        result_data,
        script="pipelines/batch/04_baselines.py",
        input_ref=f"{cfg['paths']['lake_cell_slot']} (date_vn <= {train_end})",
        date_range=[train_dates_used[0], max_date_used],
        filters=f"TRAIN ONLY (date_vn <= {train_end}), NOT is_outage_slot, total_dt_sec >= {min_dt_default}s",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
    )
    print(f"[S3.2] DONE in {total_runtime_s}s! Wrote {out_json}")
    print(
        f"  cells_with_v_ff={ff_ov['n_with_ff']:,} (primary={ff_ov['n_primary']:,}, "
        f"fallback={ff_ov['n_fallback']:,}, none={ff_ov['n_none']:,}) | "
        f"v_ff p5/p50/p95={ff_pcts[0]}/{ff_pcts[2]}/{ff_pcts[4]} km/h"
    )
    for s in sensitivity_rows:
        print(
            f"  [sens dt>={s['min_cell_slot_dt_sec']:3d}s] cells={s['cells_with_v_ff']:,} | "
            f"v_ff_p50={s['v_ff_p50_kmh']} km/h | daytime r<0.4={s['pct_r_lt_0_4']}% | r<0.6={s['pct_r_lt_0_6']}%"
        )


if __name__ == "__main__":
    main()
