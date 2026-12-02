"""
S3.2b — Train-Only Free-Flow (`v_ff`) & Historical Profile Baselines (`pipelines/batch/04_baselines.py`).

Reads ONLY train partitions (`date_vn <= splits.train_end`) from `data/lake/cell_slot/` for baseline
computation (enforced by `assert_train_only`). Uses speed-invariant distance threshold
`thresholds.min_cell_slot_dist_m` (= 150 m) per REVIEW #2-P3a.

Outputs:
  - `data/lake/baselines/free_flow/` (Snappy Parquet)
  - `data/lake/baselines/hist_profile/` (Snappy Parquet)
  - `results/04_baselines_summary.json` (with `_meta`, `v_ff` distribution, `ff_source` counts,
    sensitivity over `min_cell_slot_dist_m in {0, 150, 250}`, common-cell median comparison,
    and weighted daytime bus-km / cell-slot coverage)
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


def _daytime_congestion_sensitivity(train_cs_df, ff_df, cfg: Dict[str, Any], min_dist_m: float) -> Dict[str, Any]:
    """Computes v_ff summary and daytime (7-18h, weekday, train, non-outage) r < 0.4 / r < 0.6 rates."""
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

    daytime = (
        train_cs_df.filter(
            (F.col("day_type") == F.lit("weekday"))
            & F.col("hour_vn").between(7, 18)
            & (~F.col("is_outage_slot"))
            & (F.col("total_dist_m") >= F.lit(min_dist_m))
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
        "min_cell_slot_dist_m": int(min_dist_m),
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
    min_dist_default = float(cfg["thresholds"]["min_cell_slot_dist_m"])

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S3.2b-Baselines")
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
    print(f"[S3.2b] Stage 1: Reading cell_slot partitions strictly with date_vn <= {train_end}...")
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
    print(f"[S3.2b] Stage 2: Computing free_flow & hist_profile (min_cell_slot_dist_m={min_dist_default})...")
    ff_df = compute_free_flow(train_cs_df, cfg, min_dist_m=min_dist_default)
    hp_df = compute_hist_profile(train_cs_df, cfg, min_dist_m=min_dist_default)

    if ff_out_dir.exists():
        shutil.rmtree(ff_out_dir)
    if hp_out_dir.exists():
        shutil.rmtree(hp_out_dir)
    baselines_dir.mkdir(parents=True, exist_ok=True)

    ff_df.coalesce(1).orderBy("cell_id").write.mode("overwrite").parquet(str(ff_out_dir))
    hp_df.coalesce(4).sortWithinPartitions("cell_id", "day_type", "slot_15m").write.mode("overwrite").parquet(str(hp_out_dir))
    timings["stage2_compute_write_s"] = round(time.time() - ts_stage, 2)

    # ------------------------------------------------------------------
    # Stage 3: Summarize baselines, run dist sensitivity {0, 150, 250},
    #          common-cell comparison, and weighted daytime coverage
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S3.2b] Stage 3: Summarizing baselines, dist sensitivity {0, 150, 250}, common cells & weighted coverage...")
    ff_disk = spark.read.parquet(str(ff_out_dir)).cache()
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

    # Sensitivity over min_cell_slot_dist_m in {0, 150, 250} + common-cell comparison
    dist_grid = [0, 150, 250]
    ff_by_thresh: Dict[int, Any] = {}
    sensitivity_rows: List[Dict[str, Any]] = []
    for d_val in dist_grid:
        ff_s = ff_disk if float(d_val) == min_dist_default else compute_free_flow(train_cs_df, cfg, min_dist_m=float(d_val)).cache()
        ff_by_thresh[d_val] = ff_s
        sensitivity_rows.append(_daytime_congestion_sensitivity(train_cs_df, ff_s, cfg, float(d_val)))

    # Common cells across ALL thresholds {0, 150, 250}
    c0 = ff_by_thresh[0].filter(F.col("v_ff_kmh").isNotNull()).select("cell_id", F.col("v_ff_kmh").alias("v0"))
    c150 = ff_by_thresh[150].filter(F.col("v_ff_kmh").isNotNull()).select("cell_id", F.col("v_ff_kmh").alias("v150"))
    c250 = ff_by_thresh[250].filter(F.col("v_ff_kmh").isNotNull()).select("cell_id", F.col("v_ff_kmh").alias("v250"))
    common_df = c0.join(c150, on="cell_id", how="inner").join(c250, on="cell_id", how="inner")
    comm_row = (
        common_df.agg(
            F.count("*").alias("n_common"),
            F.expr("percentile(v0, 0.50)").alias("med_0"),
            F.expr("percentile(v150, 0.50)").alias("med_150"),
            F.expr("percentile(v250, 0.50)").alias("med_250"),
            F.expr("percentile(v150 / v0, 0.50)").alias("med_ratio_150_vs_0"),
            F.expr("percentile(v250 / v0, 0.50)").alias("med_ratio_250_vs_0"),
        )
        .collect()[0]
    )
    common_cells_comparison = {
        "common_cells_count": int(comm_row["n_common"]),
        "median_v_ff_kmh_by_threshold": {
            "0m": round(float(comm_row["med_0"]), 3),
            "150m": round(float(comm_row["med_150"]), 3),
            "250m": round(float(comm_row["med_250"]), 3),
        },
        "median_cell_ratio_150m_vs_0m": round(float(comm_row["med_ratio_150_vs_0"]), 4),
        "median_cell_ratio_250m_vs_0m": round(float(comm_row["med_ratio_250_vs_0"]), 4),
    }

    # Weighted daytime coverage (7-18h, ALL days, NOT outage) — evaluation only, NOT used to fit baselines!
    full_cs_daytime = (
        spark.read.parquet(str(cs_dir))
        .filter(F.col("hour_vn").between(7, 18) & (~F.col("is_outage_slot")))
        .join(F.broadcast(ff_disk.select("cell_id", F.col("v_ff_kmh").isNotNull().alias("_has_ff"))), on="cell_id", how="left")
        .withColumn("has_ff", F.coalesce(F.col("_has_ff"), F.lit(False)))
    )
    cov_row = (
        full_cs_daytime.agg(
            F.sum("total_dist_m").alias("tot_dist_m"),
            F.sum(F.when(F.col("has_ff"), F.col("total_dist_m")).otherwise(0.0)).alias("cov_dist_m"),
            F.count("*").alias("tot_slots"),
            F.sum(F.when(F.col("has_ff"), 1).otherwise(0)).alias("cov_slots"),
            F.sum(F.when(F.col("total_dist_m") >= F.lit(min_dist_default), F.col("total_dist_m")).otherwise(0.0)).alias("tot_dist_m_ge150"),
            F.sum(
                F.when(F.col("has_ff") & (F.col("total_dist_m") >= F.lit(min_dist_default)), F.col("total_dist_m")).otherwise(0.0)
            ).alias("cov_dist_m_ge150"),
            F.sum(F.when(F.col("total_dist_m") >= F.lit(min_dist_default), 1).otherwise(0)).alias("tot_slots_ge150"),
            F.sum(
                F.when(F.col("has_ff") & (F.col("total_dist_m") >= F.lit(min_dist_default)), 1).otherwise(0)
            ).alias("cov_slots_ge150"),
        )
        .collect()[0]
    )
    weighted_coverage = {
        "scope": "daytime (hour_vn 7..18), all dates, NOT is_outage_slot",
        "all_daytime_cell_slots": {
            "total_bus_km": round(float(cov_row["tot_dist_m"]) / 1000.0, 2),
            "covered_bus_km": round(float(cov_row["cov_dist_m"]) / 1000.0, 2),
            "bus_km_coverage_pct": round(100.0 * float(cov_row["cov_dist_m"]) / float(cov_row["tot_dist_m"]), 4),
            "total_cell_slots": int(cov_row["tot_slots"]),
            "covered_cell_slots": int(cov_row["cov_slots"]),
            "cell_slot_coverage_pct": round(100.0 * int(cov_row["cov_slots"]) / int(cov_row["tot_slots"]), 4),
        },
        f"daytime_cell_slots_ge_{int(min_dist_default)}m": {
            "total_bus_km": round(float(cov_row["tot_dist_m_ge150"]) / 1000.0, 2),
            "covered_bus_km": round(float(cov_row["cov_dist_m_ge150"]) / 1000.0, 2),
            "bus_km_coverage_pct": round(100.0 * float(cov_row["cov_dist_m_ge150"]) / float(cov_row["tot_dist_m_ge150"]), 4),
            "total_cell_slots": int(cov_row["tot_slots_ge150"]),
            "covered_cell_slots": int(cov_row["cov_slots_ge150"]),
            "cell_slot_coverage_pct": round(100.0 * int(cov_row["cov_slots_ge150"]) / int(cov_row["tot_slots_ge150"]), 4),
        },
    }

    for d_val, df_tmp in ff_by_thresh.items():
        if float(d_val) != min_dist_default:
            df_tmp.unpersist()
    ff_disk.unpersist()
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
            "min_cell_slot_dist_m": int(min_dist_default),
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
        "sensitivity_min_cell_slot_dist_m": sensitivity_rows,
        "common_cells_comparison_across_dist_thresholds": common_cells_comparison,
        "weighted_daytime_coverage": weighted_coverage,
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
        filters=f"TRAIN ONLY (date_vn <= {train_end}), NOT is_outage_slot, total_dist_m >= {int(min_dist_default)}m",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
    )
    print(f"[S3.2b] DONE in {total_runtime_s}s! Wrote {out_json}")
    print(
        f"  cells_with_v_ff={ff_ov['n_with_ff']:,} (primary={ff_ov['n_primary']:,}, "
        f"fallback={ff_ov['n_fallback']:,}, none={ff_ov['n_none']:,}) | "
        f"v_ff p5/p50/p95={ff_pcts[0]}/{ff_pcts[2]}/{ff_pcts[4]} km/h"
    )
    print(
        f"  common_cells (n={common_cells_comparison['common_cells_count']:,}): "
        f"p50(0m)={common_cells_comparison['median_v_ff_kmh_by_threshold']['0m']} | "
        f"p50(150m)={common_cells_comparison['median_v_ff_kmh_by_threshold']['150m']} | "
        f"p50(250m)={common_cells_comparison['median_v_ff_kmh_by_threshold']['250m']}"
    )
    print(
        f"  weighted daytime coverage: bus_km={weighted_coverage['all_daytime_cell_slots']['bus_km_coverage_pct']}% | "
        f"cell_slots={weighted_coverage['all_daytime_cell_slots']['cell_slot_coverage_pct']}%"
    )


if __name__ == "__main__":
    main()
