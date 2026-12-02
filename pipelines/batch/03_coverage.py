"""
S3.3 — Window Size Coverage & Noise Analysis (`pipelines/batch/03_coverage.py`).

Reads from `data/lake/segments/` (S2.2), `data/lake/baselines/free_flow/` (S3.2b), and `results/01_outage_slots.csv`.
Uses ONLY moving segments (`~is_dwell_seg & ~is_layover & ~is_outage_slot`).

Evaluates window sizes 5 / 15 / 30 minutes on 3 measurable criteria (NO invented "responsiveness score"):
  (a) % cell-windows with n_buses >= 2 under TWO explicit denominators:
      (i)  observed cell-windows (>= 1 moving segment)
      (ii) full service grid: all cells with v_ff x all non-outage service-hour windows (51 full VN days)
  (b) Estimation noise: median |v_sm(t) - v_sm(t+1)| (and std of diff) between adjacent windows
      (same cell, same date, win_idx(t+1) == win_idx(t) + 1) where BOTH have total_dist_m >= min_cell_slot_dist_m.
  (c) Bus-km weighted coverage (% total moving non-outage bus-km in cell-windows with >= 2 buses).

Output: `results/03_coverage.json` (with `_meta`).
"""
from __future__ import annotations

import csv
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from pyspark.sql import SparkSession, Window, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import write_result


def _load_outage_minute_ranges(outage_csv: Path, slot_minutes: int) -> Dict[str, Set[int]]:
    """Returns dict[date_vn -> set of outage start-minutes-of-day (each covering slot_minutes)]."""
    out: Dict[str, Set[int]] = {}
    with outage_csv.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            d = row["date_vn"].strip()
            hh, mm = map(int, row["slot_start"].strip().split(":"))
            start_m = hh * 60 + mm
            out.setdefault(d, set()).add(start_m)
    return out


def _window_overlaps_outage(win_start_min: int, win_min: int, outage_starts: Set[int], slot_min: int) -> bool:
    win_end_min = win_start_min + win_min
    for os_m in outage_starts:
        if max(win_start_min, os_m) < min(win_end_min, os_m + slot_min):
            return True
    return False


def main() -> None:
    t0 = time.time()
    cfg = load_config()

    seg_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    outage_csv = REPO_ROOT / cfg["paths"]["results_dir"] / "01_outage_slots.csv"

    assert seg_dir.exists(), f"Segments dir not found: {seg_dir}"
    assert ff_dir.exists(), f"Free-flow baselines dir not found: {ff_dir}"
    assert outage_csv.exists(), f"Outage CSV not found: {outage_csv}"

    tz_name = cfg["project"]["timezone"]
    cal = cfg["calendar"]
    temp = cfg["temporal"]
    th = cfg["thresholds"]

    svc_start_h = int(temp["service_start_hour"])  # 5
    svc_end_h = int(temp["service_end_hour"])      # 22 -> service hours [5..21] = 05:00-22:00
    base_slot_min = int(temp["window_minutes"])    # 15
    min_dist_m = float(th["min_cell_slot_dist_m"]) # 150
    min_buses = int(th["confidence_medium_min_buses"])  # 2
    high_buses = int(th["confidence_high_min_buses"])   # 3

    boundary_dates: Set[str] = {cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]}
    outage_by_date = _load_outage_minute_ranges(outage_csv, base_slot_min)

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S3.3-Coverage")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    print("[S3.3] Loading moving non-outage segments and free-flow cell list...")
    ff_cells_df = spark.read.parquet(str(ff_dir)).filter(F.col("v_ff_kmh").isNotNull()).select("cell_id").distinct()
    n_vff_cells = int(ff_cells_df.count())

    seg_df = (
        spark.read.parquet(str(seg_dir))
        .filter((~F.col("is_dwell_seg")) & (~F.col("is_layover")) & (~F.col("is_outage_slot")))
        .withColumn("_ts_vn", F.from_utc_timestamp(F.to_timestamp(F.from_unixtime(F.col("start_ts"))), tz_name))
        .withColumn("start_min_of_day", F.hour(F.col("_ts_vn")) * F.lit(60) + F.minute(F.col("_ts_vn")))
        .select("cell_id", "date_vn", "vehicle", "dist_m", "dt_sec", "start_min_of_day")
        .cache()
    )
    rows_in = int(seg_df.count())
    all_dates = sorted(str(r["date_vn"]) for r in seg_df.select("date_vn").distinct().collect())
    full_dates = [d for d in all_dates if d not in boundary_dates]
    print(f"  moving non-outage segments={rows_in:,} | v_ff cells={n_vff_cells:,} | full_days={len(full_dates)}")

    window_sizes = [5, 15, 30]
    results_by_window: List[Dict[str, Any]] = []

    for w_min in window_sizes:
        ts_w = time.time()
        print(f"[S3.3] Evaluating window = {w_min} min...")

        # Compute exact non-outage service-hour (05:00-22:00) window count on the 51 full days
        svc_start_min = svc_start_h * 60
        svc_end_min = svc_end_h * 60
        svc_win_indices = list(range(svc_start_min // w_min, svc_end_min // w_min))
        non_outage_date_win_count = 0
        outage_dw_keys: List[str] = []
        for d in full_dates:
            out_starts = outage_by_date.get(d, set())
            for w_idx in svc_win_indices:
                if _window_overlaps_outage(w_idx * w_min, w_min, out_starts, base_slot_min):
                    outage_dw_keys.append(f"{d}|{w_idx}")
                else:
                    non_outage_date_win_count += 1
        denom_vff_service_grid = n_vff_cells * non_outage_date_win_count

        cw_df = (
            seg_df.withColumn("win_idx", F.floor(F.col("start_min_of_day") / F.lit(w_min)).cast("int"))
            .groupBy("cell_id", "date_vn", "win_idx")
            .agg(
                F.sum("dist_m").alias("total_dist_m"),
                F.sum("dt_sec").cast("long").alias("total_dt_sec"),
                F.countDistinct("vehicle").cast("int").alias("n_buses"),
                F.count("*").cast("int").alias("n_segments"),
            )
            .filter(F.col("total_dt_sec") > 0)
            .withColumn("v_sm_kmh", (F.col("total_dist_m") / F.col("total_dt_sec")) * F.lit(3.6))
            .withColumn("win_hour", F.floor((F.col("win_idx") * F.lit(w_min)) / F.lit(60)).cast("int"))
            .join(F.broadcast(ff_cells_df.withColumn("_has_vff", F.lit(True))), on="cell_id", how="left")
            .withColumn("has_vff", F.coalesce(F.col("_has_vff"), F.lit(False)))
            .drop("_has_vff")
            .cache()
        )

        # (a) Coverage under denominator (i) observed & (ii) v_ff service grid + (c) bus-km weighted
        not_outage_win = (
            ~F.concat_ws("|", F.col("date_vn"), F.col("win_idx")).isin(outage_dw_keys)
            if outage_dw_keys
            else F.lit(True)
        )
        in_svc_full = (
            F.col("has_vff")
            & F.col("win_hour").between(svc_start_h, svc_end_h - 1)
            & (~F.col("date_vn").isin(list(boundary_dates)))
            & not_outage_win
        )
        cov = (
            cw_df.agg(
                F.count("*").alias("obs_total"),
                F.sum(F.when(F.col("n_buses") >= F.lit(min_buses), 1).otherwise(0)).alias("obs_ge2"),
                F.sum(F.when(F.col("n_buses") >= F.lit(high_buses), 1).otherwise(0)).alias("obs_ge3"),
                F.sum(F.when(in_svc_full, 1).otherwise(0)).alias("grid_obs_ge1"),
                F.sum(F.when(in_svc_full & (F.col("n_buses") >= F.lit(min_buses)), 1).otherwise(0)).alias("grid_ge2"),
                F.sum(F.when(in_svc_full & (F.col("n_buses") >= F.lit(high_buses)), 1).otherwise(0)).alias("grid_ge3"),
                F.sum("total_dist_m").alias("tot_dist_m"),
                F.sum(F.when(F.col("n_buses") >= F.lit(min_buses), F.col("total_dist_m")).otherwise(0.0)).alias("dist_ge2"),
                F.sum(
                    F.when((F.col("n_buses") >= F.lit(min_buses)) & (F.col("total_dist_m") >= F.lit(min_dist_m)), F.col("total_dist_m")).otherwise(0.0)
                ).alias("dist_ge2_150m"),
            )
            .collect()[0]
        )

        obs_total = int(cov["obs_total"])
        obs_ge2 = int(cov["obs_ge2"])
        obs_ge3 = int(cov["obs_ge3"])
        grid_obs_ge1 = int(cov["grid_obs_ge1"])
        grid_ge2 = int(cov["grid_ge2"])
        grid_ge3 = int(cov["grid_ge3"])
        tot_dist_m = float(cov["tot_dist_m"])
        dist_ge2 = float(cov["dist_ge2"])
        dist_ge2_150m = float(cov["dist_ge2_150m"])

        # (b) Noise between adjacent windows (both total_dist_m >= min_cell_slot_dist_m)
        w_adj = Window.partitionBy("cell_id", "date_vn").orderBy("win_idx")
        adj_row = (
            cw_df.filter(F.col("total_dist_m") >= F.lit(min_dist_m))
            .withColumn("prev_win", F.lag("win_idx").over(w_adj))
            .withColumn("prev_v_sm", F.lag("v_sm_kmh").over(w_adj))
            .filter(F.col("win_idx") == (F.col("prev_win") + F.lit(1)))
            .withColumn("diff_v", F.col("v_sm_kmh") - F.col("prev_v_sm"))
            .withColumn("abs_diff_v", F.abs(F.col("diff_v")))
            .agg(
                F.count("*").alias("n_adj_pairs"),
                F.expr("percentile(abs_diff_v, array(0.25, 0.50, 0.75))").alias("abs_pcts"),
                F.avg("abs_diff_v").alias("mean_abs_diff"),
                F.stddev("diff_v").alias("std_diff"),
            )
            .collect()[0]
        )
        abs_pcts = [round(float(x), 4) for x in adj_row["abs_pcts"]]
        cw_df.unpersist()

        entry = {
            "window_minutes": w_min,
            "runtime_s": round(time.time() - ts_w, 2),
            "denom_i_observed_all_domain": {
                "domain": f"all cells, all hours (00:00-24:00), all {len(all_dates)} dates (incl. 2 boundary days), NOT outage; >= 1 moving segment",
                "total_observed_windows": obs_total,
                "windows_ge_2_buses": obs_ge2,
                "pct_ge_2_buses": round(100.0 * obs_ge2 / obs_total, 4),
                "windows_ge_3_buses": obs_ge3,
                "pct_ge_3_buses": round(100.0 * obs_ge3 / obs_total, 4),
            },
            "denom_i_prime_observed_vff_service_domain": {
                "domain": f"cells_with_v_ff ({n_vff_cells}), service hours ({svc_start_h:02d}:00-{svc_end_h:02d}:00), {len(full_dates)} full VN days, NOT outage; >= 1 moving segment (same domain as denom_ii)",
                "observed_ge_1_seg_windows": grid_obs_ge1,
                "windows_ge_2_buses": grid_ge2,
                "pct_ge_2_buses": round(100.0 * grid_ge2 / grid_obs_ge1, 4) if grid_obs_ge1 else None,
                "windows_ge_3_buses": grid_ge3,
                "pct_ge_3_buses": round(100.0 * grid_ge3 / grid_obs_ge1, 4) if grid_obs_ge1 else None,
            },
            "denom_ii_vff_service_grid": {
                "domain": f"cells_with_v_ff ({n_vff_cells}) x non-outage service windows ({svc_start_h:02d}:00-{svc_end_h:02d}:00) across {len(full_dates)} full VN days",
                "full_days_count": len(full_dates),
                "non_outage_service_date_windows": non_outage_date_win_count,
                "total_grid_cell_windows": denom_vff_service_grid,
                "observed_ge_1_seg_windows": grid_obs_ge1,
                "pct_ge_1_seg": round(100.0 * grid_obs_ge1 / denom_vff_service_grid, 4),
                "windows_ge_2_buses": grid_ge2,
                "pct_ge_2_buses": round(100.0 * grid_ge2 / denom_vff_service_grid, 4),
                "windows_ge_3_buses": grid_ge3,
                "pct_ge_3_buses": round(100.0 * grid_ge3 / denom_vff_service_grid, 4),
            },
            "noise_adjacent_windows": {
                "filter": f"both t and t+1 have total_dist_m >= {int(min_dist_m)}m, same cell & date_vn",
                "n_adjacent_pairs": int(adj_row["n_adj_pairs"]),
                "median_abs_diff_kmh": abs_pcts[1],
                "p25_abs_diff_kmh": abs_pcts[0],
                "p75_abs_diff_kmh": abs_pcts[2],
                "mean_abs_diff_kmh": round(float(adj_row["mean_abs_diff"]), 4),
                "std_diff_kmh": round(float(adj_row["std_diff"]), 4),
            },
            "weighted_coverage_bus_km": {
                "domain": f"all cells, all hours, all {len(all_dates)} dates, moving & NOT outage",
                "total_moving_non_outage_bus_km": round(tot_dist_m / 1000.0, 2),
                "bus_km_in_ge_2_buses": round(dist_ge2 / 1000.0, 2),
                "pct_bus_km_ge_2_buses": round(100.0 * dist_ge2 / tot_dist_m, 4),
                "bus_km_in_ge_2_buses_and_ge_150m": round(dist_ge2_150m / 1000.0, 2),
                "pct_bus_km_ge_2_buses_and_ge_150m": round(100.0 * dist_ge2_150m / tot_dist_m, 4),
            },
        }
        results_by_window.append(entry)
        print(
            f"  [W={w_min:2d}m] (i)obs_all>=2: {entry['denom_i_observed_all_domain']['pct_ge_2_buses']}% | "
            f"(i')obs_svc>=2: {entry['denom_i_prime_observed_vff_service_domain']['pct_ge_2_buses']}% | "
            f"(ii)grid>=2: {entry['denom_ii_vff_service_grid']['pct_ge_2_buses']}% | "
            f"bus_km>=2: {entry['weighted_coverage_bus_km']['pct_bus_km_ge_2_buses']}% | "
            f"median|dv|: {entry['noise_adjacent_windows']['median_abs_diff_kmh']} km/h [{entry['runtime_s']}s]"
        )

    seg_df.unpersist()
    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    result_data: Dict[str, Any] = {
        "parameters": {
            "window_sizes_min": window_sizes,
            "min_cell_slot_dist_m": int(min_dist_m),
            "service_hours_ict": [svc_start_h, svc_end_h],
            "cells_with_v_ff": n_vff_cells,
            "full_days_count": len(full_dates),
            "boundary_partial_days_excluded_from_grid": sorted(boundary_dates),
        },
        "by_window_size": results_by_window,
        "milestone_1_comparison": {
            "milestone_reported_5min_pct_ge_2_buses": 24.0,
            "milestone_reported_15min_pct_ge_2_buses": 64.0,
            "milestone_denominator_note": "mẫu số của Milestone: không rõ",
        },
        "total_runtime_s": total_runtime_s,
    }

    out_json = write_result(
        "03_coverage.json",
        result_data,
        script="pipelines/batch/03_coverage.py",
        input_ref=f"{cfg['paths']['lake_segments']} + {cfg['paths']['baselines_dir']}/free_flow + results/01_outage_slots.csv",
        date_range=[all_dates[0], all_dates[-1]],
        filters=f"moving segments (~dwell & ~layover & ~outage); noise requires both adjacent windows total_dist_m >= {int(min_dist_m)}m",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
    )
    print(f"[S3.3] DONE in {total_runtime_s}s! Wrote {out_json}")


if __name__ == "__main__":
    main()
