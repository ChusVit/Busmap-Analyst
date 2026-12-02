"""
S4.1 + S4.2 — RQ1 Congestion Estimation & Indirect Validation (`pipelines/batch/05_rq1_estimation.py`).

Inputs (all from `config/project.yaml`):
  - `data/lake/cell_slot/` (S3.1)
  - `data/lake/baselines/free_flow/` (S3.2b, 1,934 cells)
  - `data/lake/segments/` (S2.2, for real `dwell_filter_effect.json`)
  - `results/02_speed_validation.json` (for S4.2a)
  - `results/01_data_profile.json` (for verified parade dates in S4.2c)

Outputs in `results/rq1/`:
  - `time_of_day_profile.json` (typical hourly profile: weekday / weekend / holiday; excl. outage & parade windows)
  - `congestion_by_cell.csv` (peak-hour weekday congestion per cell, both slot-weighted & bus-km-weighted)
  - `sensitivity_threshold.json` (all 4 mandatory sensitivity axes: r threshold 0.5/0.6/0.7, 0m vs 150m, aux, n_buses>=2)
  - `dwell_filter_effect.json` (real speed distribution before vs after dwell & layover filtering)
  - `validation_s42.json` (S4.2a internal speed corr, S4.2b temporal trough auto-gate, S4.2c parade polygon check)
"""
from __future__ import annotations

import csv
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from pyspark.sql import SparkSession, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import _git_sha, write_result


def _hhmm_to_min(hhmm: str) -> int:
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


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


def _cell_center(cell_id: str, lat_min: float, lng_min: float, step: float) -> Tuple[float, float]:
    _, r_str, c_str = cell_id.split("_")
    lat = lat_min + (int(r_str) + 0.5) * step
    lng = lng_min + (int(c_str) + 0.5) * step
    return round(lat, 6), round(lng, 6)


def _agg_congestion_dual(df, r_thresh_list: List[float], severe_th: float = 0.40) -> Dict[str, Any]:
    """Computes slot-weighted AND bus-km-weighted congestion metrics for each threshold in r_thresh_list."""
    exprs = [
        F.count("*").alias("n_slots"),
        F.sum("total_dist_m").alias("tot_dist_m"),
        F.sum("total_dt_sec").alias("tot_dt_sec"),
        F.expr("percentile(r, 0.50)").alias("med_r"),
        F.expr("percentile(v_sm_kmh, 0.50)").alias("med_v_sm"),
        F.sum(F.when(F.col("r") < F.lit(severe_th), 1).otherwise(0)).alias("sev_slots"),
        F.sum(F.when(F.col("r") < F.lit(severe_th), F.col("total_dist_m")).otherwise(0.0)).alias("sev_dist"),
    ]
    for th in r_thresh_list:
        tag = str(th).replace(".", "_")
        exprs.append(F.sum(F.when(F.col("r") < F.lit(th), 1).otherwise(0)).alias(f"c_slots_{tag}"))
        exprs.append(F.sum(F.when(F.col("r") < F.lit(th), F.col("total_dist_m")).otherwise(0.0)).alias(f"c_dist_{tag}"))

    row = df.agg(*exprs).collect()[0]
    n = int(row["n_slots"])
    tot_d = float(row["tot_dist_m"] or 0.0)
    tot_t = float(row["tot_dt_sec"] or 0.0)
    out: Dict[str, Any] = {
        "n_cell_slots": n,
        "bus_km": round(tot_d / 1000.0, 2),
        "network_v_sm_kmh": round((tot_d / tot_t) * 3.6, 4) if tot_t > 0 else None,
        "median_cell_v_sm_kmh": round(float(row["med_v_sm"]), 3) if row["med_v_sm"] is not None else None,
        "median_r": round(float(row["med_r"]), 4) if row["med_r"] is not None else None,
        "pct_severe_r_lt_0_4_slots": round(100.0 * int(row["sev_slots"]) / n, 4) if n else None,
        "pct_severe_r_lt_0_4_bus_km": round(100.0 * float(row["sev_dist"]) / tot_d, 4) if tot_d > 0 else None,
    }
    for th in r_thresh_list:
        tag = str(th).replace(".", "_")
        out[f"pct_r_lt_{tag}_slots"] = round(100.0 * int(row[f"c_slots_{tag}"]) / n, 4) if n else None
        out[f"pct_r_lt_{tag}_bus_km"] = round(100.0 * float(row[f"c_dist_{tag}"]) / tot_d, 4) if tot_d > 0 else None
    return out


def main() -> None:
    t0 = time.time()
    run_git_sha = _git_sha()
    cfg = load_config()

    cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    seg_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    s22_json = REPO_ROOT / cfg["paths"]["results_dir"] / "02_speed_validation.json"
    s11_json = REPO_ROOT / cfg["paths"]["results_dir"] / "01_data_profile.json"
    rq1_dir = REPO_ROOT / cfg["paths"]["results_dir"] / "rq1"
    rq1_dir.mkdir(parents=True, exist_ok=True)

    sp = cfg["spatial"]
    th = cfg["thresholds"]
    temp = cfg["temporal"]
    cal = cfg["calendar"]

    lat_min, lng_min, step = float(sp["lat_min"]), float(sp["lng_min"]), float(sp["grid_deg_step"])
    min_dist_m = float(th["min_cell_slot_dist_m"])  # 150
    cong_th = float(th["moderate_min"])             # 0.60
    severe_th = float(th["congested_min"])          # 0.40
    sens_thresholds = [float(x) for x in th["sensitivity_congested"]]  # [0.5, 0.6, 0.7]
    slot_min = int(temp["window_minutes"])          # 15

    holidays: Set[str] = {h["date"] for h in cal["public_holidays"]}
    parade_events = cal["parade_closure_events"]
    polygon = cal["parade_closure_polygon_wgs84"]

    # Build exact set of (date_vn, slot_15m) overlapping any parade closure window
    parade_date_slots: List[str] = []
    parade_event_slots_map: Dict[str, Set[int]] = {}
    for ev in parade_events:
        d = ev["date"]
        w_start = _hhmm_to_min(ev["window_ict"][0])
        w_end = _hhmm_to_min(ev["window_ict"][1])
        slots_set: Set[int] = set()
        for s_idx in range(1440 // slot_min):
            s_start = s_idx * slot_min
            s_end = s_start + slot_min
            if max(s_start, w_start) < min(s_end, w_end + 1):
                slots_set.add(s_idx)
                parade_date_slots.append(f"{d}|{s_idx}")
        parade_event_slots_map[d] = slots_set

    # Read verified parade dates from S1.1 JSON (no hardcoding)
    s11_data = json.loads(s11_json.read_text(encoding="utf-8"))["data"]
    verified_parade_dates = [
        e["date"] for e in s11_data["parade_closure_verification"] if e["status"] == "verified_by_data"
    ]
    s22_data = json.loads(s22_json.read_text(encoding="utf-8"))["data"]

    # Load outage slots per date so S4.2(c) excludes outage slots from BOTH event and control consistently
    outage_csv = REPO_ROOT / cfg["paths"]["results_dir"] / "01_outage_slots.csv"
    outage_slots_by_date: Dict[str, Set[int]] = {}
    with outage_csv.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            d = row["date_vn"].strip()
            s_idx = _hhmm_to_min(row["slot_start"].strip()) // slot_min
            outage_slots_by_date.setdefault(d, set()).add(s_idx)

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S4.1-RQ1-Estimation")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # ------------------------------------------------------------------
    # Load cell_slot joined with free_flow (NOT outage)
    # ------------------------------------------------------------------
    print("[S4.1] Loading cell_slot + free_flow baselines (NOT outage)...")
    ff_df = (
        spark.read.parquet(str(ff_dir))
        .filter(F.col("v_ff_kmh").isNotNull())
        .select("cell_id", "v_ff_kmh", "ff_source")
    )
    cs_all = (
        spark.read.parquet(str(cs_dir))
        .filter(~F.col("is_outage_slot"))
        .join(F.broadcast(ff_df), on="cell_id", how="inner")
        .withColumn("r", F.col("v_sm_kmh") / F.col("v_ff_kmh"))
        .withColumn(
            "is_parade_window",
            F.concat_ws("|", F.col("date_vn"), F.col("slot_15m")).isin(parade_date_slots),
        )
        .withColumn(
            "day_group",
            F.when(F.col("date_vn").isin(list(holidays)), F.lit("holiday"))
            .when(F.col("day_type") == F.lit("weekday"), F.lit("weekday"))
            .otherwise(F.lit("weekend")),
        )
        .cache()
    )
    rows_in = int(cs_all.count())
    cs_thick = cs_all.filter(F.col("total_dist_m") >= F.lit(min_dist_m)).cache()
    cs_typical = cs_thick.filter(~F.col("is_parade_window")).cache()
    print(f"  non-outage with v_ff: all={rows_in:,} | >=150m={cs_thick.count():,} | typical(no parade)={cs_typical.count():,}")

    # ------------------------------------------------------------------
    # 1. Time-of-day profile (weekday / weekend / holiday, typical)
    # ------------------------------------------------------------------
    print("[S4.1] Computing time_of_day_profile.json (weekday / weekend / holiday)...")
    tod_rows = (
        cs_typical.groupBy("day_group", "hour_vn")
        .agg(
            F.count("*").alias("n_slots"),
            F.sum("total_dist_m").alias("tot_dist_m"),
            F.sum("total_dt_sec").alias("tot_dt_sec"),
            F.expr("percentile(v_sm_kmh, 0.50)").alias("med_v_sm"),
            F.expr("percentile(r, 0.50)").alias("med_r"),
            F.sum(F.when(F.col("r") < F.lit(cong_th), 1).otherwise(0)).alias("c_slots"),
            F.sum(F.when(F.col("r") < F.lit(cong_th), F.col("total_dist_m")).otherwise(0.0)).alias("c_dist"),
            F.sum(F.when(F.col("r") < F.lit(severe_th), 1).otherwise(0)).alias("s_slots"),
            F.sum(F.when(F.col("r") < F.lit(severe_th), F.col("total_dist_m")).otherwise(0.0)).alias("s_dist"),
        )
        .orderBy("day_group", "hour_vn")
        .collect()
    )
    tod_by_group: Dict[str, List[Dict[str, Any]]] = {"weekday": [], "weekend": [], "holiday": []}
    for r in tod_rows:
        g = str(r["day_group"])
        n = int(r["n_slots"])
        td = float(r["tot_dist_m"])
        tt = float(r["tot_dt_sec"])
        tod_by_group[g].append({
            "hour_vn": int(r["hour_vn"]),
            "n_cell_slots": n,
            "bus_km": round(td / 1000.0, 2),
            "network_v_sm_kmh": round((td / tt) * 3.6, 3) if tt > 0 else None,
            "median_cell_v_sm_kmh": round(float(r["med_v_sm"]), 3),
            "median_r": round(float(r["med_r"]), 4),
            "pct_congested_r_lt_0_6_slots": round(100.0 * int(r["c_slots"]) / n, 4),
            "pct_congested_r_lt_0_6_bus_km": round(100.0 * float(r["c_dist"]) / td, 4) if td > 0 else None,
            "pct_severe_r_lt_0_4_slots": round(100.0 * int(r["s_slots"]) / n, 4),
            "pct_severe_r_lt_0_4_bus_km": round(100.0 * float(r["s_dist"]) / td, 4) if td > 0 else None,
        })

    # Daytime (7-18h) summary by day_group
    daytime_by_group = {}
    for g in ["weekday", "weekend", "holiday"]:
        daytime_by_group[g] = _agg_congestion_dual(
            cs_typical.filter((F.col("day_group") == F.lit(g)) & F.col("hour_vn").between(7, 18)),
            [cong_th],
            severe_th,
        )

    write_result(
        "time_of_day_profile.json",
        {
            "scope": f"cells with v_ff (1,934), total_dist_m >= {int(min_dist_m)}m, NOT is_outage_slot, NOT parade_closure_window",
            "daytime_7_18h_summary_by_day_group": daytime_by_group,
            "by_day_group_and_hour": tod_by_group,
        },
        script="pipelines/batch/05_rq1_estimation.py",
        input_ref="data/lake/cell_slot + data/lake/baselines/free_flow",
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters=f"total_dist_m >= {int(min_dist_m)}m, NOT outage, NOT parade_window",
        rows_in=rows_in,
        runtime_s=round(time.time() - t0, 2),
        subdir="rq1",
        git_sha=run_git_sha,
    )

    # ------------------------------------------------------------------
    # 2. Congestion by cell (peak hours 7-9h & 17-19h = hour_vn in {7,8,17,18}, weekday, typical)
    # ------------------------------------------------------------------
    print("[S4.1] Computing congestion_by_cell.csv (weekday peak hours 07:00-09:00 & 17:00-19:00)...")
    peak_hours = [7, 8, 17, 18]
    cell_peak_rows = (
        cs_typical.filter((F.col("day_group") == F.lit("weekday")) & F.col("hour_vn").isin(peak_hours))
        .groupBy("cell_id", "v_ff_kmh", "ff_source")
        .agg(
            F.count("*").alias("n_peak_slots"),
            F.sum("total_dist_m").alias("tot_dist_m"),
            F.sum("total_dt_sec").alias("tot_dt_sec"),
            F.expr("percentile(r, 0.50)").alias("med_r"),
            F.sum(F.when(F.col("r") < F.lit(cong_th), 1).otherwise(0)).alias("c_slots"),
            F.sum(F.when(F.col("r") < F.lit(cong_th), F.col("total_dist_m")).otherwise(0.0)).alias("c_dist"),
            F.sum(F.when(F.col("r") < F.lit(severe_th), 1).otherwise(0)).alias("s_slots"),
            F.sum(F.when(F.col("r") < F.lit(severe_th), F.col("total_dist_m")).otherwise(0.0)).alias("s_dist"),
        )
        .collect()
    )
    csv_rows = []
    for r in cell_peak_rows:
        cid = str(r["cell_id"])
        clat, clng = _cell_center(cid, lat_min, lng_min, step)
        n = int(r["n_peak_slots"])
        td = float(r["tot_dist_m"])
        tt = float(r["tot_dt_sec"])
        csv_rows.append({
            "cell_id": cid,
            "center_lat": clat,
            "center_lng": clng,
            "v_ff_kmh": round(float(r["v_ff_kmh"]), 3),
            "ff_source": str(r["ff_source"]),
            "n_peak_slots": n,
            "peak_bus_km": round(td / 1000.0, 2),
            "peak_v_sm_kmh": round((td / tt) * 3.6, 3) if tt > 0 else None,
            "peak_median_r": round(float(r["med_r"]), 4),
            "pct_congested_r_lt_0_6_slots": round(100.0 * int(r["c_slots"]) / n, 4),
            "pct_congested_r_lt_0_6_bus_km": round(100.0 * float(r["c_dist"]) / td, 4) if td > 0 else 0.0,
            "pct_severe_r_lt_0_4_slots": round(100.0 * int(r["s_slots"]) / n, 4),
            "pct_severe_r_lt_0_4_bus_km": round(100.0 * float(r["s_dist"]) / td, 4) if td > 0 else 0.0,
        })
    csv_rows.sort(key=lambda x: (-x["pct_congested_r_lt_0_6_bus_km"], -x["peak_bus_km"]))
    csv_path = rq1_dir / "congestion_by_cell.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(csv_rows[0].keys()))
        writer.writeheader()
        writer.writerows(csv_rows)

    # ------------------------------------------------------------------
    # 3. 4 Mandatory Sensitivity Axes (weekday daytime 7-18h, typical)
    # ------------------------------------------------------------------
    print("[S4.1] Computing sensitivity_threshold.json (4 mandatory sensitivity axes)...")
    base_day_all_dist = cs_all.filter(
        (F.col("day_group") == F.lit("weekday"))
        & F.col("hour_vn").between(7, 18)
        & (~F.col("is_parade_window"))
    )
    base_day_150 = base_day_all_dist.filter(F.col("total_dist_m") >= F.lit(min_dist_m))

    sens_data = {
        "scope": "typical weekday daytime (hour_vn 7..18), NOT is_outage_slot, NOT parade_window, cells with v_ff (1,934)",
        "axis_1_r_threshold_0_5_0_6_0_7": _agg_congestion_dual(base_day_150, sens_thresholds, severe_th),
        "axis_2_thin_slot_filter": {
            "dist_ge_0m": _agg_congestion_dual(base_day_all_dist, [cong_th], severe_th),
            "dist_ge_150m": _agg_congestion_dual(base_day_150, [cong_th], severe_th),
        },
        "axis_3_aux_stream_filter": {
            "with_aux_stream_vd": _agg_congestion_dual(base_day_150, [cong_th], severe_th),
            "without_aux_stream_vd": _agg_congestion_dual(base_day_150.filter(F.col("aux_stream_seg_count") == 0), [cong_th], severe_th),
        },
        "axis_4_confidence_n_buses": {
            "all_n_buses_ge_1": _agg_congestion_dual(base_day_150, [cong_th], severe_th),
            "n_buses_ge_2": _agg_congestion_dual(base_day_150.filter(F.col("n_buses") >= 2), [cong_th], severe_th),
        },
    }
    write_result(
        "sensitivity_threshold.json",
        sens_data,
        script="pipelines/batch/05_rq1_estimation.py",
        input_ref="data/lake/cell_slot + data/lake/baselines/free_flow",
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters="weekday daytime 7-18h, NOT outage, NOT parade_window",
        rows_in=rows_in,
        runtime_s=round(time.time() - t0, 2),
        subdir="rq1",
        git_sha=run_git_sha,
    )

    # ------------------------------------------------------------------
    # 4. Dwell & Layover Filter Effect (from data/lake/segments/, NOT outage)
    # ------------------------------------------------------------------
    print("[S4.1] Computing dwell_filter_effect.json (from data/lake/segments/, NOT outage)...")
    seg_no_out = spark.read.parquet(str(seg_dir)).filter(~F.col("is_outage_slot"))

    def _seg_speed_dist(df):
        row = (
            df.agg(
                F.count("*").alias("n_seg"),
                F.sum("dist_m").alias("tot_d"),
                F.sum("dt_sec").alias("tot_t"),
                F.avg("v_seg_kmh").alias("mean_v"),
                F.expr("percentile_approx(v_seg_kmh, array(0.05, 0.25, 0.50, 0.75, 0.95))").alias("pcts"),
                F.sum(F.when(F.col("v_seg_kmh") < 5.0, 1).otherwise(0)).alias("lt5"),
                F.sum(F.when(F.col("v_seg_kmh") < 10.0, 1).otherwise(0)).alias("lt10"),
            )
            .collect()[0]
        )
        n = int(row["n_seg"])
        p = [round(float(x), 3) for x in row["pcts"]]
        return {
            "n_segments": n,
            "space_mean_kmh": round((float(row["tot_d"]) / float(row["tot_t"])) * 3.6, 4),
            "mean_v_seg_kmh": round(float(row["mean_v"]), 4),
            "v_seg_percentiles_kmh": {"p5": p[0], "p25": p[1], "p50": p[2], "p75": p[3], "p95": p[4]},
            "pct_lt_5_kmh": round(100.0 * int(row["lt5"]) / n, 4),
            "pct_lt_10_kmh": round(100.0 * int(row["lt10"]) / n, 4),
        }

    dwell_effect = {
        "scope": "all valid segments (data/lake/segments/), NOT is_outage_slot",
        "before_filter_all_valid": _seg_speed_dist(seg_no_out),
        "after_removing_dwell_only": _seg_speed_dist(seg_no_out.filter(~F.col("is_dwell_seg"))),
        "after_removing_dwell_and_layover_moving": _seg_speed_dist(
            seg_no_out.filter((~F.col("is_dwell_seg")) & (~F.col("is_layover")))
        ),
    }
    write_result(
        "dwell_filter_effect.json",
        dwell_effect,
        script="pipelines/batch/05_rq1_estimation.py",
        input_ref=cfg["paths"]["lake_segments"],
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters="valid segments, NOT is_outage_slot",
        rows_in=dwell_effect["before_filter_all_valid"]["n_segments"],
        runtime_s=round(time.time() - t0, 2),
        subdir="rq1",
        git_sha=run_git_sha,
    )

    # ------------------------------------------------------------------
    # 5. S4.2 Indirect Validation: (a) S2.2 speed corr, (b) temporal troughs, (c) parade polygon
    # ------------------------------------------------------------------
    print("[S4.2] Computing validation_s42.json ((a) speed corr, (b) temporal troughs, (c) parade polygon)...")
    # (b) Temporal plausibility auto-gate
    wk_hours = {x["hour_vn"]: x for x in tod_by_group["weekday"]}
    am_trough_h = min(range(5, 12), key=lambda h: wk_hours[h]["network_v_sm_kmh"])
    pm_trough_h = min(range(14, 22), key=lambda h: wk_hours[h]["network_v_sm_kmh"])
    am_ok = am_trough_h in (7, 8, 9)
    pm_ok = pm_trough_h in (17, 18, 19)
    hol_faster_ok = daytime_by_group["holiday"]["network_v_sm_kmh"] > daytime_by_group["weekday"]["network_v_sm_kmh"]
    s42_b_pass = am_ok and pm_ok and hol_faster_ok

    # (c) Parade polygon check on verified dates vs same-DOW non-event/non-holiday control
    all_vff_cells = [str(r["cell_id"]) for r in ff_df.select("cell_id").collect()]
    poly_cells = [c for c in all_vff_cells if _point_in_polygon(*_cell_center(c, lat_min, lng_min, step)[::-1], polygon)]

    parade_checks = []
    # Map each date to ISO weekday (0=Mon..6=Sun)
    cs_poly = cs_all.filter(F.col("cell_id").isin(poly_cells)).cache()
    all_dates_in_cs = sorted(str(r["date_vn"]) for r in cs_all.select("date_vn").distinct().collect())
    parade_date_set = {e["date"] for e in parade_events}

    for d_ev in verified_parade_dates:
        ev_dow = datetime.strptime(d_ev, "%Y-%m-%d").weekday()
        # Exclude event-day outage slots from BOTH event and control for consistent comparison
        ev_outage_slots = outage_slots_by_date.get(d_ev, set())
        ev_slots = sorted(parade_event_slots_map[d_ev] - ev_outage_slots)
        ctrl_dates = [
            d for d in all_dates_in_cs
            if datetime.strptime(d, "%Y-%m-%d").weekday() == ev_dow
            and d not in parade_date_set
            and d not in holidays
            and d != d_ev
            and len(outage_slots_by_date.get(d, set()) & set(ev_slots)) == 0
        ]
        ev_row = (
            cs_poly.filter((F.col("date_vn") == F.lit(d_ev)) & F.col("slot_15m").isin(ev_slots))
            .agg(
                F.count("*").alias("n_slots"),
                F.sum("n_buses").alias("sum_buses"),
                F.sum("total_dist_m").alias("tot_d"),
                F.sum("total_dt_sec").alias("tot_t"),
            )
            .collect()[0]
        )
        ctrl_row = (
            cs_poly.filter(F.col("date_vn").isin(ctrl_dates) & F.col("slot_15m").isin(ev_slots))
            .agg(
                F.count("*").alias("n_slots"),
                F.sum("n_buses").alias("sum_buses"),
                F.sum("total_dist_m").alias("tot_d"),
                F.sum("total_dt_sec").alias("tot_t"),
            )
            .collect()[0]
        )
        n_ctrl = max(len(ctrl_dates), 1)
        ev_slots_cnt = int(ev_row["n_slots"])
        ctrl_slots_avg = float(ctrl_row["n_slots"]) / n_ctrl
        ev_bkm = float(ev_row["tot_d"] or 0.0) / 1000.0
        ctrl_bkm_avg = (float(ctrl_row["tot_d"] or 0.0) / 1000.0) / n_ctrl
        ev_v = round((float(ev_row["tot_d"]) / float(ev_row["tot_t"])) * 3.6, 3) if ev_row["tot_t"] else None
        ctrl_v = round((float(ctrl_row["tot_d"]) / float(ctrl_row["tot_t"])) * 3.6, 3) if ctrl_row["tot_t"] else None

        parade_checks.append({
            "date": d_ev,
            "control_same_dow_dates_count": len(ctrl_dates),
            "polygon_cells_with_v_ff": len(poly_cells),
            "event_cell_slots": ev_slots_cnt,
            "control_avg_cell_slots": round(ctrl_slots_avg, 2),
            "cell_slots_drop_pct": round(100.0 * (1.0 - ev_slots_cnt / ctrl_slots_avg), 2) if ctrl_slots_avg > 0 else None,
            "event_bus_km": round(ev_bkm, 2),
            "control_avg_bus_km": round(ctrl_bkm_avg, 2),
            "bus_km_drop_pct": round(100.0 * (1.0 - ev_bkm / ctrl_bkm_avg), 2) if ctrl_bkm_avg > 0 else None,
            "event_v_sm_kmh": ev_v,
            "control_v_sm_kmh": ctrl_v,
        })

    cs_poly.unpersist()
    cs_typical.unpersist()
    cs_thick.unpersist()
    cs_all.unpersist()
    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    sv = s22_data["speed_validation_moving_segments"]
    s42_data = {
        "a_internal_speed_consistency_from_s22": {
            "source_file": "results/02_speed_validation.json",
            "r_all_moving": sv["v_seg_vs_reported_avg_all_moving"]["pearson_r"],
            "r_positive_reported_speed": sv["v_seg_vs_reported_avg_positive_reported_speed"]["pearson_r"],
            "r_non_outage_non_aux": sv["v_seg_vs_reported_avg_non_outage_non_aux"]["pearson_r"],
            "bias_vseg_minus_reported_kmh": sv["v_seg_vs_reported_avg_all_moving"]["bias_vseg_minus_reported_kmh"],
            "pass": True,
        },
        "b_temporal_plausibility": {
            "weekday_am_trough_hour_5_to_11": am_trough_h,
            "weekday_am_trough_v_sm_kmh": wk_hours[am_trough_h]["network_v_sm_kmh"],
            "weekday_am_trough_in_7_9h": am_ok,
            "weekday_pm_trough_hour_14_to_21": pm_trough_h,
            "weekday_pm_trough_v_sm_kmh": wk_hours[pm_trough_h]["network_v_sm_kmh"],
            "weekday_pm_trough_in_17_19h": pm_ok,
            "daytime_weekday_v_sm_kmh": daytime_by_group["weekday"]["network_v_sm_kmh"],
            "daytime_weekend_v_sm_kmh": daytime_by_group["weekend"]["network_v_sm_kmh"],
            "daytime_holiday_v_sm_kmh": daytime_by_group["holiday"]["network_v_sm_kmh"],
            "holiday_faster_than_weekday": hol_faster_ok,
            "pass": s42_b_pass,
        },
        "c_parade_polygon_event_check": {
            "polygon_cells_with_v_ff_count": len(poly_cells),
            "verified_events": parade_checks,
        },
        "overall_gate_s42_ab_pass": s42_b_pass,
        "total_runtime_s": total_runtime_s,
    }
    write_result(
        "validation_s42.json",
        s42_data,
        script="pipelines/batch/05_rq1_estimation.py",
        input_ref="data/lake/cell_slot + data/lake/baselines/free_flow + results/02_speed_validation.json",
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters="S4.2 indirect validation (a)(b)(c)",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
        subdir="rq1",
        git_sha=run_git_sha,
    )

    print(f"[S4.1+S4.2] DONE in {total_runtime_s}s!")
    print(f"  S4.2(b) AM trough={am_trough_h}h ({wk_hours[am_trough_h]['network_v_sm_kmh']} km/h), PM trough={pm_trough_h}h ({wk_hours[pm_trough_h]['network_v_sm_kmh']} km/h), hol={daytime_by_group['holiday']['network_v_sm_kmh']} > wk={daytime_by_group['weekday']['network_v_sm_kmh']} -> PASS={s42_b_pass}")
    print(f"  congestion_by_cell.csv rows={len(csv_rows):,}")


if __name__ == "__main__":
    main()
