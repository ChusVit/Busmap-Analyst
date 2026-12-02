"""
S5.2b — RQ4 Parade Closure, Polygon Diversion Regime, Placebo & Holiday Impact (`pipelines/batch/07_rq4_events.py`).

Implements all REVIEW #4 requirements:
  1. Daily polygon bus-km share detection (`results/rq4/polygon_diversion_regime.csv`, 05-20h, NOT outage)
     verifying `calendar.polygon_diversion_regime` (2025-04-18..2025-04-30).
  2. Clean pre-event same-DOW controls strictly OUTSIDE `polygon_diversion_regime`
     (removing contaminated 2025-04-20 and 2025-04-23).
  3. Decomposition into TWO effects for both DiD and `n_passes`/detour cells:
       (a) regime effect: non-parade regime days vs pre-regime clean days (05-20h)
       (b) incremental closure-window effect: event day vs non-parade regime days in the same window
       (plus total event vs pre-regime clean same-DOW for reference).
  4. Placebo test over all clean same-DOW days (both pre- and post-event, excluding truncated 2025-05-11,
     regime, holiday, and outage days): full placebo distribution & exact rank of real event day.
     Bootstrap CI retained with explicit caveat that it measures control-mean sampling error only.
  5. Holiday comparison with per-day cell-slot counts, accurate labels (highlighting 30/04 small share),
     and all 3 metrics: km/h, % gain, and pace (min/km) for network + RQ3 top-50/top-20 hotspots.
  6. Explicit documentation of inclusive end-slot window convention (`2025-04-27` -> `03:00-13:14`).
  7. RQ1 diversion-regime sensitivity (headline & top-20 when excluding 18-30/04 from polygon & ring_1km),
     with all `delta_*` in JSON.
"""
from __future__ import annotations

import csv
import json
import math
import os
import random
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from pyspark.sql import SparkSession, Window, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import _git_sha, write_result


def _hhmm_to_min(hhmm: str) -> int:
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


def _min_to_hhmm(total_min: int) -> str:
    return f"{total_min // 60:02d}:{total_min % 60:02d}"


def _cell_center(cell_id: str, lat_min: float, lng_min: float, step: float) -> Tuple[float, float]:
    _, r_str, c_str = cell_id.split("_")
    lat = lat_min + (int(r_str) + 0.5) * step
    lng = lng_min + (int(c_str) + 0.5) * step
    return round(lat, 6), round(lng, 6)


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
            cx, cy = ax + t * abx, ay + t * aby
            d = math.hypot(px - cx, py - cy)
        if d < min_d:
            min_d = d
    return round(min_d, 4)


def _jaccard(a: Set[str], b: Set[str]) -> float:
    u = len(a | b)
    return round(len(a & b) / u, 4) if u > 0 else 0.0


def _bootstrap_ci(
    ev_val: float,
    ctrl_vals: List[float],
    ev_ref: float | None,
    ctrl_refs: List[float] | None,
    n_iters: int,
    rng: random.Random,
) -> Dict[str, Any]:
    """Bootstrap 95% CI by resampling control days with replacement (control-mean sampling error only)."""
    k = len(ctrl_vals)
    if k == 0:
        return {"point": None, "ci95_low": None, "ci95_high": None}
    ctrl_mean = sum(ctrl_vals) / k
    if ev_ref is None or ctrl_refs is None:
        point = ev_val - ctrl_mean
        samples = []
        for _ in range(n_iters):
            idxs = [rng.randrange(k) for _ in range(k)]
            m = sum(ctrl_vals[i] for i in idxs) / k
            samples.append(ev_val - m)
    else:
        ref_mean = sum(ctrl_refs) / k
        point = (ev_val - ctrl_mean) - (ev_ref - ref_mean)
        samples = []
        for _ in range(n_iters):
            idxs = [rng.randrange(k) for _ in range(k)]
            m_z = sum(ctrl_vals[i] for i in idxs) / k
            m_r = sum(ctrl_refs[i] for i in idxs) / k
            samples.append((ev_val - m_z) - (ev_ref - m_r))
    samples.sort()
    return {
        "point": round(point, 4),
        "ci95_low": round(samples[int(0.025 * n_iters)], 4),
        "ci95_high": round(samples[min(n_iters - 1, int(0.975 * n_iters))], 4),
    }


def _median(vals: List[float]) -> float:
    s = sorted(vals)
    n = len(s)
    if n == 0:
        return 0.0
    mid = n // 2
    return s[mid] if n % 2 == 1 else 0.5 * (s[mid - 1] + s[mid])


def main() -> None:
    t0 = time.time()
    run_git_sha = _git_sha()
    cfg = load_config()

    cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    seg_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    results_dir = REPO_ROOT / cfg["paths"]["results_dir"]
    rq4_dir = results_dir / "rq4"
    rq4_dir.mkdir(parents=True, exist_ok=True)

    s11_json = results_dir / "01_data_profile.json"
    outage_csv = results_dir / "01_outage_slots.csv"
    rq3_top50_csv = results_dir / "rq3" / "top50_by_total_delay.csv"
    cell_names_csv = results_dir / "cell_names.csv"

    sp = cfg["spatial"]
    th = cfg["thresholds"]
    temp = cfg["temporal"]
    cal = cfg["calendar"]

    lat_min, lng_min, step = float(sp["lat_min"]), float(sp["lng_min"]), float(sp["grid_deg_step"])
    min_dist_m = float(th["min_cell_slot_dist_m"])
    cong_th = float(th["moderate_min"])
    severe_th = float(th["congested_min"])
    terminal_dwell_share_th = float(th["terminal_cell_dwell_share"])
    min_rank_peak_slots = int(th["min_rank_peak_slots"])
    min_rank_peak_bus_km = float(th["min_rank_peak_bus_km"])
    ring_km = float(th["rq4_ring_km"])
    detour_drop_pct = float(th["rq4_detour_drop_pct"])
    detour_surge_pct = float(th["rq4_detour_surge_pct"])
    detour_min_ctrl = int(th["rq4_detour_min_ctrl_passes"])
    boot_iters = int(th["rq4_bootstrap_iters"])
    boot_seed = int(th["rq4_bootstrap_seed"])
    slot_min = int(temp["window_minutes"])

    holidays: Set[str] = {h["date"] for h in cal["public_holidays"]}
    parade_events = cal["parade_closure_events"]
    parade_date_set = {e["date"] for e in parade_events}
    polygon = cal["parade_closure_polygon_wgs84"]
    reg_cfg = cal["polygon_diversion_regime"]
    reg_start, reg_end = str(reg_cfg["start"]), str(reg_cfg["end"])
    end_date_truncated = cal["dataset_end_ict"][:10]  # 2025-05-11 (ends 06:59 ICT)
    start_date_truncated = cal["dataset_start_ict"][:10]  # 2025-03-20 (starts 07:00 ICT)

    s11_data = json.loads(s11_json.read_text(encoding="utf-8"))["data"]
    verified_parade_dates = [
        e["date"] for e in s11_data["parade_closure_verification"] if e["status"] == "verified_by_data"
    ]
    unverified_parade_dates = [
        e["date"] for e in s11_data["parade_closure_verification"] if e["status"] != "verified_by_data"
    ]

    outage_slots_by_date: Dict[str, Set[int]] = {}
    with outage_csv.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            d = row["date_vn"].strip()
            s_idx = _hhmm_to_min(row["slot_start"].strip()) // slot_min
            outage_slots_by_date.setdefault(d, set()).add(s_idx)

    # Event effective slots (inclusive end-time convention: any slot overlapping [start, end] inclusive)
    parade_slots_map: Dict[str, List[int]] = {}
    parade_all_date_slots: List[str] = []
    event_meta_map: Dict[str, Dict[str, Any]] = {}
    for ev in parade_events:
        d = ev["date"]
        w_start = _hhmm_to_min(ev["window_ict"][0])
        w_end = _hhmm_to_min(ev["window_ict"][1])
        declared = []
        for s_idx in range(1440 // slot_min):
            s_start = s_idx * slot_min
            s_end = s_start + slot_min
            if max(s_start, w_start) < min(s_end, w_end + 1):
                declared.append(s_idx)
                parade_all_date_slots.append(f"{d}|{s_idx}")
        eff = sorted(set(declared) - outage_slots_by_date.get(d, set()))
        parade_slots_map[d] = eff
        eff_start = _min_to_hhmm(eff[0] * slot_min) if eff else None
        eff_end = _min_to_hhmm(eff[-1] * slot_min + slot_min - 1) if eff else None
        event_meta_map[d] = {
            "stage": ev["stage"],
            "declared_window_ict": ev["window_ict"],
            "effective_window_ict": [eff_start, eff_end],
            "n_declared_slots": len(declared),
            "n_effective_slots": len(eff),
        }

    cell_name_map: Dict[str, Tuple[str, str]] = {}
    if cell_names_csv.exists():
        with cell_names_csv.open("r", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                cell_name_map[row["cell_id"]] = (row.get("road", ""), row.get("suburb", ""))

    rq3_top50_ids: List[str] = []
    if rq3_top50_csv.exists():
        with rq3_top50_csv.open("r", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                rq3_top50_ids.append(row["cell_id"])
    rq3_top20_ids = rq3_top50_ids[:20]

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S5.2b-RQ4-Events")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # ------------------------------------------------------------------
    # 1. Non-terminal v_ff cells + 3 spatial zones (polygon / ring_1km / rest)
    # ------------------------------------------------------------------
    print("[S5.2b] Assigning 3 spatial zones (polygon / ring_1km / rest)...")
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
    nt_cells = [str(r["cell_id"]) for r in ff_nt.select("cell_id").collect()]
    cell_zone_map: Dict[str, str] = {}
    cell_dist_map: Dict[str, float] = {}
    zone_counts = {"polygon": 0, "ring_1km": 0, "rest": 0}
    for cid in nt_cells:
        clat, clng = _cell_center(cid, lat_min, lng_min, step)
        d_km = _dist_point_to_polygon_km(clng, clat, polygon)
        cell_dist_map[cid] = d_km
        z = "polygon" if d_km == 0.0 else ("ring_1km" if d_km <= ring_km else "rest")
        cell_zone_map[cid] = z
        zone_counts[z] += 1

    zone_df = spark.createDataFrame([(cid, cell_zone_map[cid]) for cid in nt_cells], ["cell_id", "zone"])
    cs_nt = (
        spark.read.parquet(str(cs_dir))
        .filter((~F.col("is_outage_slot")) & (F.col("total_dist_m") >= F.lit(min_dist_m)))
        .join(F.broadcast(ff_nt), on="cell_id", how="inner")
        .join(F.broadcast(zone_df), on="cell_id", how="inner")
        .withColumn("r", F.col("v_sm_kmh") / F.col("v_ff_kmh"))
        .cache()
    )
    rows_in = int(cs_nt.count())
    all_dates = sorted(str(r["date_vn"]) for r in cs_nt.select("date_vn").distinct().collect())

    # ------------------------------------------------------------------
    # 2. Requirement 1: Daily Polygon Diversion Regime Detection (05-20h, NOT outage)
    # ------------------------------------------------------------------
    print("[S5.2b] Detecting polygon diversion regime (daily 05-20h bus-km share)...")
    daily_zone_rows = (
        cs_nt.filter(F.col("hour_vn").between(5, 20))
        .groupBy("date_vn", "zone")
        .agg(F.sum("total_dist_m").alias("tot_d"))
        .collect()
    )
    dz_map: Dict[str, Dict[str, float]] = {}
    for r in daily_zone_rows:
        dz_map.setdefault(str(r["date_vn"]), {})[str(r["zone"])] = float(r["tot_d"] or 0.0) / 1000.0

    # Non-circular baseline: median polygon share across ALL full days (excl. truncated first & last days only)
    all_full_shares = []
    for d in all_dates:
        if start_date_truncated < d < end_date_truncated:
            zm = dz_map.get(d, {})
            tot = sum(zm.values())
            if tot > 0:
                all_full_shares.append(100.0 * zm.get("polygon", 0.0) / tot)
    all_full_med_share = _median(all_full_shares)
    detect_thresh_pct = 0.5 * all_full_med_share

    pre_shares = [
        100.0 * dz_map[d].get("polygon", 0.0) / sum(dz_map[d].values())
        for d in all_dates
        if start_date_truncated < d < reg_start and d in dz_map and sum(dz_map[d].values()) > 0
    ]
    pre_med_share = _median(pre_shares)

    regime_series: List[Dict[str, Any]] = []
    detected_dates: List[str] = []
    for d in all_dates:
        zm = dz_map.get(d, {})
        pb = zm.get("polygon", 0.0)
        rb = zm.get("ring_1km", 0.0)
        ob = zm.get("rest", 0.0)
        tot = pb + rb + ob
        ps = round(100.0 * pb / tot, 4) if tot > 0 else 0.0
        rs = round(100.0 * rb / tot, 4) if tot > 0 else 0.0
        os_ = round(100.0 * ob / tot, 4) if tot > 0 else 0.0
        in_det = (d != end_date_truncated) and (ps < detect_thresh_pct)
        if in_det:
            detected_dates.append(d)
        regime_series.append({
            "date_vn": d,
            "polygon_bus_km": round(pb, 2),
            "ring_1km_bus_km": round(rb, 2),
            "rest_bus_km": round(ob, 2),
            "total_bus_km": round(tot, 2),
            "polygon_share_pct": ps,
            "ring_share_pct": rs,
            "rest_share_pct": os_,
            "in_detected_regime": str(in_det).lower(),
            "in_config_regime": str(reg_start <= d <= reg_end).lower(),
        })

    with (rq4_dir / "polygon_diversion_regime.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(regime_series[0].keys()))
        w.writeheader()
        w.writerows(regime_series)

    det_start, det_end = (detected_dates[0], detected_dates[-1]) if detected_dates else (None, None)
    reg_shares = [r["polygon_share_pct"] for r in regime_series if reg_start <= r["date_vn"] <= reg_end]
    post_shares = [r["polygon_share_pct"] for r in regime_series if reg_end < r["date_vn"] < end_date_truncated]
    print(
        f"  Regime detected={det_start}..{det_end} (n={len(detected_dates)}, thresh<{detect_thresh_pct:.2f}%): "
        f"pre_med={pre_med_share:.2f}%, in_regime=[{min(reg_shares):.2f}%, {max(reg_shares):.2f}%], post_med={_median(post_shares):.2f}%"
    )

    # ------------------------------------------------------------------
    # 3. Build passes on ALL dates needed (all dates except truncated 2025-05-11)
    # ------------------------------------------------------------------
    print("[S5.2b] Computing moving passes per (date, cell, slot_15m) across dataset for DiD/detour/placebo...")
    seg_mov = (
        seg_no_out.filter((~F.col("is_dwell_seg")) & (~F.col("is_layover")) & (F.col("date_vn") != F.lit(end_date_truncated)))
        .join(F.broadcast(ff_nt.select("cell_id")), on="cell_id", how="inner")
        .join(F.broadcast(zone_df), on="cell_id", how="inner")
    )
    w = Window.partitionBy("vehicle", "date_vn").orderBy("start_ts", "end_ts")
    is_new_pass = F.when(
        F.lag("cell_id").over(w).isNull()
        | (F.col("cell_id") != F.lag("cell_id").over(w))
        | (F.col("start_ts") != F.lag("end_ts").over(w)),
        F.lit(1),
    ).otherwise(F.lit(0))
    # Aggregate immediately to (date_vn, cell_id, zone, slot_15m) -> n_passes (compact!)
    pass_cell_slot = (
        seg_mov.withColumn("is_new_pass", is_new_pass)
        .withColumn("pass_id", F.sum("is_new_pass").over(w))
        .groupBy("vehicle", "date_vn", "pass_id", "cell_id", "zone")
        .agg(F.min("slot_15m").alias("slot_15m"))
        .groupBy("date_vn", "cell_id", "zone", "slot_15m")
        .agg(F.count("*").alias("n_passes"))
        .cache()
    )
    _ = pass_cell_slot.count()

    # Helper to compute zone-day v_sm, median_r, n_passes, and cell-level detour counts for a set of dates & slots
    def _eval_comparison(
        treat_dates: List[str],
        ctrl_dates: List[str],
        slots: List[int],
        rng_obj: random.Random,
        compute_bootstrap: bool = True,
    ) -> Dict[str, Any]:
        rel = sorted(set(treat_dates) | set(ctrl_dates))
        zd_rows = (
            cs_nt.filter(F.col("date_vn").isin(rel) & F.col("slot_15m").isin(slots))
            .groupBy("date_vn", "zone")
            .agg(
                F.sum("total_dist_m").alias("tot_d"),
                F.sum("total_dt_sec").alias("tot_t"),
                F.expr("percentile(r, 0.50)").alias("med_r"),
            )
            .collect()
        )
        zd: Dict[Tuple[str, str], Dict[str, float]] = {}
        for r in zd_rows:
            tt = float(r["tot_t"] or 0.0)
            td = float(r["tot_d"] or 0.0)
            if tt > 0:
                zd[(str(r["date_vn"]), str(r["zone"]))] = {
                    "v_sm": (td / tt) * 3.6,
                    "med_r": float(r["med_r"]),
                }

        zp_rows = (
            pass_cell_slot.filter(F.col("date_vn").isin(rel) & F.col("slot_15m").isin(slots))
            .groupBy("date_vn", "zone")
            .agg(F.sum("n_passes").alias("np"))
            .collect()
        )
        zp = {(str(r["date_vn"]), str(r["zone"])): int(r["np"]) for r in zp_rows}

        zones_out: Dict[str, Any] = {}
        for z in ["polygon", "ring_1km", "rest"]:
            tv = [zd[(d, z)]["v_sm"] for d in treat_dates if (d, z) in zd]
            cv = [zd[(d, z)]["v_sm"] for d in ctrl_dates if (d, z) in zd]
            tr = [zd[(d, z)]["med_r"] for d in treat_dates if (d, z) in zd]
            cr = [zd[(d, z)]["med_r"] for d in ctrl_dates if (d, z) in zd]
            tp = [zp.get((d, z), 0) for d in treat_dates]
            cp = [zp.get((d, z), 0) for d in ctrl_dates]
            tm_v = sum(tv) / len(tv) if tv else None
            cm_v = sum(cv) / len(cv) if cv else None
            tm_r = sum(tr) / len(tr) if tr else None
            cm_r = sum(cr) / len(cr) if cr else None
            tm_p = sum(tp) / len(tp) if tp else 0.0
            cm_p = sum(cp) / len(cp) if cp else 0.0
            zones_out[z] = {
                "treat_mean_v_sm_kmh": round(tm_v, 4) if tm_v is not None else None,
                "ctrl_mean_v_sm_kmh": round(cm_v, 4) if cm_v is not None else None,
                "delta_v_sm_kmh": round(tm_v - cm_v, 4) if (tm_v is not None and cm_v is not None) else None,
                "treat_mean_median_r": round(tm_r, 4) if tm_r is not None else None,
                "ctrl_mean_median_r": round(cm_r, 4) if cm_r is not None else None,
                "delta_median_r": round(tm_r - cm_r, 4) if (tm_r is not None and cm_r is not None) else None,
                "treat_avg_n_passes": round(tm_p, 2),
                "ctrl_avg_n_passes": round(cm_p, 2),
                "delta_n_passes_pct": round(100.0 * (tm_p - cm_p) / cm_p, 2) if cm_p > 0 else None,
            }

        # Ratio-of-ratios relative to rest for n_passes (Lesson 34)
        rest_chg = zones_out["rest"]["delta_n_passes_pct"]
        for z in ["polygon", "ring_1km", "rest"]:
            z_chg = zones_out[z]["delta_n_passes_pct"]
            if z_chg is not None and rest_chg is not None and (100.0 + rest_chg) > 0:
                zones_out[z]["delta_n_passes_rel_to_rest_pct"] = round(
                    100.0 * (((100.0 + z_chg) / (100.0 + rest_chg)) - 1.0), 2
                )
            else:
                zones_out[z]["delta_n_passes_rel_to_rest_pct"] = None

        # DiD ring_1km vs rest (skip bootstrap CI when n_controls < 4 per Lesson 36)
        valid_c = [d for d in ctrl_dates if (d, "ring_1km") in zd and (d, "rest") in zd]
        valid_t = [d for d in treat_dates if (d, "ring_1km") in zd and (d, "rest") in zd]
        if valid_t and valid_c:
            t_ring_v = sum(zd[(d, "ring_1km")]["v_sm"] for d in valid_t) / len(valid_t)
            t_rest_v = sum(zd[(d, "rest")]["v_sm"] for d in valid_t) / len(valid_t)
            t_ring_r = sum(zd[(d, "ring_1km")]["med_r"] for d in valid_t) / len(valid_t)
            t_rest_r = sum(zd[(d, "rest")]["med_r"] for d in valid_t) / len(valid_t)
            if compute_bootstrap and len(valid_t) == 1 and len(valid_c) >= 4:
                did_v = _bootstrap_ci(
                    t_ring_v,
                    [zd[(d, "ring_1km")]["v_sm"] for d in valid_c],
                    t_rest_v,
                    [zd[(d, "rest")]["v_sm"] for d in valid_c],
                    boot_iters,
                    rng_obj,
                )
                did_r = _bootstrap_ci(
                    t_ring_r,
                    [zd[(d, "ring_1km")]["med_r"] for d in valid_c],
                    t_rest_r,
                    [zd[(d, "rest")]["med_r"] for d in valid_c],
                    boot_iters,
                    rng_obj,
                )
            else:
                c_ring_v = sum(zd[(d, "ring_1km")]["v_sm"] for d in valid_c) / len(valid_c)
                c_rest_v = sum(zd[(d, "rest")]["v_sm"] for d in valid_c) / len(valid_c)
                c_ring_r = sum(zd[(d, "ring_1km")]["med_r"] for d in valid_c) / len(valid_c)
                c_rest_r = sum(zd[(d, "rest")]["med_r"] for d in valid_c) / len(valid_c)
                skip_note = f"omitted_n_controls_lt_4 (n={len(valid_c)})" if (compute_bootstrap and len(valid_c) < 4) else None
                did_v = {"point": round((t_ring_v - c_ring_v) - (t_rest_v - c_rest_v), 4)}
                did_r = {"point": round((t_ring_r - c_ring_r) - (t_rest_r - c_rest_r), 4)}
                if skip_note:
                    did_v["bootstrap_ci_note"] = skip_note
                    did_r["bootstrap_ci_note"] = skip_note
        else:
            did_v, did_r = {"point": None}, {"point": None}

        # Cell-level detour counts (drop > 50%, surge > 30%, ctrl_avg >= 20)
        cp_rows = (
            pass_cell_slot.filter(F.col("date_vn").isin(rel) & F.col("slot_15m").isin(slots))
            .groupBy("cell_id", "zone")
            .agg(
                F.sum(F.when(F.col("date_vn").isin(treat_dates), F.col("n_passes")).otherwise(0)).alias("tp_tot"),
                F.sum(F.when(F.col("date_vn").isin(ctrl_dates), F.col("n_passes")).otherwise(0)).alias("cp_tot"),
            )
            .collect()
        )
        nt_d = max(len(treat_dates), 1)
        nc_d = max(len(ctrl_dates), 1)
        lost_bz = {"polygon": 0, "ring_1km": 0, "rest": 0}
        surge_bz = {"polygon": 0, "ring_1km": 0, "rest": 0}
        lost_list, surge_list = [], []
        for r in cp_rows:
            cid = str(r["cell_id"])
            z = str(r["zone"])
            t_avg = float(r["tp_tot"]) / nt_d
            c_avg = float(r["cp_tot"]) / nc_d
            if c_avg < detour_min_ctrl:
                continue
            pct_chg = 100.0 * (t_avg - c_avg) / c_avg
            road, suburb = cell_name_map.get(cid, ("", ""))
            if pct_chg <= -detour_drop_pct:
                lost_bz[z] += 1
                lost_list.append({
                    "cell_id": cid, "zone": z, "dist_to_polygon_km": cell_dist_map[cid],
                    "treat_avg_passes": round(t_avg, 2), "ctrl_avg_passes": round(c_avg, 2),
                    "pct_change": round(pct_chg, 2), "road": road, "suburb": suburb,
                })
            elif pct_chg >= detour_surge_pct:
                surge_bz[z] += 1
                surge_list.append({
                    "cell_id": cid, "zone": z, "dist_to_polygon_km": cell_dist_map[cid],
                    "treat_avg_passes": round(t_avg, 2), "ctrl_avg_passes": round(c_avg, 2),
                    "pct_change": round(pct_chg, 2), "road": road, "suburb": suburb,
                })
        tot_l = sum(lost_bz.values())
        adj_l = lost_bz["polygon"] + lost_bz["ring_1km"]
        return {
            "zones": zones_out,
            "did_ring_vs_rest_v_sm_kmh": did_v,
            "did_ring_vs_rest_median_r": did_r,
            "detour_lost": {
                "total": tot_l,
                "by_zone": lost_bz,
                "pct_in_polygon_or_ring_1km": round(100.0 * adj_l / tot_l, 2) if tot_l > 0 else 0.0,
            },
            "detour_surge": {"total": sum(surge_bz.values()), "by_zone": surge_bz},
            "_lost_rows": lost_list,
            "_surge_rows": surge_list,
        }

    # ------------------------------------------------------------------
    # 4. Requirement 3(a): Regime effect (OUTAGE-FREE non-parade regime vs OUTAGE-FREE pre-regime, 05-20h)
    # ------------------------------------------------------------------
    print("[S5.2c] Estimating Effect (a) descriptive (05-20h, EXCLUDING days with outage in 05-20h)...")
    rng = random.Random(boot_seed)
    day_05_20_slots = list(range(5 * 4, 21 * 4))  # 05:00..20:59
    day_05_20_set = set(day_05_20_slots)
    regime_non_parade_all = [
        d for d in all_dates
        if reg_start <= d <= reg_end and d not in parade_date_set and d not in holidays
    ]
    regime_non_parade_05_20_clean = [
        d for d in regime_non_parade_all if len(outage_slots_by_date.get(d, set()) & day_05_20_set) == 0
    ]
    pre_regime_clean_05_20 = [
        d for d in all_dates
        if start_date_truncated < d < reg_start
        and d not in holidays
        and d not in parade_date_set
        and len(outage_slots_by_date.get(d, set()) & day_05_20_set) == 0
    ]
    effect_a_res = _eval_comparison(
        regime_non_parade_05_20_clean, pre_regime_clean_05_20, day_05_20_slots, rng, compute_bootstrap=False
    )
    print(
        f"  Effect (a) 05-20h clean (n={len(regime_non_parade_05_20_clean)} vs {len(pre_regime_clean_05_20)} pre): "
        f"poly={effect_a_res['zones']['polygon']['delta_n_passes_pct']}% (rel_rest={effect_a_res['zones']['polygon']['delta_n_passes_rel_to_rest_pct']}%), "
        f"ring={effect_a_res['zones']['ring_1km']['delta_n_passes_pct']}% (rel_rest={effect_a_res['zones']['ring_1km']['delta_n_passes_rel_to_rest_pct']}%), "
        f"rest={effect_a_res['zones']['rest']['delta_n_passes_pct']}%, "
        f"DiD_ring={effect_a_res['did_ring_vs_rest_v_sm_kmh']['point']} km/h, "
        f"lost={effect_a_res['detour_lost']['total']} ({effect_a_res['detour_lost']['by_zone']})"
    )

    # ------------------------------------------------------------------
    # 5. Requirements 2, 3(b), 4: Clean pre-event DiD, Incremental (b) closure effect, & Placebo test
    # ------------------------------------------------------------------
    print("[S5.2b] Running clean DiD, Effect (b) incremental closure vs regime, and Placebo tests...")
    event_results: List[Dict[str, Any]] = []
    all_lost_csv: List[Dict[str, Any]] = []
    all_surge_csv: List[Dict[str, Any]] = []

    regime_non_parade_wkdays = [
        d for d in regime_non_parade_all if datetime.strptime(d, "%Y-%m-%d").weekday() < 5 or d == "2025-04-26"
    ]
    regime_non_parade_wkends = [d for d in regime_non_parade_all if d not in regime_non_parade_wkdays]

    for d_ev in verified_parade_dates:
        ev_dow = datetime.strptime(d_ev, "%Y-%m-%d").weekday()
        eff_slots = parade_slots_map[d_ev]
        eff_set = set(eff_slots)

        # (2) Clean pre-event same-DOW controls STRICTLY OUTSIDE diversion regime
        clean_pre_ctrls = [
            d for d in all_dates
            if d < d_ev
            and not (reg_start <= d <= reg_end)
            and datetime.strptime(d, "%Y-%m-%d").weekday() == ev_dow
            and d not in parade_date_set
            and d not in holidays
            and len(outage_slots_by_date.get(d, set()) & eff_set) == 0
        ]
        # (3b) Non-parade regime days (same day-type, no outage overlap) to isolate incremental closure effect
        reg_base_pool = regime_non_parade_wkends if ev_dow == 6 else regime_non_parade_wkdays
        reg_clean_ctrls = [
            d for d in reg_base_pool if len(outage_slots_by_date.get(d, set()) & eff_set) == 0
        ]
        # (4) Full clean same-DOW pool (pre + post, excl. truncated 2025-05-11, regime, holiday, outage)
        clean_dow_pool = [
            d for d in all_dates
            if d != end_date_truncated
            and not (reg_start <= d <= reg_end)
            and datetime.strptime(d, "%Y-%m-%d").weekday() == ev_dow
            and d not in parade_date_set
            and d not in holidays
            and len(outage_slots_by_date.get(d, set()) & eff_set) == 0
        ]

        res_total = _eval_comparison([d_ev], clean_pre_ctrls, eff_slots, rng, compute_bootstrap=True)
        res_a_win = _eval_comparison(reg_clean_ctrls, clean_pre_ctrls, eff_slots, rng, compute_bootstrap=False)
        res_inc_b = _eval_comparison([d_ev], reg_clean_ctrls, eff_slots, rng, compute_bootstrap=True)

        # Decomposition identity check: a + b vs total (all measured on exact same eff_slots)
        a_v = res_a_win["did_ring_vs_rest_v_sm_kmh"]["point"]
        b_v = res_inc_b["did_ring_vs_rest_v_sm_kmh"]["point"]
        t_v = res_total["did_ring_vs_rest_v_sm_kmh"]["point"]
        a_r = res_a_win["did_ring_vs_rest_median_r"]["point"]
        b_r = res_inc_b["did_ring_vs_rest_median_r"]["point"]
        t_r = res_total["did_ring_vs_rest_median_r"]["point"]
        decomp_check = {
            "a_did_v_sm_kmh": a_v,
            "b_did_v_sm_kmh": b_v,
            "a_plus_b_did_v_sm_kmh": round(a_v + b_v, 4) if (a_v is not None and b_v is not None) else None,
            "total_did_v_sm_kmh": t_v,
            "delta_a_plus_b_minus_total_v_sm_kmh": round((a_v + b_v) - t_v, 4)
            if (a_v is not None and b_v is not None and t_v is not None)
            else None,
            "a_did_median_r": a_r,
            "b_did_median_r": b_r,
            "a_plus_b_did_median_r": round(a_r + b_r, 4) if (a_r is not None and b_r is not None) else None,
            "total_did_median_r": t_r,
            "delta_a_plus_b_minus_total_median_r": round((a_r + b_r) - t_r, 4)
            if (a_r is not None and b_r is not None and t_r is not None)
            else None,
        }

        # Save detour CSV rows tagged with attribution
        for tag, res_obj in [
            ("total_a_plus_b", res_total),
            ("effect_a_regime_in_window", res_a_win),
            ("effect_b_closure_only", res_inc_b),
        ]:
            for row in res_obj["_lost_rows"]:
                all_lost_csv.append({"event_date": d_ev, "effect_attribution": tag, **row})
            for row in res_obj["_surge_rows"]:
                all_surge_csv.append({"event_date": d_ev, "effect_attribution": tag, **row})

        # Placebo test: each day in clean_dow_pool as fake event vs remaining clean_dow_pool
        placebo_by_date = []
        for d_p in clean_dow_pool:
            others = [x for x in clean_dow_pool if x != d_p]
            p_res = _eval_comparison([d_p], others, eff_slots, rng, compute_bootstrap=False)
            placebo_by_date.append({
                "date": d_p,
                "did_ring_vs_rest_v_sm_kmh": p_res["did_ring_vs_rest_v_sm_kmh"]["point"],
                "did_ring_vs_rest_median_r": p_res["did_ring_vs_rest_median_r"]["point"],
                "detour_lost_total": p_res["detour_lost"]["total"],
                "detour_lost_polygon_or_ring": p_res["detour_lost"]["by_zone"]["polygon"] + p_res["detour_lost"]["by_zone"]["ring_1km"],
            })

        # Also evaluate real event vs full clean_dow_pool for exact apples-to-apples rank
        ev_vs_pool = _eval_comparison([d_ev], clean_dow_pool, eff_slots, rng, compute_bootstrap=False)
        ev_did_pool = ev_vs_pool["did_ring_vs_rest_v_sm_kmh"]["point"]
        ev_lost_pool = ev_vs_pool["detour_lost"]["by_zone"]["polygon"] + ev_vs_pool["detour_lost"]["by_zone"]["ring_1km"]
        p_dids = [x["did_ring_vs_rest_v_sm_kmh"] for x in placebo_by_date if x["did_ring_vs_rest_v_sm_kmh"] is not None]
        p_lost = [x["detour_lost_polygon_or_ring"] for x in placebo_by_date]
        rank_did = 1 + sum(1 for v in p_dids if v < ev_did_pool) if ev_did_pool is not None else None
        rank_lost = 1 + sum(1 for v in p_lost if v > ev_lost_pool)

        print(
            f"  Event {d_ev}: clean_pre={len(clean_pre_ctrls)} | total(a+b) DiD={res_total['did_ring_vs_rest_v_sm_kmh']['point']} | "
            f"inc(b) DiD={res_inc_b['did_ring_vs_rest_v_sm_kmh']['point']} | "
            f"placebo DiD=[{min(p_dids):.2f}, {max(p_dids):.2f}] (rank={rank_did}/{len(p_dids)+1}), "
            f"placebo lost=[{min(p_lost)}, {max(p_lost)}] vs ev={ev_lost_pool} (rank={rank_lost}/{len(p_lost)+1})"
        )

        event_results.append({
            "date": d_ev,
            "meta": event_meta_map[d_ev],
            "clean_pre_event_controls": clean_pre_ctrls,
            "regime_non_parade_controls": reg_clean_ctrls,
            "effect_total_a_plus_b_vs_clean_pre_regime": {
                k: v for k, v in res_total.items() if not k.startswith("_")
            },
            "effect_a_regime_in_event_window": {
                k: v for k, v in res_a_win.items() if not k.startswith("_")
            },
            "effect_b_incremental_closure_vs_regime_non_parade": {
                k: v for k, v in res_inc_b.items() if not k.startswith("_")
            },
            "decomposition_check_a_plus_b_vs_total": decomp_check,
            "placebo_test_clean_same_dow_all": {
                "clean_dow_pool_dates": clean_dow_pool,
                "n_placebo_days": len(placebo_by_date),
                "min_achievable_p_value": round(1.0 / (len(placebo_by_date) + 1), 4),
                "min_achievable_p_fraction": f"1/{len(placebo_by_date) + 1}",
                "non_independence_note": (
                    "2025-04-18 and 2025-04-25 share the exact same Friday placebo pool and are NOT independent."
                    if d_ev in ("2025-04-18", "2025-04-25")
                    else "Independent day-of-week placebo pool."
                ),
                "event_vs_full_clean_pool_did_v_sm_kmh": ev_did_pool,
                "event_vs_full_clean_pool_lost_poly_or_ring": ev_lost_pool,
                "placebo_did_v_sm_kmh_min": round(min(p_dids), 4) if p_dids else None,
                "placebo_did_v_sm_kmh_max": round(max(p_dids), 4) if p_dids else None,
                "placebo_did_v_sm_kmh_mean": round(sum(p_dids) / len(p_dids), 4) if p_dids else None,
                "event_rank_most_negative_did": f"{rank_did}/{len(p_dids) + 1}",
                "placebo_lost_poly_or_ring_min": min(p_lost) if p_lost else None,
                "placebo_lost_poly_or_ring_max": max(p_lost) if p_lost else None,
                "event_rank_highest_lost_poly_or_ring": f"{rank_lost}/{len(p_lost) + 1}",
                "placebo_by_date": placebo_by_date,
            },
        })

    # Write detour CSVs
    if all_lost_csv:
        all_lost_csv.sort(key=lambda x: (x["event_date"], x["effect_attribution"], x["pct_change"]))
        with (rq4_dir / "detour_lost_cells.csv").open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(all_lost_csv[0].keys()))
            w.writeheader()
            w.writerows(all_lost_csv)
    if all_surge_csv:
        all_surge_csv.sort(key=lambda x: (x["event_date"], x["effect_attribution"], -x["pct_change"]))
        with (rq4_dir / "detour_surge_cells.csv").open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(all_surge_csv[0].keys()))
            w.writeheader()
            w.writerows(all_surge_csv)

    # Gate: on non-holiday events (18, 25, 27/04), lost-bus cells in total (a+b) are concentrated in polygon+ring
    non_hol_evs = [e for e in event_results if e["date"] not in holidays]
    tot_lost_nh = sum(e["effect_total_a_plus_b_vs_clean_pre_regime"]["detour_lost"]["total"] for e in non_hol_evs)
    adj_lost_nh = sum(
        e["effect_total_a_plus_b_vs_clean_pre_regime"]["detour_lost"]["by_zone"]["polygon"]
        + e["effect_total_a_plus_b_vs_clean_pre_regime"]["detour_lost"]["by_zone"]["ring_1km"]
        for e in non_hol_evs
    )
    poly_drops_all = [e["effect_total_a_plus_b_vs_clean_pre_regime"]["zones"]["polygon"]["delta_n_passes_pct"] for e in event_results]
    gate_detour_pass = (
        all(d is not None and d <= -50.0 for d in poly_drops_all)
        and (tot_lost_nh > 0 and (adj_lost_nh / tot_lost_nh) >= 0.50)
    )

    # ------------------------------------------------------------------
    # 6. Requirement 5: Holiday comparison (per-day counts + km/h, %, min/km)
    # ------------------------------------------------------------------
    print("[S5.2b] Computing holiday impact (per-day cell-slot counts + km/h, %, min/km)...")
    cs_day = cs_nt.filter(
        F.col("hour_vn").between(7, 18)
        & (~F.concat_ws("|", F.col("date_vn"), F.col("slot_15m")).isin(parade_all_date_slots))
    )
    cs_wk = cs_day.filter((F.col("day_type") == F.lit("weekday")) & (~F.col("date_vn").isin(list(holidays))))
    hol_5_dates = ["2025-04-30", "2025-05-01", "2025-05-02", "2025-05-03", "2025-05-04"]

    per_day_hol_rows = (
        cs_day.filter(F.col("date_vn").isin(hol_5_dates))
        .groupBy("date_vn")
        .agg(F.count("*").alias("n_slots"), F.sum("total_dist_m").alias("tot_d"), F.sum("total_dt_sec").alias("tot_t"))
        .orderBy("date_vn")
        .collect()
    )
    holiday_per_day_counts = {
        str(r["date_vn"]): {
            "n_cell_slots": int(r["n_slots"]),
            "bus_km": round(float(r["tot_d"]) / 1000.0, 2),
            "network_v_sm_kmh": round((float(r["tot_d"]) / float(r["tot_t"])) * 3.6, 4),
            "pace_min_per_km": round(60.0 / ((float(r["tot_d"]) / float(r["tot_t"])) * 3.6), 4),
        }
        for r in per_day_hol_rows
    }
    apr30_n = holiday_per_day_counts["2025-04-30"]["n_cell_slots"]
    may01_n = holiday_per_day_counts["2025-05-01"]["n_cell_slots"]
    apr30_share_2d = round(100.0 * apr30_n / (apr30_n + may01_n), 2)

    def _sub_metrics(df) -> Dict[str, Any]:
        r = df.agg(
            F.count("*").alias("n_slots"),
            F.sum("total_dist_m").alias("tot_d"),
            F.sum("total_dt_sec").alias("tot_t"),
            F.expr("percentile(r, 0.50)").alias("med_r"),
            F.sum(F.when(F.col("r") < F.lit(cong_th), F.col("total_dist_m")).otherwise(0.0)).alias("c_d"),
        ).collect()[0]
        td = float(r["tot_d"] or 0.0)
        tt = float(r["tot_t"] or 0.0)
        v = (td / tt) * 3.6 if tt > 0 else None
        pace = (60.0 / v) if v and v > 0 else None
        return {
            "n_cell_slots": int(r["n_slots"]),
            "bus_km": round(td / 1000.0, 2),
            "network_v_sm_kmh": round(v, 4) if v is not None else None,
            "pace_min_per_km": round(pace, 4) if pace is not None else None,
            "median_r": round(float(r["med_r"]), 4) if r["med_r"] is not None else None,
            "pct_r_lt_0_6_bus_km": round(100.0 * float(r["c_d"]) / td, 4) if td > 0 else None,
        }

    def _hol_deltas(h: Dict[str, Any], w: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "delta_v_sm_kmh": round(h["network_v_sm_kmh"] - w["network_v_sm_kmh"], 4),
            "pct_speed_gain": round(100.0 * (h["network_v_sm_kmh"] - w["network_v_sm_kmh"]) / w["network_v_sm_kmh"], 2),
            "delta_pace_min_per_km": round(h["pace_min_per_km"] - w["pace_min_per_km"], 4),
            "delta_pct_r_lt_0_6_bus_km_pp": round(h["pct_r_lt_0_6_bus_km"] - w["pct_r_lt_0_6_bus_km"], 4),
        }

    def _compare_holiday(subset_cells: List[str] | None, label: str) -> Dict[str, Any]:
        w_df = cs_wk if subset_cells is None else cs_wk.filter(F.col("cell_id").isin(subset_cells))
        m1_df = cs_day.filter(F.col("date_vn") == F.lit("2025-05-01"))
        h2_df = cs_day.filter(F.col("date_vn").isin(["2025-04-30", "2025-05-01"]))
        h5_df = cs_day.filter(F.col("date_vn").isin(hol_5_dates))
        if subset_cells is not None:
            m1_df = m1_df.filter(F.col("cell_id").isin(subset_cells))
            h2_df = h2_df.filter(F.col("cell_id").isin(subset_cells))
            h5_df = h5_df.filter(F.col("cell_id").isin(subset_cells))
        wm, m1, h2, h5 = _sub_metrics(w_df), _sub_metrics(m1_df), _sub_metrics(h2_df), _sub_metrics(h5_df)
        return {
            "subset": label,
            "n_cells": len(nt_cells) if subset_cells is None else len(subset_cells),
            "typical_weekday_7_18h": wm,
            "holiday_may01_only_7_18h": m1,
            "deltas_may01_only_minus_weekday": _hol_deltas(m1, wm),
            "holiday_apr30_may01_mostly_may01_7_18h": h2,
            "deltas_apr30_may01_minus_weekday": _hol_deltas(h2, wm),
            "holiday_apr30_may04_all_5_days_7_18h": h5,
            "deltas_apr30_may04_minus_weekday": _hol_deltas(h5, wm),
        }

    holiday_impact = {
        "composition_note": (
            f"In 'apr30_may01' (7-18h, NOT outage, NOT parade), 2025-04-30 contributes only "
            f"{apr30_n:,} / {apr30_n + may01_n:,} cell-slots ({apr30_share_2d}%) due to parade closure + outage; "
            "the 2-day group is predominantly 2025-05-01. Metrics reported in km/h, %, and pace (min/km)."
        ),
        "per_day_counts_all_non_terminal_7_18h": holiday_per_day_counts,
        "all_non_terminal_cells": _compare_holiday(None, "all_non_terminal_vff_cells"),
        "rq3_top50_total_delay_hotspots": _compare_holiday(rq3_top50_ids, "rq3_top50_by_total_delay"),
        "rq3_top20_total_delay_hotspots": _compare_holiday(rq3_top20_ids, "rq3_top20_by_total_delay"),
    }

    # ------------------------------------------------------------------
    # 7. Requirement 7: RQ1 Diversion-Regime Sensitivity (excl. 18-30/04 from polygon & ring_1km)
    # ------------------------------------------------------------------
    print("[S5.2b] Computing RQ1 diversion-regime sensitivity (excl. 18-30/04 from polygon & ring_1km)...")
    cs_wk_base = cs_wk
    cs_wk_no_reg = cs_wk.filter(
        ~(F.col("date_vn").between(reg_start, reg_end) & F.col("zone").isin(["polygon", "ring_1km"]))
    )

    def _rq1_headline(df) -> Dict[str, Any]:
        r = df.agg(
            F.count("*").alias("n_s"),
            F.sum("total_dist_m").alias("td"),
            F.sum("total_dt_sec").alias("tt"),
            F.sum(F.when(F.col("r") < F.lit(cong_th), 1).otherwise(0)).alias("cs"),
            F.sum(F.when(F.col("r") < F.lit(cong_th), F.col("total_dist_m")).otherwise(0.0)).alias("cd"),
            F.sum(F.when(F.col("r") < F.lit(severe_th), 1).otherwise(0)).alias("ss"),
            F.sum(F.when(F.col("r") < F.lit(severe_th), F.col("total_dist_m")).otherwise(0.0)).alias("sd"),
        ).collect()[0]
        n = int(r["n_s"])
        td, tt = float(r["td"]), float(r["tt"])
        return {
            "n_cell_slots": n,
            "bus_km": round(td / 1000.0, 2),
            "network_v_sm_kmh": round((td / tt) * 3.6, 4),
            "pct_r_lt_0_6_slots": round(100.0 * int(r["cs"]) / n, 4),
            "pct_r_lt_0_6_bus_km": round(100.0 * float(r["cd"]) / td, 4),
            "pct_r_lt_0_4_slots": round(100.0 * int(r["ss"]) / n, 4),
            "pct_r_lt_0_4_bus_km": round(100.0 * float(r["sd"]) / td, 4),
        }

    rq1_b = _rq1_headline(cs_wk_base)
    rq1_nr = _rq1_headline(cs_wk_no_reg)

    def _rq1_top20(df) -> Set[str]:
        rows = (
            df.filter(F.col("hour_vn").isin([7, 8, 17, 18]))
            .groupBy("cell_id")
            .agg(
                F.count("*").alias("n_p"),
                F.sum("total_dist_m").alias("td"),
                F.sum(F.when(F.col("r") < F.lit(cong_th), F.col("total_dist_m")).otherwise(0.0)).alias("cd"),
            )
            .filter((F.col("n_p") >= F.lit(min_rank_peak_slots)) & (F.col("td") >= F.lit(min_rank_peak_bus_km * 1000.0)))
            .collect()
        )
        ranked = sorted(rows, key=lambda r: (-(float(r["cd"]) / float(r["td"])), -float(r["td"])))[:20]
        return {str(r["cell_id"]) for r in ranked}

    rq1_top20_b = _rq1_top20(cs_wk_base)
    rq1_top20_nr = _rq1_top20(cs_wk_no_reg)
    rq1_regime_sens = {
        "regime_dates_excluded_from_polygon_and_ring_1km": [reg_start, reg_end],
        "baseline_weekday_7_18h": rq1_b,
        "excl_regime_weekday_7_18h": rq1_nr,
        "deltas_excl_regime_minus_baseline": {
            "delta_network_v_sm_kmh": round(rq1_nr["network_v_sm_kmh"] - rq1_b["network_v_sm_kmh"], 4),
            "delta_pct_r_lt_0_6_slots_pp": round(rq1_nr["pct_r_lt_0_6_slots"] - rq1_b["pct_r_lt_0_6_slots"], 4),
            "delta_pct_r_lt_0_6_bus_km_pp": round(rq1_nr["pct_r_lt_0_6_bus_km"] - rq1_b["pct_r_lt_0_6_bus_km"], 4),
            "delta_pct_r_lt_0_4_slots_pp": round(rq1_nr["pct_r_lt_0_4_slots"] - rq1_b["pct_r_lt_0_4_slots"], 4),
            "delta_pct_r_lt_0_4_bus_km_pp": round(rq1_nr["pct_r_lt_0_4_bus_km"] - rq1_b["pct_r_lt_0_4_bus_km"], 4),
        },
        "jaccard_top20_congested_cells": _jaccard(rq1_top20_b, rq1_top20_nr),
    }

    pass_cell_slot.unpersist()
    cs_nt.unpersist()
    ff_nt.unpersist()
    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    summary = {
        "limitations": (
            f"Only {len(verified_parade_dates)} verified treatment days (1 day per closure stage); "
            f"excluded unverified/outage parade dates: {unverified_parade_dates}. "
            "Inside-polygon v_sm during closures reflects only remaining buses and is NOT general traffic speed; "
            "primary conclusions rely on ring_1km vs rest DiD and n_passes shifts."
        ),
        "bootstrap_ci_caveat": (
            "Bootstrap 95% CIs resample the 4 clean pre-event control days and therefore reflect ONLY "
            "sampling error of the control-group mean, NOT full day-to-day variability. "
            "Use the placebo distribution and exact event rank for inference."
        ),
        "window_end_convention": (
            f"parade_window_end_inclusive={cal.get('parade_window_end_inclusive', True)}: "
            "any 15-min slot overlapping [start, end] inclusive is included "
            "(e.g., 2025-04-27 declared 03:00-13:00 includes slot 13:00-13:14 -> effective_window_ict ['03:00', '13:14'])."
        ),
        "spatial_zones": {
            "ring_km_threshold": ring_km,
            "non_terminal_vff_cell_counts": zone_counts,
        },
        "diversion_regime_detection": {
            "config_regime": [reg_start, reg_end],
            "detected_regime_start": det_start,
            "detected_regime_end": det_end,
            "detected_n_days": len(detected_dates),
            "all_full_days_median_polygon_share_pct": round(all_full_med_share, 4),
            "pre_regime_median_polygon_share_pct": round(pre_med_share, 4),
            "detection_threshold_pct_lt_half_all_full_median": round(detect_thresh_pct, 4),
            "in_regime_polygon_share_pct_min": min(reg_shares) if reg_shares else None,
            "in_regime_polygon_share_pct_max": max(reg_shares) if reg_shares else None,
            "post_regime_median_polygon_share_pct": round(_median(post_shares), 4) if post_shares else None,
            "source_note": reg_cfg["source_note"],
            "daily_series_csv": "results/rq4/polygon_diversion_regime.csv",
        },
        "effect_a_diversion_regime_05_20h_outage_free_descriptive": {
            "regime_non_parade_outage_free_dates": regime_non_parade_05_20_clean,
            "pre_regime_outage_free_dates_count": len(pre_regime_clean_05_20),
            **{k: v for k, v in effect_a_res.items() if not k.startswith("_")},
        },
        "rq3_top20_in_polygon_or_ring_1km": {
            "count": sum(1 for c in rq3_top20_ids if cell_zone_map.get(c) in ("polygon", "ring_1km")),
            "total": len(rq3_top20_ids),
            "cells": [c for c in rq3_top20_ids if cell_zone_map.get(c) in ("polygon", "ring_1km")],
        },
        "verified_parade_events": event_results,
        "gate_detour_spatial_concentration": {
            "polygon_pass_drop_pct_all_4_events_total_a_plus_b": poly_drops_all,
            "non_holiday_events_lost_total_a_plus_b": tot_lost_nh,
            "non_holiday_events_lost_in_polygon_or_ring": adj_lost_nh,
            "non_holiday_events_pct_in_polygon_or_ring": round(100.0 * adj_lost_nh / tot_lost_nh, 2) if tot_lost_nh else 0.0,
            "pass": gate_detour_pass,
        },
        "holiday_impact_at_rq3_hotspots": holiday_impact,
        "rq1_diversion_regime_sensitivity": rq1_regime_sens,
        "total_runtime_s": total_runtime_s,
    }
    write_result(
        "rq4_summary.json",
        summary,
        script="pipelines/batch/07_rq4_events.py",
        input_ref="data/lake/cell_slot + data/lake/segments + data/lake/baselines/free_flow + results/rq3/top50_by_total_delay.csv",
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters=f"non-terminal v_ff cells, ring_km={ring_km}, clean controls excl. regime {reg_start}..{reg_end}",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
        subdir="rq4",
        git_sha=run_git_sha,
    )
    print(f"[S5.2b] DONE in {total_runtime_s}s | gate_detour_pass={gate_detour_pass} | rq1_regime_jaccard={rq1_regime_sens['jaccard_top20_congested_cells']}")


if __name__ == "__main__":
    main()
