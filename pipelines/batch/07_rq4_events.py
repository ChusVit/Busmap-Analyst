"""
S5.2 — RQ4 Parade Closure & Holiday Event Impact (`pipelines/batch/07_rq4_events.py`).

Methodology (per PLAN.md S5.2 & REVIEW #3b):
  - Verified treatment dates read from `results/01_data_profile.json` (18/04, 25/04, 27/04, 30/04).
    (22/04 excluded due to city-wide GPS outage; documented as data limitation.)
  - 30/04 uses effective window after outage masking (03:00-07:44 ICT).
  - Controls: same day-of-week, non-parade, non-holiday dates STRICTLY BEFORE each event,
    with no outage overlap in the event's effective slots.
  - 3 spatial zones (non-terminal cells with v_ff):
      * `polygon`: cell center inside `calendar.parade_closure_polygon_wgs84`
      * `ring_1km`: outside polygon, distance to polygon boundary <= `thresholds.rq4_ring_km` (1.0 km)
      * `rest`: outside polygon, distance > `rq4_ring_km`
  - Difference-in-Differences (DiD) on `network_v_sm_kmh` and `median_r` across the 3 zones,
    with bootstrap 95% CI over control days (`rq4_bootstrap_iters`, `rq4_bootstrap_seed`).
    Main conclusions focus on ring spillover (`DiD_ring_vs_rest`) and `n_passes` changes
    (NOT inside-polygon speed of remaining buses).
  - Detour detection from moving passes (`n_passes`): cells with drop > `rq4_detour_drop_pct`
    and cells with surge > `rq4_detour_surge_pct` (min `ctrl_avg_passes >= rq4_detour_min_ctrl_passes`).
  - Holiday 30/04-01/05 (and full 30/04-04/05) speed & congestion comparison vs typical weekday
    at RQ3 top-20 and top-50 hotspots.

Outputs in `results/rq4/`:
  - `rq4_summary.json` (3-zone DiD + bootstrap CIs, pass changes, detour gate, holiday hotspot impact, sanity bounds)
  - `detour_lost_cells.csv` (cells with >50% pass drop on verified events, sorted by drop)
  - `detour_surge_cells.csv` (cells with >30% pass surge on verified events, sorted by surge)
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
    """Minimum distance in km from (lng, lat) to polygon boundary (0.0 if inside)."""
    if _point_in_polygon(lng, lat, polygon):
        return 0.0
    pts = polygon[:-1] if polygon[0] == polygon[-1] else polygon
    # Local equirectangular scaling at HCMC latitude (~10.78 N)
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


def _bootstrap_ci(
    ev_val: float,
    ctrl_vals: List[float],
    ev_ref: float | None,
    ctrl_refs: List[float] | None,
    n_iters: int,
    rng: random.Random,
) -> Dict[str, Any]:
    """Bootstrap 95% CI by resampling control days with replacement."""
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
    lo = samples[int(0.025 * n_iters)]
    hi = samples[min(n_iters - 1, int(0.975 * n_iters))]
    return {
        "point": round(point, 4),
        "ci95_low": round(lo, 4),
        "ci95_high": round(hi, 4),
    }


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
    terminal_dwell_share_th = float(th["terminal_cell_dwell_share"])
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

    # Verified parade dates from S1.1 JSON
    s11_data = json.loads(s11_json.read_text(encoding="utf-8"))["data"]
    verified_parade_dates = [
        e["date"] for e in s11_data["parade_closure_verification"] if e["status"] == "verified_by_data"
    ]
    unverified_parade_dates = [
        e["date"] for e in s11_data["parade_closure_verification"] if e["status"] != "verified_by_data"
    ]

    # Outage slots per date
    outage_slots_by_date: Dict[str, Set[int]] = {}
    with outage_csv.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            d = row["date_vn"].strip()
            s_idx = _hhmm_to_min(row["slot_start"].strip()) // slot_min
            outage_slots_by_date.setdefault(d, set()).add(s_idx)

    # Event effective slots (declared window minus event-day outage slots)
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

    # Optional cell names from S4.3
    cell_name_map: Dict[str, Tuple[str, str]] = {}
    if cell_names_csv.exists():
        with cell_names_csv.open("r", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                cell_name_map[row["cell_id"]] = (row.get("road", ""), row.get("suburb", ""))

    # RQ3 top-50 & top-20 hotspot cell IDs
    rq3_top50_ids: List[str] = []
    if rq3_top50_csv.exists():
        with rq3_top50_csv.open("r", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                rq3_top50_ids.append(row["cell_id"])
    rq3_top20_ids = rq3_top50_ids[:20]

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S5.2-RQ4-Events")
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
    print("[S5.2] Assigning 3 spatial zones (polygon / ring_1km / rest) for non-terminal v_ff cells...")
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
        .select("cell_id", "v_ff_kmh")
        .join(F.broadcast(terminal_df), on="cell_id", how="left")
        .filter(~F.coalesce(F.col("is_terminal_cell"), F.lit(False)))
        .select("cell_id", "v_ff_kmh")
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
        if d_km == 0.0:
            z = "polygon"
        elif d_km <= ring_km:
            z = "ring_1km"
        else:
            z = "rest"
        cell_zone_map[cid] = z
        zone_counts[z] += 1
    print(f"  Zone cell counts (non-terminal v_ff={len(nt_cells):,}): {zone_counts}")

    zone_df = spark.createDataFrame(
        [(cid, cell_zone_map[cid]) for cid in nt_cells], ["cell_id", "zone"]
    )

    # ------------------------------------------------------------------
    # 2. Load cell_slot (non-outage, >= 150m, non-terminal v_ff)
    # ------------------------------------------------------------------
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
    # 3. Build passes on relevant dates (verified events + their pre-event same-DOW controls)
    # ------------------------------------------------------------------
    event_controls: Dict[str, List[str]] = {}
    needed_dates: Set[str] = set()
    for d_ev in verified_parade_dates:
        ev_dow = datetime.strptime(d_ev, "%Y-%m-%d").weekday()
        eff_set = set(parade_slots_map[d_ev])
        ctrls = [
            d for d in all_dates
            if d < d_ev
            and datetime.strptime(d, "%Y-%m-%d").weekday() == ev_dow
            and d not in parade_date_set
            and d not in holidays
            and len(outage_slots_by_date.get(d, set()) & eff_set) == 0
        ]
        event_controls[d_ev] = ctrls
        needed_dates.add(d_ev)
        needed_dates.update(ctrls)
        print(f"  Event {d_ev} ({event_meta_map[d_ev]['effective_window_ict']}): {len(ctrls)} pre-event same-DOW controls = {ctrls}")

    print(f"[S5.2] Computing moving passes on {len(needed_dates)} event/control dates...")
    seg_ev = (
        seg_no_out.filter(
            F.col("date_vn").isin(sorted(needed_dates))
            & (~F.col("is_dwell_seg"))
            & (~F.col("is_layover"))
        )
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
    passes_ev = (
        seg_ev.withColumn("is_new_pass", is_new_pass)
        .withColumn("pass_id", F.sum("is_new_pass").over(w))
        .groupBy("vehicle", "date_vn", "pass_id", "cell_id", "zone")
        .agg(F.min("slot_15m").alias("slot_15m"))
        .cache()
    )

    # ------------------------------------------------------------------
    # 4. Per-event 3-zone DiD + Bootstrap CIs + Detour detection
    # ------------------------------------------------------------------
    rng = random.Random(boot_seed)
    event_results: List[Dict[str, Any]] = []
    all_lost_rows: List[Dict[str, Any]] = []
    all_surge_rows: List[Dict[str, Any]] = []

    # Collect pooled bootstrap arrays (ring vs rest across events)
    pooled_ev_ring_v, pooled_ctrl_ring_v = [], []
    pooled_ev_rest_v, pooled_ctrl_rest_v = [], []

    for d_ev in verified_parade_dates:
        ctrls = event_controls[d_ev]
        eff_slots = parade_slots_map[d_ev]
        rel_dates = [d_ev] + ctrls

        # Zone-day speed & r metrics
        zd_rows = (
            cs_nt.filter(F.col("date_vn").isin(rel_dates) & F.col("slot_15m").isin(eff_slots))
            .groupBy("date_vn", "zone")
            .agg(
                F.count("*").alias("n_slots"),
                F.sum("total_dist_m").alias("tot_d"),
                F.sum("total_dt_sec").alias("tot_t"),
                F.expr("percentile(r, 0.50)").alias("med_r"),
            )
            .collect()
        )
        zd_map: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for r in zd_rows:
            tt = float(r["tot_t"] or 0.0)
            td = float(r["tot_d"] or 0.0)
            zd_map[(str(r["date_vn"]), str(r["zone"]))] = {
                "n_slots": int(r["n_slots"]),
                "bus_km": round(td / 1000.0, 2),
                "v_sm_kmh": (td / tt) * 3.6 if tt > 0 else None,
                "med_r": float(r["med_r"]) if r["med_r"] is not None else None,
            }

        # Zone-day pass counts
        zp_rows = (
            passes_ev.filter(F.col("date_vn").isin(rel_dates) & F.col("slot_15m").isin(eff_slots))
            .groupBy("date_vn", "zone")
            .agg(F.count("*").alias("n_passes"))
            .collect()
        )
        zp_map = {(str(r["date_vn"]), str(r["zone"])): int(r["n_passes"]) for r in zp_rows}

        zone_summary: Dict[str, Any] = {}
        for z in ["polygon", "ring_1km", "rest"]:
            ev_m = zd_map.get((d_ev, z), {"n_slots": 0, "bus_km": 0.0, "v_sm_kmh": None, "med_r": None})
            ctrl_ms = [zd_map[(c, z)] for c in ctrls if (c, z) in zd_map and zd_map[(c, z)]["v_sm_kmh"] is not None]
            ev_p = zp_map.get((d_ev, z), 0)
            ctrl_ps = [zp_map.get((c, z), 0) for c in ctrls]
            ctrl_p_avg = sum(ctrl_ps) / len(ctrl_ps) if ctrl_ps else 0.0
            ctrl_v_vals = [m["v_sm_kmh"] for m in ctrl_ms]
            ctrl_r_vals = [m["med_r"] for m in ctrl_ms]
            zone_summary[z] = {
                "event_v_sm_kmh": round(ev_m["v_sm_kmh"], 4) if ev_m["v_sm_kmh"] is not None else None,
                "control_mean_v_sm_kmh": round(sum(ctrl_v_vals) / len(ctrl_v_vals), 4) if ctrl_v_vals else None,
                "delta_v_sm_kmh": round(ev_m["v_sm_kmh"] - (sum(ctrl_v_vals) / len(ctrl_v_vals)), 4)
                if (ev_m["v_sm_kmh"] is not None and ctrl_v_vals)
                else None,
                "event_median_r": round(ev_m["med_r"], 4) if ev_m["med_r"] is not None else None,
                "control_mean_median_r": round(sum(ctrl_r_vals) / len(ctrl_r_vals), 4) if ctrl_r_vals else None,
                "delta_median_r": round(ev_m["med_r"] - (sum(ctrl_r_vals) / len(ctrl_r_vals)), 4)
                if (ev_m["med_r"] is not None and ctrl_r_vals)
                else None,
                "event_n_passes": ev_p,
                "control_avg_n_passes": round(ctrl_p_avg, 2),
                "delta_n_passes_pct": round(100.0 * (ev_p - ctrl_p_avg) / ctrl_p_avg, 2) if ctrl_p_avg > 0 else None,
            }

        # Bootstrap DiD (ring_1km vs rest, and polygon vs rest for completeness)
        valid_ctrls_rr = [
            c for c in ctrls
            if (c, "ring_1km") in zd_map and (c, "rest") in zd_map
            and zd_map[(c, "ring_1km")]["v_sm_kmh"] is not None
            and zd_map[(c, "rest")]["v_sm_kmh"] is not None
        ]
        did_ring_v = _bootstrap_ci(
            zd_map[(d_ev, "ring_1km")]["v_sm_kmh"],
            [zd_map[(c, "ring_1km")]["v_sm_kmh"] for c in valid_ctrls_rr],
            zd_map[(d_ev, "rest")]["v_sm_kmh"],
            [zd_map[(c, "rest")]["v_sm_kmh"] for c in valid_ctrls_rr],
            boot_iters,
            rng,
        )
        did_ring_r = _bootstrap_ci(
            zd_map[(d_ev, "ring_1km")]["med_r"],
            [zd_map[(c, "ring_1km")]["med_r"] for c in valid_ctrls_rr],
            zd_map[(d_ev, "rest")]["med_r"],
            [zd_map[(c, "rest")]["med_r"] for c in valid_ctrls_rr],
            boot_iters,
            rng,
        )
        # Polygon DiD (for reference only — NOT main conclusion)
        valid_ctrls_pr = [
            c for c in ctrls
            if (c, "polygon") in zd_map and (c, "rest") in zd_map
            and zd_map[(c, "polygon")]["v_sm_kmh"] is not None
            and zd_map[(c, "rest")]["v_sm_kmh"] is not None
        ]
        if (d_ev, "polygon") in zd_map and zd_map[(d_ev, "polygon")]["v_sm_kmh"] is not None and valid_ctrls_pr:
            did_poly_v = _bootstrap_ci(
                zd_map[(d_ev, "polygon")]["v_sm_kmh"],
                [zd_map[(c, "polygon")]["v_sm_kmh"] for c in valid_ctrls_pr],
                zd_map[(d_ev, "rest")]["v_sm_kmh"],
                [zd_map[(c, "rest")]["v_sm_kmh"] for c in valid_ctrls_pr],
                boot_iters,
                rng,
            )
        else:
            did_poly_v = {"point": None, "ci95_low": None, "ci95_high": None}

        if valid_ctrls_rr:
            pooled_ev_ring_v.append(zd_map[(d_ev, "ring_1km")]["v_sm_kmh"])
            pooled_ctrl_ring_v.append([zd_map[(c, "ring_1km")]["v_sm_kmh"] for c in valid_ctrls_rr])
            pooled_ev_rest_v.append(zd_map[(d_ev, "rest")]["v_sm_kmh"])
            pooled_ctrl_rest_v.append([zd_map[(c, "rest")]["v_sm_kmh"] for c in valid_ctrls_rr])

        # Detour detection per cell (n_passes)
        cp_rows = (
            passes_ev.filter(F.col("date_vn").isin(rel_dates) & F.col("slot_15m").isin(eff_slots))
            .groupBy("cell_id", "zone")
            .agg(
                F.sum(F.when(F.col("date_vn") == F.lit(d_ev), 1).otherwise(0)).alias("ev_p"),
                F.sum(F.when(F.col("date_vn") != F.lit(d_ev), 1).otherwise(0)).alias("ctrl_p_tot"),
            )
            .collect()
        )
        n_c = max(len(ctrls), 1)
        lost_by_zone = {"polygon": 0, "ring_1km": 0, "rest": 0}
        surge_by_zone = {"polygon": 0, "ring_1km": 0, "rest": 0}
        for r in cp_rows:
            cid = str(r["cell_id"])
            z = str(r["zone"])
            ev_p = int(r["ev_p"])
            ctrl_avg = float(r["ctrl_p_tot"]) / n_c
            if ctrl_avg < detour_min_ctrl:
                continue
            pct_chg = 100.0 * (ev_p - ctrl_avg) / ctrl_avg
            road, suburb = cell_name_map.get(cid, ("", ""))
            if pct_chg <= -detour_drop_pct:
                lost_by_zone[z] += 1
                all_lost_rows.append({
                    "event_date": d_ev,
                    "cell_id": cid,
                    "zone": z,
                    "dist_to_polygon_km": cell_dist_map[cid],
                    "event_passes": ev_p,
                    "ctrl_avg_passes": round(ctrl_avg, 2),
                    "pct_change": round(pct_chg, 2),
                    "road": road,
                    "suburb": suburb,
                })
            elif pct_chg >= detour_surge_pct:
                surge_by_zone[z] += 1
                all_surge_rows.append({
                    "event_date": d_ev,
                    "cell_id": cid,
                    "zone": z,
                    "dist_to_polygon_km": cell_dist_map[cid],
                    "event_passes": ev_p,
                    "ctrl_avg_passes": round(ctrl_avg, 2),
                    "pct_change": round(pct_chg, 2),
                    "road": road,
                    "suburb": suburb,
                })

        tot_lost = sum(lost_by_zone.values())
        in_or_adj = lost_by_zone["polygon"] + lost_by_zone["ring_1km"]
        lost_in_or_adj_pct = round(100.0 * in_or_adj / tot_lost, 2) if tot_lost > 0 else 0.0

        event_results.append({
            "date": d_ev,
            "meta": event_meta_map[d_ev],
            "control_dates_pre_event_same_dow": ctrls,
            "n_control_dates": len(ctrls),
            "zones": zone_summary,
            "did_ring_vs_rest_v_sm_kmh": did_ring_v,
            "did_ring_vs_rest_median_r": did_ring_r,
            "did_polygon_vs_rest_v_sm_kmh_caveat_only": did_poly_v,
            "detour_lost_cells_gt_drop_pct": {
                "total": tot_lost,
                "by_zone": lost_by_zone,
                "pct_in_polygon_or_ring_1km": lost_in_or_adj_pct,
            },
            "detour_surge_cells_gt_surge_pct": {
                "total": sum(surge_by_zone.values()),
                "by_zone": surge_by_zone,
            },
        })

    # Pooled mean DiD (ring_1km vs rest) across the 4 verified events with stratified bootstrap
    pooled_samples = []
    for _ in range(boot_iters):
        ev_dids = []
        for ev_r, c_r, ev_o, c_o in zip(pooled_ev_ring_v, pooled_ctrl_ring_v, pooled_ev_rest_v, pooled_ctrl_rest_v):
            k = len(c_r)
            idxs = [rng.randrange(k) for _ in range(k)]
            ev_dids.append((ev_r - sum(c_r[i] for i in idxs) / k) - (ev_o - sum(c_o[i] for i in idxs) / k))
        pooled_samples.append(sum(ev_dids) / len(ev_dids))
    pooled_samples.sort()
    pooled_point = sum(
        (ev_r - sum(c_r) / len(c_r)) - (ev_o - sum(c_o) / len(c_o))
        for ev_r, c_r, ev_o, c_o in zip(pooled_ev_ring_v, pooled_ctrl_ring_v, pooled_ev_rest_v, pooled_ctrl_rest_v)
    ) / len(pooled_ev_ring_v)
    pooled_did_ring_vs_rest = {
        "n_verified_events": len(pooled_ev_ring_v),
        "point_kmh": round(pooled_point, 4),
        "ci95_low_kmh": round(pooled_samples[int(0.025 * boot_iters)], 4),
        "ci95_high_kmh": round(pooled_samples[min(boot_iters - 1, int(0.975 * boot_iters))], 4),
    }

    # Write detour CSVs
    all_lost_rows.sort(key=lambda x: (x["event_date"], x["pct_change"], -x["ctrl_avg_passes"]))
    all_surge_rows.sort(key=lambda x: (x["event_date"], -x["pct_change"], -x["event_passes"]))
    if all_lost_rows:
        with (rq4_dir / "detour_lost_cells.csv").open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(all_lost_rows[0].keys()))
            w.writeheader()
            w.writerows(all_lost_rows)
    if all_surge_rows:
        with (rq4_dir / "detour_surge_cells.csv").open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(all_surge_rows[0].keys()))
            w.writeheader()
            w.writerows(all_surge_rows)

    # Gate: on non-holiday parade closures (18/04, 25/04, 27/04), lost-bus cells must be concentrated in/adjacent to polygon
    # (on 30/04, public holiday service reduction also affects rest-of-city buses; report both all-4 and non-holiday-3!)
    non_hol_events = [e for e in event_results if e["date"] not in holidays]
    tot_lost_all = sum(e["detour_lost_cells_gt_drop_pct"]["total"] for e in event_results)
    adj_lost_all = sum(
        e["detour_lost_cells_gt_drop_pct"]["by_zone"]["polygon"] + e["detour_lost_cells_gt_drop_pct"]["by_zone"]["ring_1km"]
        for e in event_results
    )
    tot_lost_nh = sum(e["detour_lost_cells_gt_drop_pct"]["total"] for e in non_hol_events)
    adj_lost_nh = sum(
        e["detour_lost_cells_gt_drop_pct"]["by_zone"]["polygon"] + e["detour_lost_cells_gt_drop_pct"]["by_zone"]["ring_1km"]
        for e in non_hol_events
    )
    # Also check polygon pass drop across all 4 events
    poly_pass_drops = [e["zones"]["polygon"]["delta_n_passes_pct"] for e in event_results]
    gate_detour_pass = (
        all(d is not None and d <= -50.0 for d in poly_pass_drops)
        and (tot_lost_nh > 0 and (adj_lost_nh / tot_lost_nh) >= 0.50)
    )

    # ------------------------------------------------------------------
    # 5. Holiday 30/04-01/05 vs Typical Weekday at RQ3 Hotspots (daytime 7-18h)
    # ------------------------------------------------------------------
    print("[S5.2] Comparing Holiday 30/04-01/05 vs Typical Weekday at RQ3 hotspots (7-18h)...")
    cs_day = cs_nt.filter(
        F.col("hour_vn").between(7, 18)
        & (~F.concat_ws("|", F.col("date_vn"), F.col("slot_15m")).isin(parade_all_date_slots))
    )
    cs_wk = cs_day.filter((F.col("day_type") == F.lit("weekday")) & (~F.col("date_vn").isin(list(holidays))))
    cs_hol_2d = cs_day.filter(F.col("date_vn").isin(["2025-04-30", "2025-05-01"]))
    cs_hol_5d = cs_day.filter(F.col("date_vn").isin(["2025-04-30", "2025-05-01", "2025-05-02", "2025-05-03", "2025-05-04"]))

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
        return {
            "n_cell_slots": int(r["n_slots"]),
            "bus_km": round(td / 1000.0, 2),
            "network_v_sm_kmh": round((td / tt) * 3.6, 4) if tt > 0 else None,
            "median_r": round(float(r["med_r"]), 4) if r["med_r"] is not None else None,
            "pct_r_lt_0_6_bus_km": round(100.0 * float(r["c_d"]) / td, 4) if td > 0 else None,
        }

    def _compare_holiday(subset_cells: List[str] | None, label: str) -> Dict[str, Any]:
        w_df = cs_wk if subset_cells is None else cs_wk.filter(F.col("cell_id").isin(subset_cells))
        h2_df = cs_hol_2d if subset_cells is None else cs_hol_2d.filter(F.col("cell_id").isin(subset_cells))
        h5_df = cs_hol_5d if subset_cells is None else cs_hol_5d.filter(F.col("cell_id").isin(subset_cells))
        wm = _sub_metrics(w_df)
        h2 = _sub_metrics(h2_df)
        h5 = _sub_metrics(h5_df)
        return {
            "subset": label,
            "n_cells": len(nt_cells) if subset_cells is None else len(subset_cells),
            "typical_weekday_7_18h": wm,
            "holiday_apr30_may01_7_18h": h2,
            "deltas_apr30_may01_minus_weekday": {
                "delta_v_sm_kmh": round(h2["network_v_sm_kmh"] - wm["network_v_sm_kmh"], 4),
                "pct_speed_gain": round(100.0 * (h2["network_v_sm_kmh"] - wm["network_v_sm_kmh"]) / wm["network_v_sm_kmh"], 2),
                "delta_pct_r_lt_0_6_bus_km_pp": round(h2["pct_r_lt_0_6_bus_km"] - wm["pct_r_lt_0_6_bus_km"], 4),
            },
            "holiday_apr30_may04_7_18h": h5,
            "deltas_apr30_may04_minus_weekday": {
                "delta_v_sm_kmh": round(h5["network_v_sm_kmh"] - wm["network_v_sm_kmh"], 4),
                "pct_speed_gain": round(100.0 * (h5["network_v_sm_kmh"] - wm["network_v_sm_kmh"]) / wm["network_v_sm_kmh"], 2),
                "delta_pct_r_lt_0_6_bus_km_pp": round(h5["pct_r_lt_0_6_bus_km"] - wm["pct_r_lt_0_6_bus_km"], 4),
            },
        }

    holiday_impact = {
        "all_non_terminal_cells": _compare_holiday(None, "all_non_terminal_vff_cells"),
        "rq3_top50_total_delay_hotspots": _compare_holiday(rq3_top50_ids, "rq3_top50_by_total_delay"),
        "rq3_top20_total_delay_hotspots": _compare_holiday(rq3_top20_ids, "rq3_top20_by_total_delay"),
    }

    passes_ev.unpersist()
    cs_nt.unpersist()
    ff_nt.unpersist()
    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    # Sanity bounds on distance & detour changes (Lesson 25)
    sanity_bounds = {
        "cell_dist_to_polygon_km_min": min(cell_dist_map.values()),
        "cell_dist_to_polygon_km_max": max(cell_dist_map.values()),
        "lost_cells_pct_change_min": min((r["pct_change"] for r in all_lost_rows), default=None),
        "lost_cells_pct_change_max": max((r["pct_change"] for r in all_lost_rows), default=None),
        "surge_cells_pct_change_min": min((r["pct_change"] for r in all_surge_rows), default=None),
        "surge_cells_pct_change_max": max((r["pct_change"] for r in all_surge_rows), default=None),
    }

    summary = {
        "limitations": (
            f"Only {len(verified_parade_dates)} verified treatment days (1 day per closure stage); "
            f"excluded unverified/outage parade dates: {unverified_parade_dates}. "
            "Inside-polygon v_sm during closures reflects only remaining buses and is NOT general traffic speed; "
            "primary conclusions rely on ring_1km vs rest DiD and n_passes shifts."
        ),
        "spatial_zones": {
            "ring_km_threshold": ring_km,
            "non_terminal_vff_cell_counts": zone_counts,
        },
        "verified_parade_events": event_results,
        "pooled_did_ring_vs_rest_v_sm_kmh": pooled_did_ring_vs_rest,
        "gate_detour_spatial_concentration": {
            "polygon_pass_drop_pct_all_4_events": poly_pass_drops,
            "non_holiday_events_lost_total": tot_lost_nh,
            "non_holiday_events_lost_in_polygon_or_ring": adj_lost_nh,
            "non_holiday_events_pct_in_polygon_or_ring": round(100.0 * adj_lost_nh / tot_lost_nh, 2) if tot_lost_nh else 0.0,
            "all_4_events_lost_total": tot_lost_all,
            "all_4_events_lost_in_polygon_or_ring": adj_lost_all,
            "all_4_events_pct_in_polygon_or_ring": round(100.0 * adj_lost_all / tot_lost_all, 2) if tot_lost_all else 0.0,
            "pass": gate_detour_pass,
        },
        "holiday_impact_at_rq3_hotspots": holiday_impact,
        "sanity_bounds": sanity_bounds,
        "total_runtime_s": total_runtime_s,
    }
    write_result(
        "rq4_summary.json",
        summary,
        script="pipelines/batch/07_rq4_events.py",
        input_ref="data/lake/cell_slot + data/lake/segments + data/lake/baselines/free_flow + results/rq3/top50_by_total_delay.csv",
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters=f"non-terminal v_ff cells, ring_km={ring_km}, drop>{detour_drop_pct}%, surge>{detour_surge_pct}%, min_ctrl={detour_min_ctrl}",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
        subdir="rq4",
        git_sha=run_git_sha,
    )

    print(f"[S5.2] DONE in {total_runtime_s}s | gate_detour_pass={gate_detour_pass} | pooled_DiD_ring={pooled_did_ring_vs_rest}")


if __name__ == "__main__":
    main()
