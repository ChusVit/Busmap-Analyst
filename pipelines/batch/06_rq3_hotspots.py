"""
S5.1 — RQ3 Bus Delay Hotspots (`pipelines/batch/06_rq3_hotspots.py`).

Unit of analysis: PASS (consecutive moving segments of the same vehicle inside the same cell).
  delay_pass_sec = max(0, sum(dt_sec) - sum(dist_m) / (v_ff_kmh / 3.6))

Also computes unclamped and segment-clamped delay totals (overall typical + reference date 2025-04-01)
per REVIEW #3b.

Scope (identical to RQ1):
  - Moving segments (`NOT is_dwell_seg AND NOT is_layover`), `NOT is_outage_slot`
  - Cells with `v_ff` and `NOT is_terminal_cell` (dwell+layover share <= 0.5)
  - Typical profile excludes `parade_closure_events` windows

Outputs in `results/rq3/`:
  - `rq3_summary.json` (3-way delay totals, scope coverage, operating bus-hours gate, weekly Spearman/Jaccard, dwell & primary-ff sensitivity, sanity bounds, day_type & hourly profiles)
  - `cell_delay_all.csv` (all non-terminal cells with `v_ff`, `n_passes`, `rank_eligible`, `ff_source`)
  - `top50_by_total_delay.csv` & `top50_by_total_delay_primary_ff.csv`
  - `top50_by_delay_per_pass.csv` & `top50_by_delay_per_pass_primary_ff.csv`
"""
from __future__ import annotations

import csv
import math
import os
import sys
import time
from itertools import combinations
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


def _spearman_corr(xs: List[float], ys: List[float]) -> float:
    n = len(xs)
    if n < 3:
        return 0.0

    def _ranks(vals: List[float]) -> List[float]:
        indexed = sorted(enumerate(vals), key=lambda t: t[1])
        ranks = [0.0] * n
        i = 0
        while i < n:
            j = i
            while j + 1 < n and indexed[j + 1][1] == indexed[i][1]:
                j += 1
            avg_r = 0.5 * (i + j) + 1.0
            for k in range(i, j + 1):
                ranks[indexed[k][0]] = avg_r
            i = j + 1
        return ranks

    rx = _ranks(xs)
    ry = _ranks(ys)
    mx = sum(rx) / n
    my = sum(ry) / n
    num = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    denx = math.sqrt(sum((a - mx) ** 2 for a in rx))
    deny = math.sqrt(sum((b - my) ** 2 for b in ry))
    return round(num / (denx * deny), 4) if denx > 0 and deny > 0 else 0.0


def _jaccard(a: Set[str], b: Set[str]) -> float:
    u = len(a | b)
    return round(len(a & b) / u, 4) if u > 0 else 0.0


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


def _build_passes(seg_df, parade_date_slots: List[str], holidays: Set[str]):
    """Groups consecutive segments of the same vehicle in the same cell into passes."""
    w = Window.partitionBy("vehicle", "date_vn").orderBy("start_ts", "end_ts")
    prev_cell = F.lag("cell_id").over(w)
    prev_end_ts = F.lag("end_ts").over(w)
    # Consecutive segments in the same cell have start_ts == lag(end_ts) and same cell_id
    is_new_pass = F.when(
        prev_cell.isNull()
        | (F.col("cell_id") != prev_cell)
        | (F.col("start_ts") != prev_end_ts),
        F.lit(1),
    ).otherwise(F.lit(0))

    with_pass = (
        seg_df.withColumn("is_new_pass", is_new_pass)
        .withColumn("pass_id", F.sum("is_new_pass").over(w))
        .withColumn("v_ff_ms", F.col("v_ff_kmh") / F.lit(3.6))
        .withColumn("seg_delay_clamped_sec", F.greatest(F.lit(0.0), F.col("dt_sec") - F.col("dist_m") / F.col("v_ff_ms")))
        .withColumn(
            "is_parade_window",
            F.concat_ws("|", F.col("date_vn"), F.col("slot_15m")).isin(parade_date_slots),
        )
    )

    passes = (
        with_pass.groupBy("vehicle", "date_vn", "pass_id", "cell_id", "v_ff_kmh", "ff_source")
        .agg(
            F.sum("dt_sec").alias("pass_dt_sec"),
            F.sum("dist_m").alias("pass_dist_m"),
            F.count("*").alias("pass_n_segs"),
            F.sum("seg_delay_clamped_sec").alias("delay_seg_clamped_sec"),
            F.min("hour_vn").alias("hour_vn"),
            F.first("day_type").alias("day_type"),
            F.max(F.col("is_parade_window").cast("int")).alias("parade_int"),
        )
        .withColumn("is_parade_window", F.col("parade_int") > 0)
        .withColumn("v_ff_ms", F.col("v_ff_kmh") / F.lit(3.6))
        .withColumn("delay_unclamped_sec", F.col("pass_dt_sec") - F.col("pass_dist_m") / F.col("v_ff_ms"))
        .withColumn("delay_pass_sec", F.greatest(F.lit(0.0), F.col("delay_unclamped_sec")))
        .withColumn(
            "day_group",
            F.when(F.col("date_vn").isin(list(holidays)), F.lit("holiday"))
            .when(F.col("day_type") == F.lit("weekday"), F.lit("weekday"))
            .otherwise(F.lit("weekend")),
        )
        .drop("parade_int", "v_ff_ms")
    )
    return passes


def main() -> None:
    t0 = time.time()
    run_git_sha = _git_sha()
    cfg = load_config()

    seg_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    rq3_dir = REPO_ROOT / cfg["paths"]["results_dir"] / "rq3"
    rq3_dir.mkdir(parents=True, exist_ok=True)
    cell_names_csv = REPO_ROOT / cfg["paths"]["results_dir"] / "cell_names.csv"

    th = cfg["thresholds"]
    temp = cfg["temporal"]
    cal = cfg["calendar"]

    terminal_dwell_share_th = float(th["terminal_cell_dwell_share"])
    min_rank_passes = int(th["rq3_min_rank_passes"])
    ref_date = str(th["rq3_reference_check_date"])
    min_dist_m = float(th["min_cell_slot_dist_m"])
    slot_min = int(temp["window_minutes"])

    holidays: Set[str] = {h["date"] for h in cal["public_holidays"]}
    parade_date_slots: List[str] = []
    for ev in cal["parade_closure_events"]:
        d = ev["date"]
        w_start = _hhmm_to_min(ev["window_ict"][0])
        w_end = _hhmm_to_min(ev["window_ict"][1])
        for s_idx in range(1440 // slot_min):
            s_start = s_idx * slot_min
            s_end = s_start + slot_min
            if max(s_start, w_start) < min(s_end, w_end + 1):
                parade_date_slots.append(f"{d}|{s_idx}")

    # Load optional cell names from S4.3
    cell_name_map: Dict[str, Tuple[str, str]] = {}
    if cell_names_csv.exists():
        with cell_names_csv.open("r", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                cell_name_map[row["cell_id"]] = (row.get("road", ""), row.get("suburb", ""))

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S5.1-RQ3-Hotspots")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # ------------------------------------------------------------------
    # 1. Terminal flags + free_flow baselines
    # ------------------------------------------------------------------
    print("[S5.1] Computing terminal flags & loading free_flow baselines...")
    seg_no_out = spark.read.parquet(str(seg_dir)).filter(~F.col("is_outage_slot"))
    terminal_df = (
        seg_no_out.groupBy("cell_id")
        .agg(
            F.sum(F.when(F.col("is_dwell_seg") | F.col("is_layover"), F.col("dt_sec")).otherwise(0.0)).alias("dl_dt"),
            F.sum("dt_sec").alias("tot_dt"),
        )
        .withColumn("dwell_layover_share", F.when(F.col("tot_dt") > 0, F.col("dl_dt") / F.col("tot_dt")).otherwise(0.0))
        .withColumn("is_terminal_cell", F.col("dwell_layover_share") > F.lit(terminal_dwell_share_th))
        .select("cell_id", "dwell_layover_share", "is_terminal_cell")
    )
    ff_df = (
        spark.read.parquet(str(ff_dir))
        .filter(F.col("v_ff_kmh").isNotNull())
        .select("cell_id", "v_ff_kmh", "ff_source")
        .join(F.broadcast(terminal_df), on="cell_id", how="left")
        .withColumn("is_terminal_cell", F.coalesce(F.col("is_terminal_cell"), F.lit(False)))
        .cache()
    )

    # ------------------------------------------------------------------
    # 2. Scope bus-km coverage audit (moving, NOT outage)
    # ------------------------------------------------------------------
    print("[S5.1] Auditing moving bus-km scope coverage...")
    seg_moving = seg_no_out.filter((~F.col("is_dwell_seg")) & (~F.col("is_layover")))
    seg_cov_row = (
        seg_moving.join(F.broadcast(ff_df), on="cell_id", how="left")
        .withColumn(
            "is_parade_window",
            F.concat_ws("|", F.col("date_vn"), F.col("slot_15m")).isin(parade_date_slots),
        )
        .agg(
            F.count("*").alias("n_moving_segs"),
            F.sum("dist_m").alias("tot_dist_m"),
            F.sum(F.when(F.col("v_ff_kmh").isNull(), F.col("dist_m")).otherwise(0.0)).alias("no_vff_dist_m"),
            F.sum(F.when(F.col("v_ff_kmh").isNotNull() & F.col("is_terminal_cell"), F.col("dist_m")).otherwise(0.0)).alias("term_dist_m"),
            F.sum(F.when(F.col("v_ff_kmh").isNotNull() & (~F.col("is_terminal_cell")), F.col("dist_m")).otherwise(0.0)).alias("in_scope_all_dist_m"),
            F.sum(
                F.when(
                    F.col("v_ff_kmh").isNotNull() & (~F.col("is_terminal_cell")) & (~F.col("is_parade_window")),
                    F.col("dist_m"),
                ).otherwise(0.0)
            ).alias("in_scope_typical_dist_m"),
        )
        .collect()[0]
    )
    rows_in = int(seg_cov_row["n_moving_segs"])
    tot_bkm = float(seg_cov_row["tot_dist_m"]) / 1000.0
    no_vff_bkm = float(seg_cov_row["no_vff_dist_m"]) / 1000.0
    term_bkm = float(seg_cov_row["term_dist_m"]) / 1000.0
    in_scope_all_bkm = float(seg_cov_row["in_scope_all_dist_m"]) / 1000.0
    in_scope_typ_bkm = float(seg_cov_row["in_scope_typical_dist_m"]) / 1000.0
    outside_all_pct = round(100.0 * (tot_bkm - in_scope_all_bkm) / tot_bkm, 4)
    outside_typ_pct = round(100.0 * (tot_bkm - in_scope_typ_bkm) / tot_bkm, 4)
    print(f"  Moving bus-km={tot_bkm:,.2f} | outside scope (no_vff+terminal)={outside_all_pct}% | outside typical (+parade)={outside_typ_pct}%")

    # ------------------------------------------------------------------
    # 3. Build passes on in-scope moving segments (v_ff, NOT terminal, NOT outage)
    # ------------------------------------------------------------------
    print("[S5.1] Building passes & computing 3-way delay (unclamped / pass-clamped / seg-clamped)...")
    ff_nt = ff_df.filter(~F.col("is_terminal_cell")).select("cell_id", "v_ff_kmh", "ff_source")
    seg_in_scope = seg_moving.join(F.broadcast(ff_nt), on="cell_id", how="inner")
    passes_all = _build_passes(seg_in_scope, parade_date_slots, holidays).cache()
    passes_typ = passes_all.filter(~F.col("is_parade_window")).cache()

    def _agg_3way(df) -> Dict[str, Any]:
        r = df.agg(
            F.count("*").alias("n_passes"),
            F.countDistinct("date_vn").alias("n_days"),
            F.sum("pass_dist_m").alias("tot_d"),
            F.sum("pass_dt_sec").alias("tot_t"),
            F.sum("delay_unclamped_sec").alias("d_uncl"),
            F.sum("delay_pass_sec").alias("d_pass"),
            F.sum("delay_seg_clamped_sec").alias("d_seg"),
        ).collect()[0]
        n_p = int(r["n_passes"])
        n_d = int(r["n_days"])
        op_h = float(r["tot_t"] or 0.0) / 3600.0
        uncl_h = float(r["d_uncl"] or 0.0) / 3600.0
        pass_h = float(r["d_pass"] or 0.0) / 3600.0
        seg_h = float(r["d_seg"] or 0.0) / 3600.0
        return {
            "n_passes": n_p,
            "n_days": n_d,
            "bus_km": round(float(r["tot_d"] or 0.0) / 1000.0, 2),
            "operating_bus_hours": round(op_h, 2),
            "delay_unclamped_bus_hours": round(uncl_h, 2),
            "delay_pass_clamped_bus_hours": round(pass_h, 2),
            "delay_seg_clamped_bus_hours": round(seg_h, 2),
            "delay_share_of_operating_hours_pct": round(100.0 * pass_h / op_h, 4) if op_h > 0 else None,
            "pct_inflation_seg_vs_pass": round(100.0 * (seg_h - pass_h) / pass_h, 4) if pass_h > 0 else None,
            "pct_diff_pass_vs_unclamped": round(100.0 * (pass_h - uncl_h) / uncl_h, 4) if uncl_h > 0 else None,
            "avg_operating_bus_hours_per_day": round(op_h / n_d, 2) if n_d > 0 else None,
            "avg_delay_pass_bus_hours_per_day": round(pass_h / n_d, 2) if n_d > 0 else None,
        }

    delay_3way_typ = _agg_3way(passes_typ)
    delay_3way_ref = _agg_3way(passes_all.filter(F.col("date_vn") == F.lit(ref_date)))
    # Also verify reference date WITH terminal cells included (for exact comparison with PLAN S5.1 1,228 / 1,386 / 1,517)
    seg_ref_with_term = (
        seg_moving.filter(F.col("date_vn") == F.lit(ref_date))
        .join(F.broadcast(ff_df.select("cell_id", "v_ff_kmh", "ff_source")), on="cell_id", how="inner")
    )
    delay_3way_ref_with_term = _agg_3way(_build_passes(seg_ref_with_term, parade_date_slots, holidays))
    print(
        f"  Ref date {ref_date} (non-term): unclamped={delay_3way_ref['delay_unclamped_bus_hours']} | "
        f"pass-clamped={delay_3way_ref['delay_pass_clamped_bus_hours']} | "
        f"seg-clamped={delay_3way_ref['delay_seg_clamped_bus_hours']} bus-h (+{delay_3way_ref['pct_inflation_seg_vs_pass']}%)"
    )
    print(
        f"  Ref date {ref_date} (with-term): unclamped={delay_3way_ref_with_term['delay_unclamped_bus_hours']} | "
        f"pass-clamped={delay_3way_ref_with_term['delay_pass_clamped_bus_hours']} | "
        f"seg-clamped={delay_3way_ref_with_term['delay_seg_clamped_bus_hours']} bus-h (+{delay_3way_ref_with_term['pct_inflation_seg_vs_pass']}%)"
    )
    print(
        f"  Typical total: op={delay_3way_typ['operating_bus_hours']:,.2f} bus-h | "
        f"pass-delay={delay_3way_typ['delay_pass_clamped_bus_hours']:,.2f} bus-h "
        f"({delay_3way_typ['delay_share_of_operating_hours_pct']}%)"
    )

    # Gate: delay < operating bus-hours and > 0
    gate_pass = (
        0.0 < delay_3way_typ["delay_pass_clamped_bus_hours"] < delay_3way_typ["operating_bus_hours"]
        and delay_3way_typ["delay_share_of_operating_hours_pct"] < 50.0
    )

    # ------------------------------------------------------------------
    # 4. Day-type & weekday hourly delay profiles
    # ------------------------------------------------------------------
    day_type_summary = {}
    for g in ["weekday", "weekend", "holiday"]:
        day_type_summary[g] = _agg_3way(passes_typ.filter(F.col("day_group") == F.lit(g)))

    hr_rows = (
        passes_typ.filter((F.col("day_group") == F.lit("weekday")) & F.col("hour_vn").between(5, 22))
        .groupBy("hour_vn")
        .agg(
            F.count("*").alias("n_passes"),
            F.sum("delay_pass_sec").alias("d_sec"),
            F.sum("pass_dt_sec").alias("op_sec"),
        )
        .orderBy("hour_vn")
        .collect()
    )
    delay_by_hour_wk = [
        {
            "hour_vn": int(r["hour_vn"]),
            "n_passes": int(r["n_passes"]),
            "total_delay_bus_hours": round(float(r["d_sec"]) / 3600.0, 2),
            "delay_per_pass_sec": round(float(r["d_sec"]) / int(r["n_passes"]), 3),
            "delay_share_of_operating_hours_pct": round(100.0 * float(r["d_sec"]) / float(r["op_sec"]), 4),
        }
        for r in hr_rows
    ]

    # ------------------------------------------------------------------
    # 5. Peak-hour reliability P50/P10 of v_sm (= P90/P50 travel time) + P90/P50 speed upper-tail
    # ------------------------------------------------------------------
    print("[S5.1b] Computing peak-hour reliability (P50/P10 of v_sm = P90/P50 travel time) per cell...")
    cs_peak = (
        spark.read.parquet(str(cs_dir))
        .filter(
            (~F.col("is_outage_slot"))
            & (F.col("total_dist_m") >= F.lit(min_dist_m))
            & (F.col("day_type") == F.lit("weekday"))
            & F.col("hour_vn").isin([7, 8, 17, 18])
            & (~F.concat_ws("|", F.col("date_vn"), F.col("slot_15m")).isin(parade_date_slots))
        )
        .groupBy("cell_id")
        .agg(
            F.expr("percentile(v_sm_kmh, 0.10)").alias("p10_v"),
            F.expr("percentile(v_sm_kmh, 0.50)").alias("p50_v"),
            F.expr("percentile(v_sm_kmh, 0.90)").alias("p90_v"),
        )
        .collect()
    )
    p50_p10_map: Dict[str, float] = {}
    p90_p50_map: Dict[str, float] = {}
    for r in cs_peak:
        cid = str(r["cell_id"])
        if r["p10_v"] and float(r["p10_v"]) > 0 and r["p50_v"] is not None:
            p50_p10_map[cid] = round(float(r["p50_v"]) / float(r["p10_v"]), 4)
        if r["p50_v"] and float(r["p50_v"]) > 0 and r["p90_v"] is not None:
            p90_p50_map[cid] = round(float(r["p90_v"]) / float(r["p50_v"]), 4)

    # ------------------------------------------------------------------
    # 6. Per-cell aggregation (typical) + Top-50 rankings (all & primary_ff)
    # ------------------------------------------------------------------
    print("[S5.1] Aggregating per-cell delay & building Top-50 rankings...")
    cell_rows = (
        passes_typ.groupBy("cell_id", "v_ff_kmh", "ff_source")
        .agg(
            F.count("*").alias("n_passes"),
            F.sum("pass_dist_m").alias("tot_d"),
            F.sum("pass_dt_sec").alias("tot_t"),
            F.sum("delay_pass_sec").alias("d_pass"),
            F.sum("delay_unclamped_sec").alias("d_uncl"),
        )
        .collect()
    )
    all_cells: List[Dict[str, Any]] = []
    for r in cell_rows:
        cid = str(r["cell_id"])
        n_p = int(r["n_passes"])
        d_h = float(r["d_pass"]) / 3600.0
        op_h = float(r["tot_t"]) / 3600.0
        d_per_pass = float(r["d_pass"]) / n_p if n_p > 0 else 0.0
        road, suburb = cell_name_map.get(cid, ("", ""))
        eligible = n_p >= min_rank_passes
        all_cells.append({
            "cell_id": cid,
            "ff_source": str(r["ff_source"]),
            "v_ff_kmh": round(float(r["v_ff_kmh"]), 3),
            "rank_eligible": str(eligible).lower(),
            "n_passes": n_p,
            "bus_km": round(float(r["tot_d"]) / 1000.0, 2),
            "operating_bus_hours": round(op_h, 2),
            "total_delay_bus_hours": round(d_h, 3),
            "delay_unclamped_bus_hours": round(float(r["d_uncl"]) / 3600.0, 3),
            "delay_per_pass_sec": round(d_per_pass, 3),
            "delay_share_pct": round(100.0 * d_h / op_h, 2) if op_h > 0 else 0.0,
            "peak_p50_p10_v_sm": p50_p10_map.get(cid, ""),
            "peak_p90_p50_v_sm_upper_tail": p90_p50_map.get(cid, ""),
            "road": road,
            "suburb": suburb,
        })

    all_cells.sort(key=lambda x: -x["total_delay_bus_hours"])
    with (rq3_dir / "cell_delay_all.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(all_cells[0].keys()))
        w.writeheader()
        w.writerows(all_cells)

    eligible_cells = [c for c in all_cells if c["rank_eligible"] == "true"]
    eligible_prim = [c for c in eligible_cells if c["ff_source"] == "free_flow_hours"]

    def _write_top50(rows: List[Dict[str, Any]], sort_key: str, filename: str) -> List[Dict[str, Any]]:
        ordered = sorted(rows, key=lambda x: (-x[sort_key], -x["n_passes"]))[:50]
        out = []
        for idx, item in enumerate(ordered, start=1):
            rec = {"rank": idx, "n": item["n_passes"]}
            rec.update(item)
            out.append(rec)
        with (rq3_dir / filename).open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(out[0].keys()))
            w.writeheader()
            w.writerows(out)
        return out

    t50_tot = _write_top50(eligible_cells, "total_delay_bus_hours", "top50_by_total_delay.csv")
    t50_tot_p = _write_top50(eligible_prim, "total_delay_bus_hours", "top50_by_total_delay_primary_ff.csv")
    t50_pp = _write_top50(eligible_cells, "delay_per_pass_sec", "top50_by_delay_per_pass.csv")
    t50_pp_p = _write_top50(eligible_prim, "delay_per_pass_sec", "top50_by_delay_per_pass_primary_ff.csv")

    prim_ff_sens = {
        "eligible_cells_all": len(eligible_cells),
        "eligible_cells_primary_ff": len(eligible_prim),
        "total_delay_top20_jaccard_all_vs_primary_ff": _jaccard(
            {x["cell_id"] for x in t50_tot[:20]}, {x["cell_id"] for x in t50_tot_p[:20]}
        ),
        "total_delay_top50_jaccard_all_vs_primary_ff": _jaccard(
            {x["cell_id"] for x in t50_tot}, {x["cell_id"] for x in t50_tot_p}
        ),
        "total_delay_fallback_in_top20": sum(1 for x in t50_tot[:20] if x["ff_source"] != "free_flow_hours"),
        "delay_per_pass_top20_jaccard_all_vs_primary_ff": _jaccard(
            {x["cell_id"] for x in t50_pp[:20]}, {x["cell_id"] for x in t50_pp_p[:20]}
        ),
        "delay_per_pass_top50_jaccard_all_vs_primary_ff": _jaccard(
            {x["cell_id"] for x in t50_pp}, {x["cell_id"] for x in t50_pp_p}
        ),
        "delay_per_pass_fallback_in_top20": sum(1 for x in t50_pp[:20] if x["ff_source"] != "free_flow_hours"),
    }

    # Sanity bounds on eligible cells (Lesson 25)
    p50_p10_vals = [float(c["peak_p50_p10_v_sm"]) for c in eligible_cells if c["peak_p50_p10_v_sm"] != ""]
    p90_vals = [float(c["peak_p90_p50_v_sm_upper_tail"]) for c in eligible_cells if c["peak_p90_p50_v_sm_upper_tail"] != ""]
    sanity_bounds = {
        "eligible_n_passes_min": min(c["n_passes"] for c in eligible_cells),
        "eligible_n_passes_max": max(c["n_passes"] for c in eligible_cells),
        "eligible_total_delay_bus_hours_min": min(c["total_delay_bus_hours"] for c in eligible_cells),
        "eligible_total_delay_bus_hours_max": max(c["total_delay_bus_hours"] for c in eligible_cells),
        "eligible_delay_per_pass_sec_min": min(c["delay_per_pass_sec"] for c in eligible_cells),
        "eligible_delay_per_pass_sec_max": max(c["delay_per_pass_sec"] for c in eligible_cells),
        "eligible_peak_p50_p10_travel_time_ratio_min": min(p50_p10_vals) if p50_p10_vals else None,
        "eligible_peak_p50_p10_travel_time_ratio_max": max(p50_p10_vals) if p50_p10_vals else None,
        "eligible_peak_p90_p50_speed_upper_tail_min": min(p90_vals) if p90_vals else None,
        "eligible_peak_p90_p50_speed_upper_tail_max": max(p90_vals) if p90_vals else None,
    }

    # ------------------------------------------------------------------
    # 7. Weekly stability (typical weekdays grouped by ISO week)
    # ------------------------------------------------------------------
    print("[S5.1] Computing weekly stability (Spearman & Jaccard top-20 across weekday ISO weeks)...")
    iso_week_expr = F.concat(
        F.year(F.to_date("date_vn")), F.lit("-W"), F.lpad(F.weekofyear(F.to_date("date_vn")), 2, "0")
    )
    wk_rows = (
        passes_typ.filter(F.col("day_group") == F.lit("weekday"))
        .withColumn("iso_week", iso_week_expr)
        .groupBy("iso_week", "cell_id")
        .agg(
            F.count("*").alias("n_p"),
            F.sum("delay_pass_sec").alias("d_sec"),
        )
        .collect()
    )
    elig_set = {c["cell_id"] for c in eligible_cells}
    by_week: Dict[str, Dict[str, Tuple[int, float, float]]] = {}
    for r in wk_rows:
        cid = str(r["cell_id"])
        if cid not in elig_set:
            continue
        wk = str(r["iso_week"])
        n_p = int(r["n_p"])
        d_h = float(r["d_sec"]) / 3600.0
        d_pp = float(r["d_sec"]) / n_p if n_p > 0 else 0.0
        by_week.setdefault(wk, {})[cid] = (n_p, d_h, d_pp)

    # Keep weeks with >= 3 weekdays (check distinct weekday count per week)
    wk_day_counts = {
        str(r["iso_week"]): int(r["n_d"])
        for r in passes_typ.filter(F.col("day_group") == F.lit("weekday"))
        .withColumn("iso_week", iso_week_expr)
        .groupBy("iso_week")
        .agg(F.countDistinct("date_vn").alias("n_d"))
        .collect()
    }
    valid_weeks = sorted(w for w, cnt in wk_day_counts.items() if cnt >= 3)
    sp_passes_list, sp_tot_list, sp_pp_list, jac_tot_list, jac_pp_list = [], [], [], [], []
    for w1, w2 in combinations(valid_weeks, 2):
        common = sorted(set(by_week[w1].keys()) & set(by_week[w2].keys()))
        if len(common) < 20:
            continue
        sp_passes_list.append(_spearman_corr([float(by_week[w1][c][0]) for c in common], [float(by_week[w2][c][0]) for c in common]))
        sp_tot_list.append(_spearman_corr([by_week[w1][c][1] for c in common], [by_week[w2][c][1] for c in common]))
        sp_pp_list.append(_spearman_corr([by_week[w1][c][2] for c in common], [by_week[w2][c][2] for c in common]))
        top20_w1_tot = {c for c, _ in sorted(by_week[w1].items(), key=lambda kv: -kv[1][1])[:20]}
        top20_w2_tot = {c for c, _ in sorted(by_week[w2].items(), key=lambda kv: -kv[1][1])[:20]}
        top20_w1_pp = {c for c, _ in sorted(by_week[w1].items(), key=lambda kv: -kv[1][2])[:20]}
        top20_w2_pp = {c for c, _ in sorted(by_week[w2].items(), key=lambda kv: -kv[1][2])[:20]}
        jac_tot_list.append(_jaccard(top20_w1_tot, top20_w2_tot))
        jac_pp_list.append(_jaccard(top20_w1_pp, top20_w2_pp))

    def _stats(vals: List[float]) -> Dict[str, Any]:
        return {
            "n_pairs": len(vals),
            "mean": round(sum(vals) / len(vals), 4) if vals else None,
            "min": round(min(vals), 4) if vals else None,
            "max": round(max(vals), 4) if vals else None,
        }

    weekly_stability = {
        "interpretation_note": (
            "spearman_n_passes measures bus-volume stability across weeks; "
            "spearman_delay_per_pass is the true stability evidence for congestion severity "
            "(spearman_total_delay conflates volume and severity)."
        ),
        "weeks_evaluated_ge_3_weekdays": valid_weeks,
        "weekday_counts_per_week": {w: wk_day_counts[w] for w in valid_weeks},
        "spearman_n_passes_baseline": _stats(sp_passes_list),
        "spearman_total_delay": _stats(sp_tot_list),
        "spearman_delay_per_pass": _stats(sp_pp_list),
        "jaccard_top20_total_delay": _stats(jac_tot_list),
        "jaccard_top20_delay_per_pass": _stats(jac_pp_list),
    }

    # ------------------------------------------------------------------
    # 7b. Diversion-regime sensitivity (exclude polygon_diversion_regime from polygon & ring_1km)
    # ------------------------------------------------------------------
    print("[S5.1b] Computing RQ3 diversion-regime sensitivity (excl. 18-30/04 from polygon & ring_1km)...")
    sp_cfg = cfg["spatial"]
    lat_min, lng_min, step = float(sp_cfg["lat_min"]), float(sp_cfg["lng_min"]), float(sp_cfg["grid_deg_step"])
    polygon = cal["parade_closure_polygon_wgs84"]
    ring_km = float(th["rq4_ring_km"])
    reg_cfg = cal["polygon_diversion_regime"]
    reg_start, reg_end = str(reg_cfg["start"]), str(reg_cfg["end"])

    poly_ring_cells = [
        c["cell_id"]
        for c in all_cells
        if _dist_point_to_polygon_km(*_cell_center(c["cell_id"], lat_min, lng_min, step)[::-1], polygon) <= ring_km
    ]
    passes_no_reg = passes_typ.filter(
        ~(F.col("date_vn").between(reg_start, reg_end) & F.col("cell_id").isin(poly_ring_cells))
    )
    nr_3way = _agg_3way(passes_no_reg)
    nr_cells = (
        passes_no_reg.groupBy("cell_id")
        .agg(F.count("*").alias("n_p"), F.sum("delay_pass_sec").alias("d_s"))
        .filter(F.col("n_p") >= F.lit(min_rank_passes))
        .collect()
    )
    nr_top20_tot = {str(r["cell_id"]) for r in sorted(nr_cells, key=lambda x: -float(x["d_s"]))[:20]}
    nr_top20_pp = {str(r["cell_id"]) for r in sorted(nr_cells, key=lambda x: -float(x["d_s"]) / int(x["n_p"]))[:20]}
    diversion_regime_sensitivity = {
        "regime_dates_excluded_from_polygon_and_ring_1km": [reg_start, reg_end],
        "polygon_and_ring_1km_cell_count": len(poly_ring_cells),
        "baseline_delay_pass_bus_hours": delay_3way_typ["delay_pass_clamped_bus_hours"],
        "excl_regime_delay_pass_bus_hours": nr_3way["delay_pass_clamped_bus_hours"],
        "delta_delay_pass_bus_hours": round(
            nr_3way["delay_pass_clamped_bus_hours"] - delay_3way_typ["delay_pass_clamped_bus_hours"], 2
        ),
        "delta_delay_pass_pct": round(
            100.0
            * (nr_3way["delay_pass_clamped_bus_hours"] - delay_3way_typ["delay_pass_clamped_bus_hours"])
            / delay_3way_typ["delay_pass_clamped_bus_hours"],
            4,
        ),
        "baseline_delay_share_pct": delay_3way_typ["delay_share_of_operating_hours_pct"],
        "excl_regime_delay_share_pct": nr_3way["delay_share_of_operating_hours_pct"],
        "delta_delay_share_pp": round(
            nr_3way["delay_share_of_operating_hours_pct"] - delay_3way_typ["delay_share_of_operating_hours_pct"], 4
        ),
        "jaccard_top20_total_delay": _jaccard({x["cell_id"] for x in t50_tot[:20]}, nr_top20_tot),
        "jaccard_top20_delay_per_pass": _jaccard({x["cell_id"] for x in t50_pp[:20]}, nr_top20_pp),
    }

    # ------------------------------------------------------------------
    # 8. Dwell filter sensitivity (moving+dwell vs moving-only, non-layover, non-terminal, typical)
    # ------------------------------------------------------------------
    print("[S5.1] Computing dwell filter sensitivity (with_dwell vs moving_only)...")
    seg_with_dwell = seg_no_out.filter(~F.col("is_layover")).join(F.broadcast(ff_nt), on="cell_id", how="inner")
    passes_wd = _build_passes(seg_with_dwell, parade_date_slots, holidays).filter(~F.col("is_parade_window"))
    wd_tot_row = passes_wd.agg(
        F.count("*").alias("n_p"),
        F.sum("pass_dt_sec").alias("op_s"),
        F.sum("delay_pass_sec").alias("d_s"),
    ).collect()[0]
    wd_cell_rows = (
        passes_wd.groupBy("cell_id")
        .agg(F.count("*").alias("n_p"), F.sum("delay_pass_sec").alias("d_s"))
        .filter(F.col("n_p") >= F.lit(min_rank_passes))
        .collect()
    )
    wd_top20_tot = {str(r["cell_id"]) for r in sorted(wd_cell_rows, key=lambda x: -float(x["d_s"]))[:20]}
    wd_top20_pp = {str(r["cell_id"]) for r in sorted(wd_cell_rows, key=lambda x: -float(x["d_s"]) / int(x["n_p"]))[:20]}
    wd_delay_h = round(float(wd_tot_row["d_s"]) / 3600.0, 2)
    mov_delay_h = delay_3way_typ["delay_pass_clamped_bus_hours"]
    dwell_sensitivity = {
        "moving_only_delay_bus_hours": mov_delay_h,
        "with_dwell_delay_bus_hours": wd_delay_h,
        "delta_with_dwell_minus_moving_bus_hours": round(wd_delay_h - mov_delay_h, 2),
        "pct_increase_with_dwell": round(100.0 * (wd_delay_h - mov_delay_h) / mov_delay_h, 2) if mov_delay_h > 0 else None,
        "jaccard_top20_total_delay_moving_vs_with_dwell": _jaccard({x["cell_id"] for x in t50_tot[:20]}, wd_top20_tot),
        "jaccard_top20_delay_per_pass_moving_vs_with_dwell": _jaccard({x["cell_id"] for x in t50_pp[:20]}, wd_top20_pp),
    }

    passes_typ.unpersist()
    passes_all.unpersist()
    ff_df.unpersist()
    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    summary_data = {
        "scope": (
            f"moving segments (NOT is_dwell_seg, NOT is_layover), NOT is_outage_slot, "
            f"non-terminal cells with v_ff, typical excludes parade_closure_events; "
            f"ranking requires n_passes >= {min_rank_passes}"
        ),
        "scope_bus_km_coverage": {
            "total_moving_non_outage_bus_km": round(tot_bkm, 2),
            "no_vff_bus_km": round(no_vff_bkm, 2),
            "no_vff_bus_km_pct": round(100.0 * no_vff_bkm / tot_bkm, 4),
            "terminal_cell_bus_km": round(term_bkm, 2),
            "terminal_cell_bus_km_pct": round(100.0 * term_bkm / tot_bkm, 4),
            "in_scope_all_days_bus_km": round(in_scope_all_bkm, 2),
            "pct_bus_km_outside_scope_all_days": outside_all_pct,
            "in_scope_typical_bus_km": round(in_scope_typ_bkm, 2),
            "pct_bus_km_outside_typical_scope": outside_typ_pct,
        },
        "delay_3way_typical_all_days": delay_3way_typ,
        "delay_3way_reference_date": {
            "date": ref_date,
            "metrics_non_terminal": delay_3way_ref,
            "metrics_with_terminal_cells": delay_3way_ref_with_term,
        },
        "gate_delay_vs_operating_bus_hours": {
            "operating_bus_hours": delay_3way_typ["operating_bus_hours"],
            "delay_pass_clamped_bus_hours": delay_3way_typ["delay_pass_clamped_bus_hours"],
            "delay_share_of_operating_hours_pct": delay_3way_typ["delay_share_of_operating_hours_pct"],
            "avg_operating_bus_hours_per_day": delay_3way_typ["avg_operating_bus_hours_per_day"],
            "avg_delay_pass_bus_hours_per_day": delay_3way_typ["avg_delay_pass_bus_hours_per_day"],
            "pass": gate_pass,
        },
        "delay_by_day_type_typical": day_type_summary,
        "delay_by_hour_weekday_typical": delay_by_hour_wk,
        "weekly_stability": weekly_stability,
        "diversion_regime_sensitivity": diversion_regime_sensitivity,
        "dwell_filter_sensitivity": dwell_sensitivity,
        "primary_ff_ranking_sensitivity": prim_ff_sens,
        "reliability_metric_note": (
            "peak_p50_p10_v_sm = P50(v_sm)/P10(v_sm) equals P90/P50 of cell travel time "
            "(downside slow-tail unpredictability); peak_p90_p50_v_sm_upper_tail is retained for reference only."
        ),
        "sanity_bounds_eligible_cells": sanity_bounds,
        "total_runtime_s": total_runtime_s,
    }
    write_result(
        "rq3_summary.json",
        summary_data,
        script="pipelines/batch/06_rq3_hotspots.py",
        input_ref="data/lake/segments + data/lake/baselines/free_flow + data/lake/cell_slot",
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters=f"moving segments, NOT outage, NOT terminal, min_rank_passes={min_rank_passes}",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
        subdir="rq3",
        git_sha=run_git_sha,
    )

    print(f"[S5.1] DONE in {total_runtime_s}s | gate_pass={gate_pass} | eligible={len(eligible_cells)}")


if __name__ == "__main__":
    main()
