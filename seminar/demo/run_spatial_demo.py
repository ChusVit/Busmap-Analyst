"""
Track S — SS.2a Spatial Indexing & Distributed Geospatial Demo
(`seminar/demo/run_spatial_demo.py`).

Standalone seminar benchmark (does NOT modify any mini-project pipeline):
  (i)  Normal weekday `2025-04-01` (verified: non-holiday, non-event, outside
       18-30/04 regime, 0 outage slots): compares Square Grid `0.0025 deg`
       against Uber H3 (res 8 and res 9) on active cells, geodesic cell area
       min/median/max (km^2), neighbor geometry, 15-min cell-slot >= 2 buses
       coverage, and ping-to-cell assignment runtime (mean of 3 runs).
  (ii) Event day `2025-04-27` (Parade Rehearsal, 03:00-13:00 ICT closure,
       0 outage slots): spatial join of all pings against District 1 Parade
       Polygon (`calendar.parade_closure_polygon_wgs84`) comparing:
         - Sequential per-point scan (no index)
         - Shapely STRtree (R-Tree local index)
         - Uber H3 Res 9 polyfill-only (reports exact boundary discrepancy)
         - Uber H3 Res 9 polyfill + boundary refine (exact)
         - Apache Sedona 1.9.1 on Spark 3.5.3 local (exact, R-Tree spatial index)
       All exact methods are asserted to produce the EXACT same inside count.
  (iii) Generates `seminar/figures/q1_square_vs_h3_grid.png` comparing Square
       `0.0025 deg` vs H3 Res 9 coverage over the District 1 Parade Polygon.

Writes all metrics + machine specs to `results/seminar/ss2a_spatial_benchmark.json`
with standard `_meta` provenance via `pipelines.common.results.write_result`.
"""
from __future__ import annotations

import csv
import math
import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

import h3
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch, Polygon as MplPolygon
import numpy as np
import pyarrow.parquet as pq
import shapely
from shapely.geometry import Point, Polygon, box
from shapely.prepared import prep
from shapely.strtree import STRtree

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import write_result

N_RUNS = 3
SEDONA_JAR = "org.apache.sedona:sedona-spark-shaded-3.5_2.12:1.9.1"
EARTH_RADIUS_KM = 6371.0088


def _machine_specs() -> Dict[str, Any]:
    cpu = platform.processor() or "unknown"
    ram_gb = None
    try:
        cpu = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
    except Exception:
        pass
    try:
        mem_bytes = int(subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True).strip())
        ram_gb = round(mem_bytes / (1024 ** 3), 1)
    except Exception:
        pass
    return {
        "os": f"{platform.system()} {platform.mac_ver()[0] or platform.release()} ({platform.machine()})",
        "cpu": cpu,
        "logical_cores": os.cpu_count(),
        "ram_gb": ram_gb,
        "python": platform.python_version(),
        "libraries": {
            "h3": h3.__version__,
            "shapely": shapely.__version__,
            "pyspark": "3.5.3",
            "apache_sedona_python": "1.9.1",
            "apache_sedona_jar": SEDONA_JAR,
        },
        "n_timing_runs": N_RUNS,
    }


def _square_cell_area_km2(lat_idx: int, lat_min: float, step: float) -> float:
    """Exact spherical surface area (km^2) of a WGS84 lat/lng grid cell."""
    lat1 = math.radians(lat_min + lat_idx * step)
    lat2 = math.radians(lat_min + (lat_idx + 1) * step)
    dlng = math.radians(step)
    return (EARTH_RADIUS_KM ** 2) * dlng * abs(math.sin(lat2) - math.sin(lat1))


def _summarize_times(times: List[float]) -> Dict[str, Any]:
    return {
        "runs_s": [round(t, 4) for t in times],
        "mean_s": round(statistics.mean(times), 4),
        "std_s": round(statistics.stdev(times), 4) if len(times) > 1 else 0.0,
        "min_s": round(min(times), 4),
        "max_s": round(max(times), 4),
    }


def _slot_coverage_ge2(cell_ids: np.ndarray, slots: np.ndarray, vehicles: np.ndarray) -> Dict[str, Any]:
    """Compute % of (cell, slot_15m) pairs with >= 2 distinct buses."""
    # Pack (cell, slot, vehicle) via pandas for fast exact nunique
    import pandas as pd
    df = pd.DataFrame({"cell": cell_ids, "slot": slots, "veh": vehicles})
    g = df.groupby(["cell", "slot"], sort=False)["veh"].nunique()
    total = int(len(g))
    ge2 = int((g >= 2).sum())
    return {
        "total_cell_slots": total,
        "cell_slots_ge_2_buses": ge2,
        "pct_ge_2_buses": round(100.0 * ge2 / max(1, total), 2),
    }


def _load_outage_counts() -> Dict[str, int]:
    counts: Dict[str, int] = {}
    with (REPO_ROOT / "results" / "01_outage_slots.csv").open("r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            counts[r["date_vn"]] = counts.get(r["date_vn"], 0) + 1
    return counts


def run_part_i_normal_day(cfg: Dict[str, Any], outage_counts: Dict[str, int]) -> Dict[str, Any]:
    day = "2025-04-01"
    holidays = {h["date"] for h in cfg["calendar"]["public_holidays"]}
    parade_days = {e["date"] for e in cfg["calendar"]["parade_closure_events"]}
    reg_start = cfg["calendar"]["polygon_diversion_regime"]["start"]
    reg_end = cfg["calendar"]["polygon_diversion_regime"]["end"]
    in_regime = reg_start <= day <= reg_end
    outage_slots = outage_counts.get(day, 0)
    assert day not in holidays and day not in parade_days and not in_regime and outage_slots == 0

    tbl = pq.read_table(
        REPO_ROOT / cfg["paths"]["lake_pings"] / f"date_vn={day}",
        columns=["lat", "lng", "vehicle", "slot_15m"],
    )
    lats = tbl["lat"].to_numpy(zero_copy_only=False).astype(np.float64)
    lngs = tbl["lng"].to_numpy(zero_copy_only=False).astype(np.float64)
    vehs = tbl["vehicle"].to_numpy(zero_copy_only=False)
    slots = tbl["slot_15m"].to_numpy(zero_copy_only=False)
    n_pings = len(lats)

    lat_min = float(cfg["spatial"]["lat_min"])
    lng_min = float(cfg["spatial"]["lng_min"])
    step = float(cfg["spatial"]["grid_deg_step"])

    # 1) Square Grid 0.0025 deg
    sq_times: List[float] = []
    sq_ids = None
    for _ in range(N_RUNS):
        t0 = time.perf_counter()
        li = np.floor((lats - lat_min) / step).astype(np.int64)
        gi = np.floor((lngs - lng_min) / step).astype(np.int64)
        sq_ids = li * 1_000_000 + gi
        sq_times.append(time.perf_counter() - t0)

    uniq_sq = np.unique(sq_ids)
    uniq_li = uniq_sq // 1_000_000
    sq_areas = [_square_cell_area_km2(int(idx), lat_min, step) for idx in uniq_li]
    sq_cov = _slot_coverage_ge2(sq_ids, slots, vehs)

    # 2) Uber H3 Res 8 and Res 9
    lat_list = lats.tolist()
    lng_list = lngs.tolist()
    h3_results: Dict[str, Any] = {}
    for res in (8, 9):
        times: List[float] = []
        cell_list: List[str] = []
        latlng_to_cell = h3.latlng_to_cell
        for _ in range(N_RUNS):
            t0 = time.perf_counter()
            cell_list = [latlng_to_cell(la, ln, res) for la, ln in zip(lat_list, lng_list)]
            times.append(time.perf_counter() - t0)
        uniq_cells = sorted(set(cell_list))
        areas = [h3.cell_area(c, unit="km^2") for c in uniq_cells]
        cov = _slot_coverage_ge2(np.array(cell_list, dtype=object), slots, vehs)
        h3_results[f"h3_res{res}"] = {
            "resolution": res,
            "n_active_cells": len(uniq_cells),
            "area_km2": {
                "min": round(min(areas), 6),
                "median": round(statistics.median(areas), 6),
                "max": round(max(areas), 6),
                "max_to_min_ratio": round(max(areas) / min(areas), 4),
            },
            "neighbors": {
                "count": 6,
                "geometry_note": "6 edge-adjacent hexagonal neighbors at uniform center-to-center distance",
            },
            "cell_slot_15m_coverage": cov,
            "assign_runtime": _summarize_times(times),
            "throughput_pings_per_sec": round(n_pings / statistics.mean(times), 1),
        }

    sq_med_area = statistics.median(sq_areas)
    closest_res = min(
        (8, 9),
        key=lambda r: abs(h3_results[f"h3_res{r}"]["area_km2"]["median"] - sq_med_area),
    )

    return {
        "date_vn": day,
        "day_classification": "normal_weekday_clean",
        "verification_evidence": {
            "is_public_holiday": False,
            "is_parade_event": False,
            "in_diversion_regime_18_30_apr": False,
            "outage_slots": outage_slots,
            "n_pings": n_pings,
        },
        "closest_h3_resolution_by_area": closest_res,
        "schemes": {
            "square_0025deg": {
                "grid_deg_step": step,
                "n_active_cells": int(len(uniq_sq)),
                "area_km2": {
                    "min": round(min(sq_areas), 6),
                    "median": round(sq_med_area, 6),
                    "max": round(max(sq_areas), 6),
                    "max_to_min_ratio": round(max(sq_areas) / min(sq_areas), 4),
                },
                "neighbors": {
                    "count_4_conn": 4,
                    "count_8_conn": 8,
                    "geometry_note": "4 edge neighbors at distance d + 4 diagonal neighbors at sqrt(2)*d",
                },
                "cell_slot_15m_coverage": sq_cov,
                "assign_runtime": _summarize_times(sq_times),
                "throughput_pings_per_sec": round(n_pings / statistics.mean(sq_times), 1),
            },
            **h3_results,
        },
    }


def run_part_ii_event_spatial_join(cfg: Dict[str, Any], outage_counts: Dict[str, int]) -> Dict[str, Any]:
    day = "2025-04-27"
    poly_coords = cfg["calendar"]["parade_closure_polygon_wgs84"]  # list of [lng, lat]
    poly = Polygon(poly_coords)
    poly_prep = prep(poly)
    poly_wkt = poly.wkt
    outage_slots = outage_counts.get(day, 0)

    pings_path = REPO_ROOT / cfg["paths"]["lake_pings"] / f"date_vn={day}"
    tbl = pq.read_table(pings_path, columns=["lat", "lng"])
    lats = tbl["lat"].to_numpy(zero_copy_only=False).astype(np.float64)
    lngs = tbl["lng"].to_numpy(zero_copy_only=False).astype(np.float64)
    n_pings = len(lats)
    lat_list = lats.tolist()
    lng_list = lngs.tolist()

    # 1) Sequential per-point scan (Python loop, no spatial index)
    seq_times: List[float] = []
    seq_inside = 0
    for _ in range(N_RUNS):
        t0 = time.perf_counter()
        cnt = 0
        for ln, la in zip(lng_list, lat_list):
            if poly_prep.contains(Point(ln, la)):
                cnt += 1
        seq_times.append(time.perf_counter() - t0)
        seq_inside = cnt

    # 2) Shapely vectorized contains_xy (no spatial index, C-loop reference)
    vec_times: List[float] = []
    vec_inside = 0
    for _ in range(N_RUNS):
        t0 = time.perf_counter()
        mask = shapely.contains_xy(poly, lngs, lats)
        vec_inside = int(mask.sum())
        vec_times.append(time.perf_counter() - t0)
    assert vec_inside == seq_inside, f"Mismatch seq={seq_inside} vs vec={vec_inside}"

    # 3) Shapely STRtree (local R-Tree index: bbox pre-filter + exact refine)
    # Build points once, measure index build + query separately and total
    pts = shapely.points(lngs, lats)
    str_build_times: List[float] = []
    str_query_times: List[float] = []
    str_total_times: List[float] = []
    str_inside = 0
    for _ in range(N_RUNS):
        t0 = time.perf_counter()
        tree = STRtree(pts)
        t1 = time.perf_counter()
        idx = tree.query(poly, predicate="contains")
        t2 = time.perf_counter()
        str_inside = int(len(idx))
        str_build_times.append(t1 - t0)
        str_query_times.append(t2 - t1)
        str_total_times.append(t2 - t0)
    assert str_inside == seq_inside, f"Mismatch seq={seq_inside} vs strtree={str_inside}"

    # 4) Uber H3 Res 9 Polyfill-only vs Polyfill + Exact Boundary Refine
    # H3 v4 LatLngPoly expects (lat, lng) tuples
    outer_latlng = [(pt[1], pt[0]) for pt in poly_coords]
    h3_poly = h3.LatLngPoly(outer_latlng)
    polyfill_cells = set(h3.polygon_to_cells(h3_poly, 9))

    # Classify cells into strictly-interior vs boundary-crossing (1-ring around polyfill)
    candidate_cells = set(polyfill_cells)
    for c in list(polyfill_cells):
        candidate_cells.update(h3.grid_disk(c, 1))

    interior_cells = set()
    boundary_cells = set()
    for c in candidate_cells:
        # h3.cell_to_boundary returns list of (lat, lng); convert to (lng, lat) for Shapely
        hex_geom = Polygon([(ln, la) for la, ln in h3.cell_to_boundary(c)])
        if poly.contains(hex_geom):
            interior_cells.add(c)
        elif poly.intersects(hex_geom):
            boundary_cells.add(c)

    # Pre-assign H3 cells once (representing indexed table with h3_res9 column)
    ping_h3 = [h3.latlng_to_cell(la, ln, 9) for la, ln in zip(lat_list, lng_list)]

    # 4a) H3 polyfill-only (no boundary refine -> fast, approximate at boundary)
    h3_approx_times: List[float] = []
    h3_approx_inside = 0
    for _ in range(N_RUNS):
        t0 = time.perf_counter()
        cnt = sum(1 for c in ping_h3 if c in polyfill_cells)
        h3_approx_times.append(time.perf_counter() - t0)
        h3_approx_inside = cnt

    # Compute exact FP and FN of polyfill-only vs ground truth
    gt_mask = shapely.contains_xy(poly, lngs, lats)
    h3_approx_mask = np.array([c in polyfill_cells for c in ping_h3], dtype=bool)
    fp = int((h3_approx_mask & ~gt_mask).sum())
    fn = int((~h3_approx_mask & gt_mask).sum())

    # 4b) H3 Res 9 interior-accept + boundary-cell exact refine (100% exact)
    h3_exact_times: List[float] = []
    h3_exact_inside = 0
    for _ in range(N_RUNS):
        t0 = time.perf_counter()
        cnt = 0
        for c, ln, la in zip(ping_h3, lng_list, lat_list):
            if c in interior_cells:
                cnt += 1
            elif c in boundary_cells and poly_prep.contains(Point(ln, la)):
                cnt += 1
        h3_exact_times.append(time.perf_counter() - t0)
        h3_exact_inside = cnt
    assert h3_exact_inside == seq_inside, f"Mismatch seq={seq_inside} vs h3_exact={h3_exact_inside}"

    # 5) REAL Apache Sedona 1.9.1 on Spark 3.5.3 local (R-Tree spatial index)
    from pyspark.sql import functions as F
    from sedona.spark import SedonaContext

    sedona_cfg = (
        SedonaContext.builder()
        .appName("CO5135-Seminar-SS2a-Sedona")
        .master("local[8]")
        .config("spark.driver.memory", "6g")
        .config("spark.jars.packages", SEDONA_JAR)
        .getOrCreate()
    )
    sedona = SedonaContext.create(sedona_cfg)
    sedona.conf.set("sedona.global.index", "true")
    sedona.conf.set("sedona.global.indextype", "rtree")
    sedona.conf.set("sedona.join.gridtype", "kdbtree")
    sedona.sparkContext.setLogLevel("ERROR")

    df_pings = sedona.read.parquet(str(pings_path)).selectExpr("ST_Point(lng, lat) AS geom").cache()
    df_pings.count()  # materialize in memory for fair query benchmark
    df_poly = sedona.sql(f"SELECT ST_GeomFromText('{poly_wkt}') AS poly_geom").cache()
    df_poly.count()

    join_cond = F.expr("ST_Contains(g.poly_geom, p.geom)")
    # Warmup
    _ = df_pings.alias("p").join(df_poly.alias("g"), join_cond).count()

    sedona_times: List[float] = []
    sedona_inside = 0
    for _ in range(N_RUNS):
        t0 = time.perf_counter()
        sedona_inside = int(df_pings.alias("p").join(df_poly.alias("g"), join_cond).count())
        sedona_times.append(time.perf_counter() - t0)

    sedona.stop()
    assert sedona_inside == seq_inside, f"Mismatch seq={seq_inside} vs sedona={sedona_inside}"

    return {
        "date_vn": day,
        "day_classification": "event_day_parade_rehearsal",
        "event_note": "2025-04-27 is State Parade Rehearsal (District 1 closure 03:00-13:00 ICT; inside 18-30/04 diversion regime). Used explicitly as a SEPARATE event example for polygon spatial join.",
        "outage_slots": outage_slots,
        "n_pings": n_pings,
        "polygon_vertices": len(poly_coords),
        "exact_pings_inside_polygon": seq_inside,
        "all_exact_methods_match": True,
        "methods": {
            "sequential_per_point_shapely": {
                "indexed": False,
                "exact": True,
                "pings_inside": seq_inside,
                "runtime": _summarize_times(seq_times),
            },
            "shapely_vectorized_c_scan": {
                "indexed": False,
                "exact": True,
                "pings_inside": vec_inside,
                "runtime": _summarize_times(vec_times),
            },
            "shapely_strtree_rtree": {
                "indexed": True,
                "exact": True,
                "pings_inside": str_inside,
                "build_runtime": _summarize_times(str_build_times),
                "query_runtime": _summarize_times(str_query_times),
                "total_runtime": _summarize_times(str_total_times),
            },
            "apache_sedona_spark_353": {
                "indexed": True,
                "exact": True,
                "engine": "Apache Sedona 1.9.1 on PySpark 3.5.3 local[8] (rtree + kdbtree)",
                "maven_jar": SEDONA_JAR,
                "pings_inside": sedona_inside,
                "runtime": _summarize_times(sedona_times),
            },
            "h3_res9_polyfill_only": {
                "indexed": True,
                "exact": False,
                "n_polyfill_cells": len(polyfill_cells),
                "pings_inside": h3_approx_inside,
                "discrepancy_vs_exact": h3_approx_inside - seq_inside,
                "false_positives_outside_polygon": fp,
                "false_negatives_inside_polygon": fn,
                "total_misclassified_boundary_pings": fp + fn,
                "runtime_given_indexed_h3_col": _summarize_times(h3_approx_times),
            },
            "h3_res9_polyfill_plus_boundary_refine": {
                "indexed": True,
                "exact": True,
                "n_interior_cells": len(interior_cells),
                "n_boundary_cells": len(boundary_cells),
                "pings_inside": h3_exact_inside,
                "runtime_given_indexed_h3_col": _summarize_times(h3_exact_times),
            },
        },
        "speedups_vs_sequential_per_point": {
            "apache_sedona_spark_353": round(statistics.mean(seq_times) / statistics.mean(sedona_times), 2),
            "shapely_strtree_query_only": round(statistics.mean(seq_times) / statistics.mean(str_query_times), 2),
            "shapely_strtree_total": round(statistics.mean(seq_times) / statistics.mean(str_total_times), 2),
            "h3_res9_exact_given_h3_col": round(statistics.mean(seq_times) / statistics.mean(h3_exact_times), 2),
        },
    }


def make_q1_grid_map(cfg: Dict[str, Any], out_path: Path, h3_res9_median_km2: float) -> Dict[str, Any]:
    poly_coords = cfg["calendar"]["parade_closure_polygon_wgs84"]
    poly = Polygon(poly_coords)
    minx, miny, maxx, maxy = poly.bounds
    pad = 0.0045
    lat_min = float(cfg["spatial"]["lat_min"])
    lng_min = float(cfg["spatial"]["lng_min"])
    step = float(cfg["spatial"]["grid_deg_step"])

    # Square cells intersecting padded bbox
    i0 = int(math.floor((miny - pad - lat_min) / step))
    i1 = int(math.ceil((maxy + pad - lat_min) / step))
    j0 = int(math.floor((minx - pad - lng_min) / step))
    j1 = int(math.ceil((maxx + pad - lng_min) / step))

    sq_interior, sq_boundary, sq_outside = [], [], []
    for i in range(i0, i1 + 1):
        for j in range(j0, j1 + 1):
            b = box(lng_min + j * step, lat_min + i * step, lng_min + (j + 1) * step, lat_min + (i + 1) * step)
            if poly.contains(b):
                sq_interior.append(b)
            elif poly.intersects(b):
                sq_boundary.append(b)
            else:
                sq_outside.append(b)

    # H3 Res 9 cells covering padded bbox
    bbox_poly = h3.LatLngPoly([
        (miny - pad, minx - pad),
        (maxy + pad, minx - pad),
        (maxy + pad, maxx + pad),
        (miny - pad, maxx + pad),
        (miny - pad, minx - pad),
    ])
    h3_all = set(h3.polygon_to_cells(bbox_poly, 9))
    # expand 1 ring to ensure complete visual coverage
    for c in list(h3_all):
        h3_all.update(h3.grid_disk(c, 1))

    h3_interior, h3_boundary, h3_outside = [], [], []
    for c in h3_all:
        hg = Polygon([(ln, la) for la, ln in h3.cell_to_boundary(c)])
        if not hg.intersects(box(minx - pad, miny - pad, maxx + pad, maxy + pad)):
            continue
        if poly.contains(hg):
            h3_interior.append(hg)
        elif poly.intersects(hg):
            h3_boundary.append(hg)
        else:
            h3_outside.append(hg)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 6.2), dpi=200, sharex=True, sharey=True)

    def _draw_cells(ax, outside, boundary, interior, title):
        for g in outside:
            x, y = g.exterior.xy
            ax.fill(x, y, facecolor="#f1f5f9", edgecolor="#cbd5e1", linewidth=0.5, zorder=1)
        for g in boundary:
            x, y = g.exterior.xy
            ax.fill(x, y, facecolor="#fed7aa", edgecolor="#ea580c", linewidth=0.9, alpha=0.85, zorder=2)
        for g in interior:
            x, y = g.exterior.xy
            ax.fill(x, y, facecolor="#99f6e4", edgecolor="#0f766e", linewidth=0.9, alpha=0.85, zorder=3)
        px, py = poly.exterior.xy
        ax.plot(px, py, color="#be123c", linewidth=2.4, zorder=5, label="Đa giác cấm đường Quận 1")
        ax.set_xlim(minx - pad, maxx + pad)
        ax.set_ylim(miny - pad, maxy + pad)
        ax.set_aspect("equal", adjustable="box")
        ax.set_title(title, fontsize=11.5, fontweight="bold", color="#0f172a", pad=10)
        ax.set_xlabel("Kinh độ (Longitude, WGS84)", fontsize=9.5)
        ax.grid(False)

    _draw_cells(
        ax1,
        sq_outside,
        sq_boundary,
        sq_interior,
        f"Lưới vuông 0.0025° (~275 m)\nTrong: {len(sq_interior)} ô · Cắt biên: {len(sq_boundary)} ô · Hàng xóm: 4 cạnh / 8 cả chéo",
    )
    ax1.set_ylabel("Vĩ độ (Latitude, WGS84)", fontsize=9.5)

    _draw_cells(
        ax2,
        h3_outside,
        h3_boundary,
        h3_interior,
        f"Uber H3 Resolution 9 (trung vị {h3_res9_median_km2:.3f} km²)\nTrong: {len(h3_interior)} ô · Cắt biên: {len(h3_boundary)} ô · Hàng xóm: 6 cạnh đều nhau",
    )

    legend_handles = [
        Patch(facecolor="#99f6e4", edgecolor="#0f766e", label="Ô nằm hoàn toàn trong đa giác (interior)"),
        Patch(facecolor="#fed7aa", edgecolor="#ea580c", label="Ô cắt biên đa giác (cần bước refine)"),
        Patch(facecolor="#f1f5f9", edgecolor="#cbd5e1", label="Ô ngoài đa giác"),
        MplPolygon([[0, 0]], closed=True, facecolor="none", edgecolor="#be123c", linewidth=2.2, label="Đa giác cấm đường Quận 1 (config)"),
    ]
    fig.legend(handles=legend_handles, loc="lower center", ncol=4, fontsize=8.8, frameon=True, bbox_to_anchor=(0.5, 0.04))
    fig.suptitle(
        "So sánh Phủ Lưới Vuông 0.0025° và Lục giác Uber H3 (Res 9) trên Khu vực Cấm đường Quận 1",
        fontsize=13,
        fontweight="bold",
        color="#0f766e",
        y=0.97,
    )
    fig.text(
        0.5,
        0.008,
        "Nguồn: config/project.yaml (parade_closure_polygon_wgs84) & results/seminar/ss2a_spatial_benchmark.json",
        ha="center",
        fontsize=8.2,
        color="#475569",
        style="italic",
    )
    plt.tight_layout(rect=[0, 0.09, 1, 0.93])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=200)
    plt.close(fig)

    return {
        "figure_path": str(out_path),
        "square_0025deg_q1_cells": {"interior": len(sq_interior), "boundary": len(sq_boundary)},
        "h3_res9_q1_cells": {"interior": len(h3_interior), "boundary": len(h3_boundary)},
    }


def main() -> None:
    t_all = time.perf_counter()
    cfg = load_config()
    outage_counts = _load_outage_counts()
    specs = _machine_specs()

    print("[SS.2a] Running Part (i): Normal weekday 2025-04-01 (Square 0.0025 vs H3 res 8 & 9)...")
    part_i = run_part_i_normal_day(cfg, outage_counts)

    print("[SS.2a] Running Part (ii): Event day 2025-04-27 spatial join (Sequential vs STRtree vs H3 vs Sedona)...")
    part_ii = run_part_ii_event_spatial_join(cfg, outage_counts)

    print("[SS.2a] Computing Part (iii) Q1 cell counts (before write_result so git tree stays clean)...")
    fig_path = REPO_ROOT / "seminar" / "figures" / "q1_square_vs_h3_grid.png"
    part_iii_counts = make_q1_grid_map(
        cfg,
        Path("/tmp/ss2a_q1_map_tmp.png"),
        h3_res9_median_km2=part_i["schemes"]["h3_res9"]["area_km2"]["median"],
    )
    part_iii_counts["figure_path"] = str(fig_path.relative_to(REPO_ROOT))

    total_rt = round(time.perf_counter() - t_all, 2)
    payload = {
        "machine_specs": specs,
        "part_i_normal_day_grid_comparison": part_i,
        "part_ii_event_day_spatial_join": part_ii,
        "part_iii_q1_map": part_iii_counts,
        "total_runtime_s": total_rt,
    }

    (REPO_ROOT / "results" / "seminar").mkdir(parents=True, exist_ok=True)
    out_json = write_result(
        "seminar/ss2a_spatial_benchmark.json",
        payload,
        script="seminar/demo/run_spatial_demo.py",
        input_ref="data/lake/pings/date_vn=2025-04-01 + data/lake/pings/date_vn=2025-04-27 + config/project.yaml",
        date_range=["2025-04-01", "2025-04-27"],
        filters="Part(i): clean normal weekday 2025-04-01 (0 outage slots); Part(ii): Parade Rehearsal event day 2025-04-27 (0 outage slots)",
        rows_in=part_i["verification_evidence"]["n_pings"] + part_ii["n_pings"],
        runtime_s=total_rt,
    )
    fig_path.parent.mkdir(parents=True, exist_ok=True)
    Path("/tmp/ss2a_q1_map_tmp.png").replace(fig_path)
    print(f"[SS.2a] DONE in {total_rt}s -> {out_json} & {fig_path}")


if __name__ == "__main__":
    main()
