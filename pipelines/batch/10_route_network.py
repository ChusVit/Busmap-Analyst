"""
S11.2 — Route Assignment, Snapped Route Network & Hourly Speed (`pipelines/batch/10_route_network.py`).

Reads `paths.vehicle_route_mapping`, `data/lake/pings`, and `data/lake/segments` to produce
under `results/routes/` (every JSON/GeoJSON carrying `_meta` provenance):
  1. `route_assignment_summary.json` — per-route single-vehicle count, assigned multi-route
     vehicle-days, unassigned count, footprint size, median Jaccard.
  2. `vehicle_day_routes.parquet` — compact `(vehicle, date_vn, route_no, method, jaccard)`
     lookup table used by `/api/v1/routes/{route_no}/vehicles`.
  3. `route_network.geojson` — snapped ~55m undirected line pieces with
     `(piece_id, routes, cell_id, n_obs, length_m)` where `cell_id` uses the shared
     `cell_id_expr` from `pipelines/common/cleaning.py`.
  4. `route_hourly_speed.json` — space-mean speed `sum(dist_m)/sum(dt_sec)` by `(route_no, hour_vn)`
     on normal non-event weekdays plus per-route metadata (`network_length_km`, `bbox`, etc.).

Usage:
    .venv/bin/python pipelines/batch/10_route_network.py
"""
from __future__ import annotations

import csv
import json
import math
import os
import statistics
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.cleaning import cell_id_expr, haversine_m_expr
from pipelines.common.config import get_config_hash, load_config
from pipelines.common.results import _git_sha, write_result

SCRIPT_REL = "pipelines/batch/10_route_network.py"
VN_TZ = timezone(timedelta(hours=7))


def normalize_route_no(raw: str) -> str:
    s = str(raw).strip()
    stripped = s.lstrip("0")
    return stripped if stripped else "0"


def load_vehicle_route_mapping(csv_path: Path) -> Dict[str, List[str]]:
    veh_routes: Dict[str, Set[str]] = defaultdict(set)
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            v = str(row["vehicle"]).strip()
            r = normalize_route_no(row["route_no"])
            if v and r:
                veh_routes[v].add(r)
    return {v: sorted(rs) for v, rs in veh_routes.items()}


def haversine_m_py(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r_earth = 6371000.0
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return r_earth * 2.0 * math.asin(min(1.0, math.sqrt(max(0.0, a))))


def bearing_deg_py(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Compass bearing in degrees [0, 360) clockwise from North."""
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dl = math.radians(lng2 - lng1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0


def build_spark(cfg: Dict[str, Any]):
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession

    sp = cfg["spark"]
    return (
        SparkSession.builder.appName("CO5135_S11_2_RouteNetwork")
        .master(sp["master"])
        .config("spark.driver.memory", sp["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(sp["shuffle_partitions"]))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def main() -> None:
    t0 = time.perf_counter()
    cfg = load_config()
    rn_cfg = cfg["route_networks"]
    cal_cfg = cfg["calendar"]

    mapping_path = REPO_ROOT / cfg["paths"]["vehicle_route_mapping"]
    pings_dir = REPO_ROOT / cfg["paths"]["lake_pings"]
    segments_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    out_dir = REPO_ROOT / cfg["paths"]["results_dir"] / "routes"
    out_dir.mkdir(parents=True, exist_ok=True)

    git_sha = _git_sha()
    cfg_hash = get_config_hash()

    # 1. Load & normalize vehicle -> candidate routes
    veh_routes = load_vehicle_route_mapping(mapping_path)
    single_veh: Dict[str, str] = {v: rs[0] for v, rs in veh_routes.items() if len(rs) == 1}
    multi_veh: Dict[str, List[str]] = {v: rs for v, rs in veh_routes.items() if len(rs) > 1}
    all_routes = sorted({r for rs in veh_routes.values() for r in rs})
    print(
        f"[S11.2] Mapping loaded: {len(veh_routes)} vehicles "
        f"({len(single_veh)} single-route, {len(multi_veh)} multi-route), "
        f"{len(all_routes)} normalized routes."
    )

    spark = build_spark(cfg)
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    try:
        # 2. Vehicle-day distinct non-dwell cells across all dates in lake/pings
        pings_df = spark.read.parquet(str(pings_dir))
        total_pings_in = pings_df.count()
        vd_cells_rows = (
            pings_df.filter((F.col("is_dwell") == False) & F.col("cell_id").isNotNull())
            .select("vehicle", "date_vn", "cell_id")
            .distinct()
            .groupBy("vehicle", "date_vn")
            .agg(F.collect_set("cell_id").alias("cells"))
            .collect()
        )
        print(f"[S11.2] Collected {len(vd_cells_rows):,} (vehicle, date_vn) cell sets from {total_pings_in:,} pings.")

        # 2a. Build route footprints from single-route vehicles (>= k distinct days)
        k_days = int(rn_cfg["footprint_min_days"])
        min_jacc = float(rn_cfg["assign_min_jaccard"])

        route_cell_days: Dict[str, Dict[str, Set[str]]] = defaultdict(lambda: defaultdict(set))
        single_veh_observed_by_route: Dict[str, Set[str]] = defaultdict(set)
        for row in vd_cells_rows:
            v = str(row["vehicle"])
            d = str(row["date_vn"])
            if v in single_veh:
                r = single_veh[v]
                single_veh_observed_by_route[r].add(v)
                for cid in row["cells"]:
                    route_cell_days[r][str(cid)].add(d)

        footprints: Dict[str, Set[str]] = {}
        for r in all_routes:
            fp = {cid for cid, days in route_cell_days[r].items() if len(days) >= k_days}
            footprints[r] = fp

        # 2b. Assign each (vehicle, date_vn)
        assignments: List[Dict[str, Any]] = []
        route_assigned_single_vd: Dict[str, int] = defaultdict(int)
        route_assigned_multi_vd: Dict[str, int] = defaultdict(int)
        route_assigned_multi_vehs: Dict[str, Set[str]] = defaultdict(set)
        route_unassigned_cand_vd: Dict[str, int] = defaultdict(int)
        route_jaccards: Dict[str, List[float]] = defaultdict(list)

        n_single_vd = 0
        n_multi_assigned_vd = 0
        n_unassigned_vd = 0
        n_unmapped_vd = 0

        for row in vd_cells_rows:
            v = str(row["vehicle"])
            d = str(row["date_vn"])
            cset = {str(c) for c in row["cells"]}

            if v in single_veh:
                r = single_veh[v]
                n_single_vd += 1
                route_assigned_single_vd[r] += 1
                assignments.append(
                    {"vehicle": v, "date_vn": d, "route_no": r, "method": "single_route", "jaccard": 1.0}
                )
            elif v in multi_veh:
                cands = multi_veh[v]
                best_r = None
                best_j = -1.0
                for r in cands:
                    fp = footprints.get(r)
                    if not fp:
                        continue
                    inter = len(cset & fp)
                    union = len(cset | fp)
                    j = (inter / union) if union > 0 else 0.0
                    if j > best_j:
                        best_j = j
                        best_r = r
                if best_r is not None and best_j >= min_jacc:
                    n_multi_assigned_vd += 1
                    route_assigned_multi_vd[best_r] += 1
                    route_assigned_multi_vehs[best_r].add(v)
                    route_jaccards[best_r].append(best_j)
                    assignments.append(
                        {
                            "vehicle": v,
                            "date_vn": d,
                            "route_no": best_r,
                            "method": "jaccard_multi",
                            "jaccard": round(best_j, 4),
                        }
                    )
                else:
                    n_unassigned_vd += 1
                    for r in cands:
                        route_unassigned_cand_vd[r] += 1
                    assignments.append(
                        {
                            "vehicle": v,
                            "date_vn": d,
                            "route_no": "UNASSIGNED",
                            "method": "unassigned",
                            "jaccard": round(max(best_j, 0.0), 4),
                        }
                    )
            else:
                n_unmapped_vd += 1

        assign_pdf = pd.DataFrame(assignments)
        assign_parquet_path = out_dir / "vehicle_day_routes.parquet"
        assign_pdf.to_parquet(assign_parquet_path, index=False)
        print(
            f"[S11.2] Assigned vehicle-days: single={n_single_vd:,}, "
            f"multi_assigned={n_multi_assigned_vd:,}, unassigned={n_unassigned_vd:,}, "
            f"unmapped={n_unmapped_vd:,} -> {assign_parquet_path}"
        )

        # Build per-route assignment summary
        by_route_summary: List[Dict[str, Any]] = []
        for r in all_routes:
            s_vehs_map = sum(1 for rs in veh_routes.values() if rs == [r])
            s_vehs_obs = len(single_veh_observed_by_route[r])
            m_vehs_obs = len(route_assigned_multi_vehs[r])
            jlist = route_jaccards[r]
            med_j = round(statistics.median(jlist), 4) if jlist else None
            by_route_summary.append(
                {
                    "route_no": r,
                    "n_single_route_vehicles_mapping": s_vehs_map,
                    "n_single_route_vehicles_observed": s_vehs_obs,
                    "n_assigned_multi_vehicles": m_vehs_obs,
                    "n_total_assigned_vehicles": s_vehs_obs + m_vehs_obs,
                    "n_assigned_single_vd": route_assigned_single_vd[r],
                    "n_assigned_multi_vd": route_assigned_multi_vd[r],
                    "n_unassigned_candidate_vd": route_unassigned_cand_vd[r],
                    "footprint_cells": len(footprints[r]),
                    "median_jaccard": med_j,
                }
            )

        # Read assigned (vehicle, date_vn) -> route_no directly from Parquet (no Python worker needed)
        assign_sdf = (
            spark.read.parquet(str(assign_parquet_path))
            .filter(F.col("route_no") != F.lit("UNASSIGNED"))
            .select("vehicle", "date_vn", "route_no")
            .cache()
        )

        # 3. Route network shape from clean normal shape_dates
        shape_dates = list(rn_cfg["shape_dates"])
        max_dt = float(rn_cfg["piece_max_dt_sec"])
        max_dist = float(rn_cfg["piece_max_dist_m"])
        snap_step = float(rn_cfg["snap_deg_step"])
        min_obs = int(rn_cfg["min_piece_obs"])
        min_vehs = int(rn_cfg.get("min_piece_vehicles", 2))
        min_days = int(rn_cfg.get("min_piece_days", 2))
        min_rel_p90 = float(rn_cfg.get("min_piece_rel_p90", 0.0))
        min_comp_share = float(rn_cfg.get("min_component_share", 0.03))
        single_only = bool(rn_cfg.get("shape_single_route_only", True))
        max_mb = float(rn_cfg["max_geojson_mb"])

        # Prefer single-route vehicles for clean corridor shapes, but fall back to all
        # assigned vehicles for routes with < 3 single-route vehicles on shape_dates
        # (so routes like 45, 55, 163V, 167V are not dropped).
        assign_shape_pdf = assign_pdf[
            (assign_pdf["date_vn"].isin(shape_dates)) & (assign_pdf["route_no"] != "UNASSIGNED")
        ]
        single_cnt_by_route = (
            assign_shape_pdf[assign_shape_pdf["method"] == "single_route"]
            .groupby("route_no")["vehicle"]
            .nunique()
            .to_dict()
        )
        routes_with_enough_single = {r for r, cnt in single_cnt_by_route.items() if cnt >= 3}

        if single_only:
            shape_assign_sdf = (
                spark.read.parquet(str(assign_parquet_path))
                .filter(
                    (F.col("route_no") != F.lit("UNASSIGNED"))
                    & (
                        (F.col("method") == F.lit("single_route"))
                        | (~F.col("route_no").isin(list(routes_with_enough_single)))
                    )
                )
                .select("vehicle", "date_vn", "route_no")
            )
        else:
            shape_assign_sdf = (
                spark.read.parquet(str(assign_parquet_path))
                .filter(F.col("route_no") != F.lit("UNASSIGNED"))
                .select("vehicle", "date_vn", "route_no")
            )

        shape_pings = (
            pings_df.filter(F.col("date_vn").isin(shape_dates))
            .select("vehicle", "date_vn", "datetime", "lat", "lng", "is_dwell")
            .join(shape_assign_sdf, on=["vehicle", "date_vn"], how="inner")
        )
        w = Window.partitionBy("vehicle", "date_vn").orderBy("datetime")
        pairs = (
            shape_pings.withColumn("prev_lat", F.lag("lat").over(w))
            .withColumn("prev_lng", F.lag("lng").over(w))
            .withColumn("prev_ts", F.lag("datetime").over(w))
            .withColumn("prev_dwell", F.lag("is_dwell").over(w))
            .filter(
                (F.col("is_dwell") == False)
                & (F.col("prev_dwell") == False)
                & F.col("prev_ts").isNotNull()
            )
            .withColumn("dt_sec", F.col("datetime") - F.col("prev_ts"))
            .filter((F.col("dt_sec") > 0) & (F.col("dt_sec") <= F.lit(max_dt)))
            .withColumn(
                "dist_m",
                haversine_m_expr(F.col("prev_lat"), F.col("prev_lng"), F.col("lat"), F.col("lng")),
            )
            .filter((F.col("dist_m") > 0) & (F.col("dist_m") <= F.lit(max_dist)))
        )

        # Snap endpoints to snap_deg_step grid and canonicalize undirected pair
        inv_step = 1.0 / snap_step
        snapped = (
            pairs.withColumn("lat1_i", F.round(F.col("prev_lat") * F.lit(inv_step)).cast("long"))
            .withColumn("lng1_i", F.round(F.col("prev_lng") * F.lit(inv_step)).cast("long"))
            .withColumn("lat2_i", F.round(F.col("lat") * F.lit(inv_step)).cast("long"))
            .withColumn("lng2_i", F.round(F.col("lng") * F.lit(inv_step)).cast("long"))
            .filter((F.col("lat1_i") != F.col("lat2_i")) | (F.col("lng1_i") != F.col("lng2_i")))
            .withColumn(
                "swap",
                (F.col("lng1_i") > F.col("lng2_i"))
                | ((F.col("lng1_i") == F.col("lng2_i")) & (F.col("lat1_i") > F.col("lat2_i"))),
            )
            .withColumn("a_lng_i", F.when(F.col("swap"), F.col("lng2_i")).otherwise(F.col("lng1_i")))
            .withColumn("a_lat_i", F.when(F.col("swap"), F.col("lat2_i")).otherwise(F.col("lat1_i")))
            .withColumn("b_lng_i", F.when(F.col("swap"), F.col("lng1_i")).otherwise(F.col("lng2_i")))
            .withColumn("b_lat_i", F.when(F.col("swap"), F.col("lat1_i")).otherwise(F.col("lat2_i")))
        )

        # Filter per (route_no, piece) adaptively by distinct vehicles & days so fast highway
        # segments are NOT punched out while 1-off depot deadheads are removed.
        route_fleet_on_shape = (
            shape_pings.groupBy("route_no")
            .agg(F.countDistinct("vehicle").alias("route_vehs"))
        )

        route_pieces_raw = (
            snapped.groupBy("route_no", "a_lng_i", "a_lat_i", "b_lng_i", "b_lat_i")
            .agg(
                F.count("*").alias("route_obs"),
                F.sum(F.when(~F.col("swap"), F.lit(1)).otherwise(F.lit(0))).alias("fwd_obs"),
                F.sum(F.when(F.col("swap"), F.lit(1)).otherwise(F.lit(0))).alias("rev_obs"),
                F.countDistinct("vehicle").alias("n_vehs"),
                F.countDistinct("date_vn").alias("n_days"),
            )
            .join(route_fleet_on_shape, on="route_no", how="inner")
            .filter(
                (F.col("route_obs") >= F.lit(min_obs))
                & (F.col("n_vehs") >= F.least(F.lit(min_vehs), F.col("route_vehs")))
                & (F.col("n_days") >= F.lit(min_days))
            )
        )

        if min_rel_p90 > 0.0:
            route_p90 = route_pieces_raw.groupBy("route_no").agg(
                F.expr("percentile_approx(route_obs, 0.90)").alias("p90_obs")
            )
            route_pieces = (
                route_pieces_raw.join(route_p90, on="route_no", how="inner")
                .filter(F.col("route_obs") >= F.col("p90_obs") * F.lit(min_rel_p90))
                .select("route_no", "a_lng_i", "a_lat_i", "b_lng_i", "b_lat_i", "route_obs", "fwd_obs", "rev_obs")
            )
        else:
            route_pieces = route_pieces_raw.select(
                "route_no", "a_lng_i", "a_lat_i", "b_lng_i", "b_lat_i", "route_obs", "fwd_obs", "rev_obs"
            )

        # Prune tiny isolated floating fragments per route using 2x coarse-grid connectivity
        # (so parallel lanes stay connected while distant depot islands < min_comp_share are dropped)
        rp_rows = route_pieces.collect()
        by_route_edges: Dict[str, List[Any]] = defaultdict(list)
        for row in rp_rows:
            by_route_edges[str(row["route_no"])].append(row)

        kept_rp_rows: List[Tuple[str, int, int, int, int, int, int, int]] = []
        for r_no, edges in by_route_edges.items():
            # Group snapped endpoints into 2-step (~110m) macro-nodes for connectivity check
            adj: Dict[Tuple[int, int], Set[Tuple[int, int]]] = defaultdict(set)
            for e in edges:
                u = (int(e["a_lng_i"]) // 2, int(e["a_lat_i"]) // 2)
                v = (int(e["b_lng_i"]) // 2, int(e["b_lat_i"]) // 2)
                adj[u].add(v)
                adj[v].add(u)
            visited: Set[Tuple[int, int]] = set()
            node_comp: Dict[Tuple[int, int], int] = {}
            comp_size: Dict[int, int] = {}
            cid_idx = 0
            for node in adj:
                if node in visited:
                    continue
                stack = [node]
                visited.add(node)
                sz = 0
                while stack:
                    cur = stack.pop()
                    node_comp[cur] = cid_idx
                    sz += 1
                    for nxt in adj[cur]:
                        if nxt not in visited:
                            visited.add(nxt)
                            stack.append(nxt)
                comp_size[cid_idx] = sz
                cid_idx += 1
            total_nodes = max(1, sum(comp_size.values()))
            min_nodes = max(3, int(total_nodes * min_comp_share))
            valid_comps = {c for c, sz in comp_size.items() if sz >= min_nodes}
            if not valid_comps and comp_size:
                valid_comps = {max(comp_size, key=lambda c: comp_size[c])}
            for e in edges:
                u = (int(e["a_lng_i"]) // 2, int(e["a_lat_i"]) // 2)
                if node_comp.get(u) in valid_comps:
                    kept_rp_rows.append(
                        (
                            r_no,
                            int(e["a_lng_i"]),
                            int(e["a_lat_i"]),
                            int(e["b_lng_i"]),
                            int(e["b_lat_i"]),
                            int(e["route_obs"]),
                            int(e["fwd_obs"] or 0),
                            int(e["rev_obs"] or 0),
                        )
                    )

        # Aggregate kept pieces in Python and compute midpoint cell_id via SHARED cell_id_expr
        piece_agg: Dict[Tuple[int, int, int, int], Dict[str, Any]] = {}
        for r_no, alng, alat, blng, blat, obs, fwd, rev in kept_rp_rows:
            key = (alng, alat, blng, blat)
            if key not in piece_agg:
                piece_agg[key] = {"routes": set(), "n_obs": 0, "fwd_obs": 0, "rev_obs": 0}
            piece_agg[key]["routes"].add(r_no)
            piece_agg[key]["n_obs"] += obs
            piece_agg[key]["fwd_obs"] += fwd
            piece_agg[key]["rev_obs"] += rev

        pieces_pdf = pd.DataFrame(
            [
                {
                    "a_lng_i": k[0],
                    "a_lat_i": k[1],
                    "b_lng_i": k[2],
                    "b_lat_i": k[3],
                    "routes": sorted(v["routes"]),
                    "n_obs": v["n_obs"],
                    "fwd_obs": v["fwd_obs"],
                    "rev_obs": v["rev_obs"],
                }
                for k, v in piece_agg.items()
            ]
        )
        tmp_pieces_path = out_dir / "_tmp_pieces.parquet"
        pieces_pdf.to_parquet(tmp_pieces_path, index=False)

        merged_pieces = (
            spark.read.parquet(str(tmp_pieces_path))
            .withColumn("a_lng", F.round(F.col("a_lng_i") * F.lit(snap_step), 5))
            .withColumn("a_lat", F.round(F.col("a_lat_i") * F.lit(snap_step), 5))
            .withColumn("b_lng", F.round(F.col("b_lng_i") * F.lit(snap_step), 5))
            .withColumn("b_lat", F.round(F.col("b_lat_i") * F.lit(snap_step), 5))
            .withColumn("mid_lat", (F.col("a_lat") + F.col("b_lat")) / F.lit(2.0))
            .withColumn("mid_lng", (F.col("a_lng") + F.col("b_lng")) / F.lit(2.0))
            .withColumn("cell_id", cell_id_expr(F.col("mid_lat"), F.col("mid_lng"), cfg))
            .collect()
        )
        tmp_pieces_path.unlink(missing_ok=True)

        # Build GeoJSON features and enforce <= max_geojson_mb
        def _build_features(rows, obs_floor: int):
            feats = []
            for idx, r in enumerate(rows):
                if int(r["n_obs"]) < obs_floor:
                    continue
                a_lng = float(r["a_lng"])
                a_lat = float(r["a_lat"])
                b_lng = float(r["b_lng"])
                b_lat = float(r["b_lat"])
                length_m = round(haversine_m_py(a_lat, a_lng, b_lat, b_lng), 1)
                fwd = int(r["fwd_obs"] or 0)
                rev = int(r["rev_obs"] or 0)
                tot = fwd + rev
                if tot > 0 and (fwd / tot) >= 0.70:
                    direction = "fwd"
                    bearing = round(bearing_deg_py(a_lat, a_lng, b_lat, b_lng), 1)
                elif tot > 0 and (rev / tot) >= 0.70:
                    direction = "rev"
                    bearing = round(bearing_deg_py(b_lat, b_lng, a_lat, a_lng), 1)
                else:
                    direction = "both"
                    bearing = round(bearing_deg_py(a_lat, a_lng, b_lat, b_lng), 1)
                feats.append(
                    {
                        "type": "Feature",
                        "properties": {
                            "piece_id": f"p_{idx}",
                            "routes": list(r["routes"]),
                            "cell_id": str(r["cell_id"]),
                            "n_obs": int(r["n_obs"]),
                            "length_m": length_m,
                            "dir": direction,
                            "bearing": bearing,
                        },
                        "geometry": {
                            "type": "LineString",
                            "coordinates": [[a_lng, a_lat], [b_lng, b_lat]],
                        },
                    }
                )
            return feats

        effective_min_obs = min_obs
        features = _build_features(merged_pieces, effective_min_obs)

        def _serialize_geojson(feats: List[Dict[str, Any]], eff_obs: int) -> str:
            payload = {
                "type": "FeatureCollection",
                "_meta": {
                    "script": SCRIPT_REL,
                    "git_sha": git_sha,
                    "generated_at": datetime.now(VN_TZ).isoformat(timespec="seconds"),
                    "input": f"{cfg['paths']['lake_pings']} + {cfg['paths']['vehicle_route_mapping']}",
                    "date_range": [shape_dates[0], shape_dates[-1]],
                    "filters": f"shape_dates={shape_dates}, is_dwell=false, dt<={max_dt}s, dist<={max_dist}m, snap={snap_step}deg, min_obs>={eff_obs}",
                    "rows_in": len(merged_pieces),
                    "runtime_s": round(time.perf_counter() - t0, 2),
                    "config_hash": cfg_hash,
                },
                "features": feats,
            }
            return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))

        geojson_text = _serialize_geojson(features, effective_min_obs)
        while len(geojson_text.encode("utf-8")) > max_mb * 1024 * 1024 and effective_min_obs < 50:
            effective_min_obs += 2
            features = _build_features(merged_pieces, effective_min_obs)
            geojson_text = _serialize_geojson(features, effective_min_obs)

        geojson_path = out_dir / "route_network.geojson"
        geojson_path.write_text(geojson_text, encoding="utf-8")
        geojson_mb = geojson_path.stat().st_size / (1024 * 1024)
        print(
            f"[S11.2] Wrote {geojson_path} ({len(features):,} pieces, {geojson_mb:.2f} MB, min_obs={effective_min_obs})"
        )

        # Compute per-route network length (km), piece count, and bbox
        route_len_m: Dict[str, float] = defaultdict(float)
        route_piece_cnt: Dict[str, int] = defaultdict(int)
        route_bbox: Dict[str, List[float]] = {}
        for feat in features:
            props = feat["properties"]
            coords = feat["geometry"]["coordinates"]
            l_m = float(props["length_m"])
            lngs = [coords[0][0], coords[1][0]]
            lats = [coords[0][1], coords[1][1]]
            for r in props["routes"]:
                route_len_m[r] += l_m
                route_piece_cnt[r] += 1
                if r not in route_bbox:
                    route_bbox[r] = [min(lngs), min(lats), max(lngs), max(lats)]
                else:
                    b = route_bbox[r]
                    b[0] = min(b[0], min(lngs))
                    b[1] = min(b[1], min(lats))
                    b[2] = max(b[2], max(lngs))
                    b[3] = max(b[3], max(lats))

        # 4. Route hourly speed on normal non-event, non-holiday, non-outage weekdays
        holidays = {h["date"] for h in cal_cfg.get("public_holidays", [])}
        parade_dates = {e["date"] for e in cal_cfg.get("parade_closure_events", [])}
        div_start = cal_cfg["polygon_diversion_regime"]["start"]
        div_end = cal_cfg["polygon_diversion_regime"]["end"]
        svc_start = int(cfg["temporal"]["service_start_hour"])
        svc_end = int(cfg["temporal"]["service_end_hour"])

        seg_df = spark.read.parquet(str(segments_dir))
        seg_filtered = (
            seg_df.filter(
                (F.col("day_type") == "weekday")
                & (F.col("is_dwell_seg") == False)
                & (F.col("is_layover") == False)
                & (F.col("is_outage_slot") == False)
                & (~F.col("date_vn").isin(list(holidays | parade_dates)))
                & ~((F.col("date_vn") >= F.lit(div_start)) & (F.col("date_vn") <= F.lit(div_end)))
                & (F.col("hour_vn") >= F.lit(svc_start))
                & (F.col("hour_vn") < F.lit(svc_end))
            )
            .join(assign_sdf, on=["vehicle", "date_vn"], how="inner")
        )
        n_seg_in = seg_filtered.count()

        hourly_rows = (
            seg_filtered.groupBy("route_no", "hour_vn")
            .agg(
                F.sum("dist_m").alias("sum_dist_m"),
                F.sum("dt_sec").alias("sum_dt_sec"),
                F.count("*").alias("n_segments"),
                F.countDistinct("date_vn").alias("n_days"),
            )
            .orderBy("route_no", "hour_vn")
            .collect()
        )

        overall_rows = (
            seg_filtered.groupBy("route_no")
            .agg(
                F.sum("dist_m").alias("sum_dist_m"),
                F.sum("dt_sec").alias("sum_dt_sec"),
                F.count("*").alias("n_segments"),
                F.countDistinct("vehicle").alias("n_vehicles"),
                F.countDistinct("date_vn").alias("n_days"),
            )
            .collect()
        )
        overall_by_route = {str(r["route_no"]): r for r in overall_rows}

        hourly_by_route: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for hr in hourly_rows:
            r = str(hr["route_no"])
            dist_m = float(hr["sum_dist_m"] or 0.0)
            dt_s = float(hr["sum_dt_sec"] or 0.0)
            v_kmh = round((dist_m / 1000.0) / (dt_s / 3600.0), 2) if dt_s > 0 else 0.0
            hourly_by_route[r].append(
                {
                    "hour_vn": int(hr["hour_vn"]),
                    "v_kmh": v_kmh,
                    "bus_km": round(dist_m / 1000.0, 2),
                    "n_segments": int(hr["n_segments"]),
                    "n_days": int(hr["n_days"]),
                }
            )

        routes_catalog: List[Dict[str, Any]] = []
        assign_map = {x["route_no"]: x for x in by_route_summary}
        for r in all_routes:
            ov = overall_by_route.get(r)
            if ov and float(ov["sum_dt_sec"] or 0.0) > 0:
                ov_v = round((float(ov["sum_dist_m"]) / 1000.0) / (float(ov["sum_dt_sec"]) / 3600.0), 2)
                ov_bus_km = round(float(ov["sum_dist_m"]) / 1000.0, 2)
                ov_vehs = int(ov["n_vehicles"])
                ov_days = int(ov["n_days"])
            else:
                ov_v = None
                ov_bus_km = 0.0
                ov_vehs = assign_map[r]["n_total_assigned_vehicles"]
                ov_days = 0

            routes_catalog.append(
                {
                    "route_no": r,
                    "n_vehicles": assign_map[r]["n_total_assigned_vehicles"],
                    "n_single_route_vehicles": assign_map[r]["n_single_route_vehicles_observed"],
                    "n_assigned_multi_vehicles": assign_map[r]["n_assigned_multi_vehicles"],
                    "n_weekday_vehicles": ov_vehs,
                    "n_normal_weekdays": ov_days,
                    "network_length_km": round(route_len_m[r] / 1000.0, 2),
                    "n_pieces": route_piece_cnt[r],
                    "overall_v_kmh": ov_v,
                    "total_weekday_bus_km": ov_bus_km,
                    "bbox": [round(x, 5) for x in route_bbox[r]] if r in route_bbox else None,
                    "median_jaccard": assign_map[r]["median_jaccard"],
                }
            )

        # Sort catalog numerically when route_no starts with digits
        def _route_sort_key(item: Dict[str, Any]) -> Tuple[int, str]:
            rn = item["route_no"]
            digits = ""
            for ch in rn:
                if ch.isdigit():
                    digits += ch
                else:
                    break
            return (int(digits) if digits else 99999, rn)

        routes_catalog.sort(key=_route_sort_key)

        runtime_s = round(time.perf_counter() - t0, 2)
        all_dates = sorted({str(r["date_vn"]) for r in vd_cells_rows})
        date_range = [all_dates[0], all_dates[-1]] if all_dates else []

        # Write route_assignment_summary.json
        write_result(
            "route_assignment_summary",
            {
                "overview": {
                    "total_vehicles_in_mapping": len(veh_routes),
                    "single_route_vehicles_mapping": len(single_veh),
                    "multi_route_vehicles_mapping": len(multi_veh),
                    "n_normalized_routes": len(all_routes),
                    "total_vehicle_days": len(vd_cells_rows),
                    "assigned_single_vd": n_single_vd,
                    "assigned_multi_vd": n_multi_assigned_vd,
                    "unassigned_vd": n_unassigned_vd,
                    "unmapped_vd": n_unmapped_vd,
                    "footprint_min_days": k_days,
                    "assign_min_jaccard": min_jacc,
                },
                "network_summary": {
                    "shape_dates": shape_dates,
                    "snap_deg_step": snap_step,
                    "min_piece_obs": effective_min_obs,
                    "n_pieces": len(features),
                    "geojson_mb": round(geojson_mb, 3),
                },
                "by_route": by_route_summary,
            },
            script=SCRIPT_REL,
            input_ref=f"{cfg['paths']['lake_pings']} + {cfg['paths']['vehicle_route_mapping']}",
            date_range=date_range,
            filters=f"is_dwell=false, footprint_min_days={k_days}, assign_min_jaccard={min_jacc}",
            rows_in=total_pings_in,
            runtime_s=runtime_s,
            subdir="routes",
            git_sha=git_sha,
        )

        # Write route_hourly_speed.json
        write_result(
            "route_hourly_speed",
            {
                "speed_definition": "sum(dist_m)/sum(dt_sec) on non-dwell, non-layover, non-outage normal weekdays (excluding holidays & 2025-04-18..30 diversion regime)",
                "routes": routes_catalog,
                "hourly_by_route": dict(hourly_by_route),
            },
            script=SCRIPT_REL,
            input_ref=f"{cfg['paths']['lake_segments']} + results/routes/vehicle_day_routes.parquet",
            date_range=date_range,
            filters="day_type=weekday, is_dwell_seg=false, is_layover=false, is_outage_slot=false, non-event, non-holiday",
            rows_in=n_seg_in,
            runtime_s=runtime_s,
            subdir="routes",
            git_sha=git_sha,
        )

        print(f"[S11.2] DONE in {runtime_s:.2f}s.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
