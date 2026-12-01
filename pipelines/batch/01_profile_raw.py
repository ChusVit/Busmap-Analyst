"""
S1.1 — Comprehensive Raw Data Profiling (`pipelines/batch/01_profile_raw.py`).

Reads ONLY from lossless Staging Parquet (`data/lake/staging/` from S1.0).
Computes and writes `results/01_data_profile.json` with `_meta` provenance block:
  1. Overall counts, date/hour coverage (VN), shard min/max time ranges, UTC vs VN hour histograms
  2. Within-shard, cross-shard, and global `(vehicle, datetime)` duplicates + payload conflict rate
  3. Protobuf field semantics (% present, % zero/False when present) + moving >5 km/h among speed-missing pings
  4. Vehicle counts & cross-check against `vehicle_route_mapping.csv`
  5. Coordinate orientation (x=lng standard vs x=lat swapped vs neither + 20 real samples)
  6. Sampling interval (`dt`) distribution (p5/p50/p95, >60s, >5m)
  7. Speed, door_up|door_down, ignition distributions
  8. Data-driven verification of `parade_closure_events` inside the District 1 closure polygon
"""
from __future__ import annotations

import csv
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession, Window, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import write_result


def _point_in_polygon_expr(lng_col, lat_col, polygon: List[List[float]]):
    """
    Pure Spark SQL ray-casting point-in-polygon expression (no Python UDF overhead!).
    Polygon is a closed list of [lng, lat] vertices.
    """
    # Bounding box pre-filter + ray-casting parity across edges
    n = len(polygon) - 1
    crossings = F.lit(0)
    for i in range(n):
        x1, y1 = float(polygon[i][0]), float(polygon[i][1])
        x2, y2 = float(polygon[i + 1][0]), float(polygon[i + 1][1])
        if y1 == y2:
            continue
        cond_y = (lat_col > F.lit(min(y1, y2))) & (lat_col <= F.lit(max(y1, y2)))
        x_intersect = F.lit(x1) + (lat_col - F.lit(y1)) * F.lit((x2 - x1) / (y2 - y1))
        crosses = cond_y & (lng_col < x_intersect)
        crossings = crossings + F.when(crosses, F.lit(1)).otherwise(F.lit(0))
    return (crossings % 2) == 1


def _audit_vehicle_route_mapping(csv_path: Path) -> Tuple[Dict[str, Any], set]:
    veh_routes = defaultdict(set)
    veh_routes_norm = defaultdict(set)
    raw_routes = set()
    norm_routes = set()
    row_count = 0

    with csv_path.open("r", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            row_count += 1
            v = (row.get("vehicle") or "").strip()
            r = (row.get("route_no") or "").strip()
            if not v:
                continue
            veh_routes[v].add(r)
            raw_routes.add(r)
            r_norm = r.lstrip("0") or r
            veh_routes_norm[v].add(r_norm)
            norm_routes.add(r_norm)

    multi_route_raw = sum(1 for rs in veh_routes.values() if len(rs) > 1)
    multi_route_norm = sum(1 for rs in veh_routes_norm.values() if len(rs) > 1)
    leading_zero_pairs = sorted(
        r for r in raw_routes if r.startswith("0") and r.lstrip("0") in raw_routes
    )

    summary = {
        "csv_rows": row_count,
        "distinct_vehicles_in_csv": len(veh_routes),
        "vehicles_with_multiple_routes_raw": multi_route_raw,
        "vehicles_with_multiple_routes_normalized": multi_route_norm,
        "distinct_route_codes_raw": len(raw_routes),
        "distinct_route_codes_normalized": len(norm_routes),
        "leading_zero_route_variants": leading_zero_pairs,
    }
    return summary, set(veh_routes.keys())


def main() -> None:
    t0 = time.time()
    cfg = load_config()
    staging_dir = REPO_ROOT / cfg["paths"]["lake_staging"]
    mapping_csv = REPO_ROOT / cfg["paths"]["vehicle_route_mapping"]

    lat_min = float(cfg["spatial"]["lat_min"])
    lat_max = float(cfg["spatial"]["lat_max"])
    lng_min = float(cfg["spatial"]["lng_min"])
    lng_max = float(cfg["spatial"]["lng_max"])
    max_spd = float(cfg["cleaning"]["max_valid_speed_kmh"])
    polygon = cfg["calendar"]["parade_closure_polygon_wgs84"]

    staging_bytes = sum(p.stat().st_size for p in staging_dir.glob("*.parquet"))

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S1.1-ProfileRaw")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(str(staging_dir))

    # Add UTC & VN timestamps (no filtering!)
    df_t = (
        df.withColumn("ts_utc", F.to_timestamp(F.from_unixtime(F.col("datetime"))))
        .withColumn("ts_vn", F.from_utc_timestamp(F.col("ts_utc"), cfg["project"]["timezone"]))
        .withColumn("date_vn", F.date_format(F.col("ts_vn"), "yyyy-MM-dd"))
        .withColumn("hour_utc", F.hour(F.col("ts_utc")))
        .withColumn("hour_vn", F.hour(F.col("ts_vn")))
        .withColumn("dow_vn", F.dayofweek(F.col("ts_vn")))  # 1=Sun .. 7=Sat
    )

    print("[S1.1] Pass 1: Overall stats, protobuf field semantics, coordinate orientation...")
    is_std = F.col("x").between(lng_min, lng_max) & F.col("y").between(lat_min, lat_max)
    is_swp = F.col("x").between(lat_min, lat_max) & F.col("y").between(lng_min, lng_max)

    all_fields = [
        "msgType", "vehicle", "driver", "speed", "datetime", "x", "y",
        "heading", "ignition", "aircon", "door_up", "door_down", "sos", "working",
    ]
    num_fields = {"speed", "datetime", "x", "y", "heading"}
    bool_fields = {"ignition", "aircon", "door_up", "door_down", "sos", "working"}
    str_fields = {"msgType", "vehicle", "driver"}

    agg_exprs = [
        F.count("*").alias("total_rows"),
        F.countDistinct("vehicle").alias("distinct_vehicles"),
        F.countDistinct("date_vn").alias("distinct_dates_vn"),
        F.min("datetime").alias("min_dt"),
        F.max("datetime").alias("max_dt"),
        F.sum(F.when(is_std, 1).otherwise(0)).alias("coord_x_lng_std"),
        F.sum(F.when(~is_std & is_swp, 1).otherwise(0)).alias("coord_x_lat_swapped"),
        F.sum(F.when(~is_std & ~is_swp, 1).otherwise(0)).alias("coord_neither"),
        F.sum(F.when((F.col("x") == 0.0) & (F.col("y") == 0.0), 1).otherwise(0)).alias("coord_zero_zero"),
        F.sum(F.when(F.col("x").isNull() | F.col("y").isNull(), 1).otherwise(0)).alias("coord_null"),
        F.sum(F.when(F.coalesce(F.col("speed"), F.lit(0.0)) == 0.0, 1).otherwise(0)).alias("speed_eq_0"),
        F.sum(F.when(F.col("speed") > max_spd, 1).otherwise(0)).alias("speed_gt_85"),
        F.sum(F.when(F.col("speed") < 0.0, 1).otherwise(0)).alias("speed_lt_0"),
        F.expr("percentile_approx(CASE WHEN speed > 0 AND speed <= 85 THEN speed END, array(0.05, 0.50, 0.95))").alias("pos_speed_pcts"),
        F.sum(F.when(F.coalesce(F.col("door_up"), F.lit(False)) | F.coalesce(F.col("door_down"), F.lit(False)), 1).otherwise(0)).alias("door_open_cnt"),
        F.sum(F.when(~F.coalesce(F.col("ignition"), F.lit(False)), 1).otherwise(0)).alias("ignition_false_or_null"),
    ]
    for f in all_fields:
        agg_exprs.append(F.sum(F.when(F.col(f).isNotNull(), 1).otherwise(0)).alias(f"present_{f}"))
        if f in num_fields:
            agg_exprs.append(F.sum(F.when(F.col(f) == 0, 1).otherwise(0)).alias(f"zero_when_present_{f}"))
        elif f in bool_fields:
            agg_exprs.append(F.sum(F.when(F.col(f) == F.lit(False), 1).otherwise(0)).alias(f"zero_when_present_{f}"))
        elif f in str_fields:
            agg_exprs.append(F.sum(F.when(F.col(f) == "", 1).otherwise(0)).alias(f"zero_when_present_{f}"))

    ov = df_t.agg(*agg_exprs).collect()[0].asDict()
    total_rows = int(ov["total_rows"])
    print(f"[S1.1] Total rows = {total_rows:,}, distinct vehicles = {ov['distinct_vehicles']}")

    field_semantics = {}
    for f in all_fields:
        pres = int(ov[f"present_{f}"])
        zero_p = int(ov[f"zero_when_present_{f}"])
        field_semantics[f] = {
            "present_count": pres,
            "present_pct": round(100.0 * pres / total_rows, 4),
            "missing_pct": round(100.0 * (total_rows - pres) / total_rows, 4),
            "zero_or_false_when_present_count": zero_p,
            "zero_or_false_when_present_pct": round(100.0 * zero_p / pres, 4) if pres > 0 else 0.0,
        }

    # 20 real sample records where coordinates are neither standard nor swapped
    neither_samples = [
        r.asDict()
        for r in df_t.filter(~is_std & ~is_swp)
        .select("shard_id", "vehicle", "datetime", "x", "y", "speed", "ignition")
        .limit(20)
        .collect()
    ]

    print("[S1.1] Pass 2: Hour histograms (UTC vs VN), daily coverage, shard time ranges...")
    hist_utc = {
        int(r["hour_utc"]): int(r["cnt"])
        for r in df_t.groupBy("hour_utc").agg(F.count("*").alias("cnt")).collect()
        if r["hour_utc"] is not None
    }
    hist_vn = {
        int(r["hour_vn"]): int(r["cnt"])
        for r in df_t.groupBy("hour_vn").agg(F.count("*").alias("cnt")).collect()
        if r["hour_vn"] is not None
    }

    daily_rows = [
        {
            "date_vn": r["date_vn"],
            "rows": int(r["rows"]),
            "active_vehicles": int(r["active_vehicles"]),
        }
        for r in df_t.groupBy("date_vn")
        .agg(F.count("*").alias("rows"), F.countDistinct("vehicle").alias("active_vehicles"))
        .orderBy("date_vn")
        .collect()
    ]

    # Date x Hour coverage matrix to spot gaps
    date_hour_rows = df_t.groupBy("date_vn", "hour_vn").agg(F.count("*").alias("cnt")).collect()
    dh_map = {(r["date_vn"], int(r["hour_vn"])): int(r["cnt"]) for r in date_hour_rows if r["date_vn"] and r["hour_vn"] is not None}
    service_gap_hours = []
    for d_info in daily_rows:
        d = d_info["date_vn"]
        for h in range(5, 22):
            c = dh_map.get((d, h), 0)
            if c < 1000:
                service_gap_hours.append({"date_vn": d, "hour_vn": h, "pings": c})

    vn_tz = ZoneInfo(cfg["project"]["timezone"])
    shard_ranges = [
        {
            "shard_id": r["shard_id"],
            "rows": int(r["rows"]),
            "min_ts_vn": datetime.fromtimestamp(int(r["min_dt"]), tz=vn_tz).strftime("%Y-%m-%d %H:%M:%S") if r["min_dt"] is not None else None,
            "max_ts_vn": datetime.fromtimestamp(int(r["max_dt"]), tz=vn_tz).strftime("%Y-%m-%d %H:%M:%S") if r["max_dt"] is not None else None,
            "span_hours": round((r["max_dt"] - r["min_dt"]) / 3600.0, 2) if r["max_dt"] and r["min_dt"] else 0.0,
        }
        for r in df_t.groupBy("shard_id")
        .agg(
            F.count("*").alias("rows"),
            F.min("datetime").alias("min_dt"),
            F.max("datetime").alias("max_dt"),
        )
        .orderBy("shard_id")
        .collect()
    ]
    multi_day_shards = sum(1 for s in shard_ranges if s["span_hours"] > 24.0)

    print("[S1.1] Pass 3: Duplicate analysis (within-shard, global, payload conflict)...")
    within_shard_unique = df.select("shard_id", "vehicle", "datetime").distinct().count()
    within_shard_dups = total_rows - within_shard_unique

    payload_sig = F.concat_ws(
        "|",
        F.coalesce(F.col("x").cast("string"), F.lit("N")),
        F.coalesce(F.col("y").cast("string"), F.lit("N")),
        F.coalesce(F.col("speed").cast("string"), F.lit("N")),
        F.coalesce(F.col("ignition").cast("string"), F.lit("N")),
        F.coalesce(F.col("door_up").cast("string"), F.lit("N")),
        F.coalesce(F.col("door_down").cast("string"), F.lit("N")),
    )
    dup_stats_row = (
        df.groupBy("vehicle", "datetime")
        .agg(
            F.count("*").alias("cnt"),
            F.countDistinct(payload_sig).alias("distinct_payloads"),
        )
        .agg(
            F.count("*").alias("global_unique_keys"),
            F.sum(F.when(F.col("cnt") > 1, 1).otherwise(0)).alias("dup_key_groups"),
            F.sum(F.when(F.col("distinct_payloads") > 1, 1).otherwise(0)).alias("conflicting_dup_groups"),
        )
        .collect()[0]
    )
    global_unique = int(dup_stats_row["global_unique_keys"])
    global_dups = total_rows - global_unique
    cross_shard_dups = within_shard_unique - global_unique
    dup_groups = int(dup_stats_row["dup_key_groups"])
    conflict_groups = int(dup_stats_row["conflicting_dup_groups"])

    print("[S1.1] Pass 4: Vehicle mapping cross-check...")
    mapping_summary, mapped_vehicles = _audit_vehicle_route_mapping(mapping_csv)
    pings_in_mapping = df.filter(F.col("vehicle").isin(list(mapped_vehicles))).count()
    mapping_summary["pings_with_vehicle_in_mapping_pct"] = round(100.0 * pings_in_mapping / total_rows, 4)

    print("[S1.1] Pass 5: Sampling interval (dt) & moving >5 km/h among speed-missing pings...")
    dedup_df = df_t.dropDuplicates(["vehicle", "datetime"])
    w = Window.partitionBy("vehicle").orderBy("datetime")
    seg_df = (
        dedup_df.withColumn("prev_dt", F.lag("datetime").over(w))
        .withColumn("prev_x", F.lag("x").over(w))
        .withColumn("prev_y", F.lag("y").over(w))
        .withColumn("dt", F.col("datetime") - F.col("prev_dt"))
        .filter(F.col("dt") > 0)
    )
    # Haversine using standard orientation (x=lng, y=lat)
    lat1 = F.radians(F.col("prev_y"))
    lat2 = F.radians(F.col("y"))
    dlat = lat2 - lat1
    dlng = F.radians(F.col("x") - F.col("prev_x"))
    a = F.pow(F.sin(dlat / 2.0), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlng / 2.0), 2)
    dist_m = F.lit(6371000.0) * F.lit(2.0) * F.asin(F.sqrt(F.least(F.lit(1.0), a)))
    v_gps_kmh = (dist_m / F.col("dt")) * F.lit(3.6)

    dt_stats = (
        seg_df.withColumn("v_gps_kmh", v_gps_kmh)
        .agg(
            F.count("*").alias("total_intervals"),
            F.expr("percentile_approx(dt, array(0.05, 0.50, 0.95))").alias("dt_pcts"),
            F.sum(F.when(F.col("dt") > 60, 1).otherwise(0)).alias("dt_gt_60"),
            F.sum(F.when(F.col("dt") > 300, 1).otherwise(0)).alias("dt_gt_300"),
            F.sum(
                F.when(
                    F.col("speed").isNull() & (F.col("dt") <= 60) & F.col("x").between(lng_min, lng_max) & F.col("y").between(lat_min, lat_max) & F.col("prev_x").between(lng_min, lng_max) & F.col("prev_y").between(lat_min, lat_max),
                    1,
                ).otherwise(0)
            ).alias("missing_speed_valid_segs"),
            F.sum(
                F.when(
                    F.col("speed").isNull() & (F.col("dt") <= 60) & F.col("x").between(lng_min, lng_max) & F.col("y").between(lat_min, lat_max) & F.col("prev_x").between(lng_min, lng_max) & F.col("prev_y").between(lat_min, lat_max) & (F.col("v_gps_kmh") > 5.0) & (F.col("v_gps_kmh") <= max_spd),
                    1,
                ).otherwise(0)
            ).alias("missing_speed_moving_gt5"),
        )
        .collect()[0]
    )
    tot_int = int(dt_stats["total_intervals"])
    ms_valid = int(dt_stats["missing_speed_valid_segs"])
    ms_mov = int(dt_stats["missing_speed_moving_gt5"])

    print("[S1.1] Pass 6: Verifying parade closure dates inside District 1 polygon...")
    in_poly = _point_in_polygon_expr(F.col("x"), F.col("y"), polygon)
    poly_hourly = (
        dedup_df.filter(in_poly)
        .groupBy("date_vn", "dow_vn", "hour_vn")
        .agg(F.count("*").alias("pings"), F.countDistinct("vehicle").alias("vehicles"))
        .collect()
    )
    # Build lookup: (date_vn, hour_vn) -> (pings, vehicles)
    poly_map = {(r["date_vn"], int(r["hour_vn"])): (int(r["pings"]), int(r["vehicles"])) for r in poly_hourly}
    # Normal baseline dates: 2025-03-20 .. 2025-04-17 excluding 2025-04-07 (holiday)
    normal_dates_by_dow = defaultdict(list)
    for d_info in daily_rows:
        d = d_info["date_vn"]
        if "2025-03-20" <= d <= "2025-04-17" and d != "2025-04-07":
            dow = datetime.strptime(d, "%Y-%m-%d").weekday()  # 0=Mon..6=Sun
            normal_dates_by_dow[dow].append(d)

    parade_verification = []
    for ev in cfg["calendar"]["parade_closure_events"]:
        ev_date = ev["date"]
        h_start = int(ev["window_ict"][0].split(":")[0])
        h_end = int(ev["window_ict"][1].split(":")[0])
        dow = datetime.strptime(ev_date, "%Y-%m-%d").weekday()
        ctrl_dates = normal_dates_by_dow[dow]

        ev_pings = sum(poly_map.get((ev_date, h), (0, 0))[0] for h in range(h_start, h_end + 1))
        ev_max_veh = max((poly_map.get((ev_date, h), (0, 0))[1] for h in range(h_start, h_end + 1)), default=0)

        ctrl_pings_list = [
            sum(poly_map.get((cd, h), (0, 0))[0] for h in range(h_start, h_end + 1))
            for cd in ctrl_dates
        ]
        ctrl_avg_pings = sum(ctrl_pings_list) / len(ctrl_pings_list) if ctrl_pings_list else 0.0
        drop_pct = round(100.0 * (1.0 - ev_pings / ctrl_avg_pings), 2) if ctrl_avg_pings > 0 else 0.0

        ev_city_pings = sum(dh_map.get((ev_date, h), 0) for h in range(h_start, h_end + 1))
        ctrl_city_list = [sum(dh_map.get((cd, h), 0) for h in range(h_start, h_end + 1)) for cd in ctrl_dates]
        ctrl_avg_city = sum(ctrl_city_list) / len(ctrl_city_list) if ctrl_city_list else 0.0
        city_drop_pct = round(100.0 * (1.0 - ev_city_pings / ctrl_avg_city), 2) if ctrl_avg_city > 0 else 0.0
        outage_caveat = city_drop_pct >= 30.0
        if drop_pct >= 25.0 and not outage_caveat:
            status = "verified_by_data"
        elif drop_pct >= 25.0 and outage_caveat:
            status = "verified_with_citywide_outage_caveat"
        else:
            status = "unverified_by_data"

        parade_verification.append({
            "date": ev_date,
            "stage": ev["stage"],
            "window_ict": ev["window_ict"],
            "control_same_dow_dates": ctrl_dates,
            "event_polygon_pings": ev_pings,
            "control_avg_polygon_pings": round(ctrl_avg_pings, 1),
            "ping_drop_pct": drop_pct,
            "event_citywide_pings": ev_city_pings,
            "control_avg_citywide_pings": round(ctrl_avg_city, 1),
            "citywide_drop_pct": city_drop_pct,
            "confounded_by_citywide_outage": outage_caveat,
            "event_peak_vehicles_in_polygon": ev_max_veh,
            "status": status,
        })

    spark.stop()
    runtime_s = round(time.time() - t0, 2)

    min_dt_int = int(ov["min_dt"]) if ov["min_dt"] is not None else None
    max_dt_int = int(ov["max_dt"]) if ov["max_dt"] is not None else None
    min_ts_utc_str = datetime.fromtimestamp(min_dt_int, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if min_dt_int is not None else None
    max_ts_utc_str = datetime.fromtimestamp(max_dt_int, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if max_dt_int is not None else None
    min_ts_vn_str = datetime.fromtimestamp(min_dt_int, tz=vn_tz).strftime("%Y-%m-%d %H:%M:%S") if min_dt_int is not None else None
    max_ts_vn_str = datetime.fromtimestamp(max_dt_int, tz=vn_tz).strftime("%Y-%m-%d %H:%M:%S") if max_dt_int is not None else None

    result_data = {
        "overview": {
            "total_rows": total_rows,
            "distinct_vehicles": int(ov["distinct_vehicles"]),
            "distinct_dates_vn": int(ov["distinct_dates_vn"]),
            "avg_rows_per_day": round(total_rows / max(int(ov["distinct_dates_vn"]), 1), 1),
            "avg_active_vehicles_per_day": round(sum(d["active_vehicles"] for d in daily_rows) / max(len(daily_rows), 1), 1),
            "min_ts_utc": min_ts_utc_str,
            "max_ts_utc": max_ts_utc_str,
            "min_ts_vn": min_ts_vn_str,
            "max_ts_vn": max_ts_vn_str,
            "staging_size_gb": round(staging_bytes / (1024 ** 3), 3),
            "runtime_s": runtime_s,
        },
        "duplicates": {
            "total_rows": total_rows,
            "within_shard_unique": within_shard_unique,
            "within_shard_duplicates": within_shard_dups,
            "within_shard_dup_pct": round(100.0 * within_shard_dups / total_rows, 4),
            "cross_shard_duplicates": cross_shard_dups,
            "cross_shard_dup_pct": round(100.0 * cross_shard_dups / total_rows, 4),
            "global_unique_rows": global_unique,
            "global_duplicates": global_dups,
            "global_dup_pct": round(100.0 * global_dups / total_rows, 4),
            "duplicate_key_groups": dup_groups,
            "conflicting_payload_groups": conflict_groups,
            "conflicting_payload_pct_of_dup_groups": round(100.0 * conflict_groups / max(dup_groups, 1), 4),
        },
        "field_semantics": field_semantics,
        "missing_speed_movement_check": {
            "valid_segments_with_missing_speed_dt_le_60s": ms_valid,
            "moving_gt_5kmh_count": ms_mov,
            "moving_gt_5kmh_pct": round(100.0 * ms_mov / max(ms_valid, 1), 4),
        },
        "coordinates": {
            "x_lng_y_lat_standard_count": int(ov["coord_x_lng_std"]),
            "x_lng_y_lat_standard_pct": round(100.0 * int(ov["coord_x_lng_std"]) / total_rows, 4),
            "x_lat_y_lng_swapped_count": int(ov["coord_x_lat_swapped"]),
            "x_lat_y_lng_swapped_pct": round(100.0 * int(ov["coord_x_lat_swapped"]) / total_rows, 4),
            "neither_or_outside_bbox_count": int(ov["coord_neither"]),
            "neither_or_outside_bbox_pct": round(100.0 * int(ov["coord_neither"]) / total_rows, 4),
            "zero_zero_count": int(ov["coord_zero_zero"]),
            "null_coord_count": int(ov["coord_null"]),
            "neither_samples_20": neither_samples,
        },
        "sampling_interval_dt_sec": {
            "total_intervals": tot_int,
            "p5": float(dt_stats["dt_pcts"][0]) if dt_stats["dt_pcts"] else None,
            "p50": float(dt_stats["dt_pcts"][1]) if dt_stats["dt_pcts"] else None,
            "p95": float(dt_stats["dt_pcts"][2]) if dt_stats["dt_pcts"] else None,
            "gt_60s_pct": round(100.0 * int(dt_stats["dt_gt_60"]) / max(tot_int, 1), 4),
            "gt_300s_pct": round(100.0 * int(dt_stats["dt_gt_300"]) / max(tot_int, 1), 4),
        },
        "speed_door_ignition": {
            "speed_eq_0_or_missing_pct": round(100.0 * int(ov["speed_eq_0"]) / total_rows, 4),
            "speed_gt_85_pct": round(100.0 * int(ov["speed_gt_85"]) / total_rows, 4),
            "speed_lt_0_pct": round(100.0 * int(ov["speed_lt_0"]) / total_rows, 4),
            "positive_speed_p5_p50_p95": [round(float(v), 2) for v in (ov["pos_speed_pcts"] or [])],
            "door_up_or_down_true_pct": round(100.0 * int(ov["door_open_cnt"]) / total_rows, 4),
            "ignition_false_or_missing_pct": round(100.0 * int(ov["ignition_false_or_null"]) / total_rows, 4),
        },
        "vehicle_route_mapping_audit": mapping_summary,
        "hour_histogram_utc": {str(h): hist_utc.get(h, 0) for h in range(24)},
        "hour_histogram_vn": {str(h): hist_vn.get(h, 0) for h in range(24)},
        "daily_coverage_vn": daily_rows,
        "service_gap_hours_lt_1000_pings": service_gap_hours,
        "shard_time_summary": {
            "total_shards": len(shard_ranges),
            "multi_day_shards_gt_24h": multi_day_shards,
            "top_10_longest_span_shards": sorted(shard_ranges, key=lambda x: x["span_hours"], reverse=True)[:10],
        },
        "parade_closure_verification": parade_verification,
    }

    out = write_result(
        name="01_data_profile",
        data=result_data,
        script="pipelines/batch/01_profile_raw.py",
        input_ref=cfg["paths"]["lake_staging"],
        date_range=[result_data["overview"]["min_ts_vn"][:10], result_data["overview"]["max_ts_vn"][:10]],
        filters="lossless staging (no cleaning); dt/movement/parade computed on global deduped (vehicle, datetime)",
        rows_in=total_rows,
        runtime_s=runtime_s,
    )
    # Also write full 517-shard min/max table to CSV for traceability
    shard_csv = REPO_ROOT / "results" / "01_shard_time_ranges.csv"
    with shard_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=["shard_id", "rows", "min_ts_vn", "max_ts_vn", "span_hours"])
        writer.writeheader()
        writer.writerows(shard_ranges)

    print(f"[S1.1] Done in {runtime_s}s -> {out} & {shard_csv}")


if __name__ == "__main__":
    main()
