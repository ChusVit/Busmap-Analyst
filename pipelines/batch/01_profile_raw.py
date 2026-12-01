"""
S1.1 — Comprehensive Raw Data Profiling (`pipelines/batch/01_profile_raw.py`).

Reads ONLY from lossless Staging Parquet (`data/lake/staging/` from S1.0).
Outputs:
  - `results/01_data_profile.json` (with `_meta` provenance block)
  - `results/01_outage_hours.csv` (relative outage detection on deduped pings)
  - `results/01_shard_time_ranges.csv` (all 517 shards min/max ICT time ranges)

All date ranges and thresholds are read from `config/project.yaml` (no hardcoding).
"""
from __future__ import annotations

import atexit
import csv
import os
import shutil
import statistics
import sys
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple
from zoneinfo import ZoneInfo

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import write_result


def _point_in_polygon_expr(x_col, y_col, polygon: List[List[float]]):
    """Ray-casting point-in-polygon as a pure Spark SQL Column expression (no Python UDF)."""
    pts = polygon[:-1] if polygon[0] == polygon[-1] else polygon
    n = len(pts)
    crossings = F.lit(0)
    for i in range(n):
        x1, y1 = float(pts[i][0]), float(pts[i][1])
        x2, y2 = float(pts[(i + 1) % n][0]), float(pts[(i + 1) % n][1])
        cond_y = (F.lit(y1) > y_col) != (F.lit(y2) > y_col)
        if y2 != y1:
            x_intersect = F.lit(x1) + (y_col - F.lit(y1)) * F.lit((x2 - x1) / (y2 - y1))
            cond_x = x_col < x_intersect
            crossings = crossings + F.when(cond_y & cond_x, 1).otherwise(0)
    return (crossings % 2) == 1


def _haversine_m_expr(lat1_col, lng1_col, lat2_col, lng2_col):
    """Haversine distance in meters as a pure Spark SQL Column expression."""
    lat1 = F.radians(lat1_col)
    lat2 = F.radians(lat2_col)
    dlat = lat2 - lat1
    dlng = F.radians(lng2_col - lng1_col)
    a = F.pow(F.sin(dlat / 2.0), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlng / 2.0), 2)
    return F.lit(6371000.0) * F.lit(2.0) * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))))


def _audit_vehicle_route_mapping(csv_path: Path) -> Tuple[Dict[str, Any], Set[str]]:
    veh_routes: Dict[str, Set[str]] = defaultdict(set)
    veh_routes_norm: Dict[str, Set[str]] = defaultdict(set)
    raw_routes: Set[str] = set()
    norm_routes: Set[str] = set()
    total_rows = 0
    with csv_path.open("r", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            total_rows += 1
            v = (row.get("vehicle") or "").strip()
            r = (row.get("route_no") or "").strip()
            if not v:
                continue
            r_norm = r.lstrip("0") or "0"
            veh_routes[v].add(r)
            veh_routes_norm[v].add(r_norm)
            raw_routes.add(r)
            norm_routes.add(r_norm)

    multi_raw = sum(1 for rs in veh_routes.values() if len(rs) > 1)
    multi_norm = sum(1 for rs in veh_routes_norm.values() if len(rs) > 1)
    leading_zero_variants = sorted(r for r in raw_routes if r.startswith("0") and (r.lstrip("0") or "0") in raw_routes)
    summary = {
        "csv_rows": total_rows,
        "distinct_vehicles_in_csv": len(veh_routes),
        "vehicles_with_multiple_routes_raw": multi_raw,
        "vehicles_with_multiple_routes_normalized": multi_norm,
        "distinct_route_codes_raw": len(raw_routes),
        "distinct_route_codes_normalized": len(norm_routes),
        "leading_zero_route_variants": leading_zero_variants,
    }
    return summary, set(veh_routes.keys())


def _day_type(date_str: str, holidays: Set[str], comp_workdays: Set[str]) -> str:
    if date_str in comp_workdays:
        return "weekday"
    if date_str in holidays:
        return "sun_holiday"
    dow = datetime.strptime(date_str, "%Y-%m-%d").weekday()  # 0=Mon..6=Sun
    if dow == 5:
        return "sat"
    if dow == 6:
        return "sun_holiday"
    return "weekday"


def _hhmm_to_min(hhmm: str) -> int:
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


def main() -> None:
    t0 = time.time()
    cfg = load_config()
    staging_dir = REPO_ROOT / cfg["paths"]["lake_staging"]
    mapping_csv = REPO_ROOT / cfg["paths"]["vehicle_route_mapping"]
    tz_name = cfg["project"]["timezone"]
    vn_tz = ZoneInfo(tz_name)

    lat_min = float(cfg["spatial"]["lat_min"])
    lat_max = float(cfg["spatial"]["lat_max"])
    lng_min = float(cfg["spatial"]["lng_min"])
    lng_max = float(cfg["spatial"]["lng_max"])
    max_spd = float(cfg["cleaning"]["max_valid_speed_kmh"])
    max_dt = int(cfg["cleaning"]["max_segment_dt_sec"])

    prof_cfg = cfg["profiling"]
    outage_ratio = float(prof_cfg["outage_relative_ratio"])
    parade_verify_drop = float(prof_cfg["parade_verify_drop_pct"])
    parade_outage_city_min = float(prof_cfg["parade_outage_city_ratio_min"])
    mov_low = float(prof_cfg["moving_check_speed_kmh_low"])
    mov_high = float(prof_cfg["moving_check_speed_kmh_high"])
    mov_dist_m = float(prof_cfg["moving_check_dist_m"])
    round_dec = int(prof_cfg["coord_round_decimals"])
    nd_max_dt = int(prof_cfg["near_dup_max_dt_sec"])
    nd_round_dec = int(prof_cfg["near_dup_round_decimals"])
    nd_max_dist_m = float(prof_cfg["near_dup_max_dist_m"])
    samples_per_veh = int(prof_cfg["out_of_bbox_samples_per_vehicle"])
    apr30_clean_window = list(prof_cfg["parade_apr30_clean_window_ict"])

    cal = cfg["calendar"]
    polygon = cal["parade_closure_polygon_wgs84"]
    holidays: Set[str] = {h["date"] for h in cal["public_holidays"]}
    comp_workdays: Set[str] = {w["date"] for w in cal["compensatory_workdays"]}
    parade_dates: Set[str] = {e["date"] for e in cal["parade_closure_events"]}
    train_start = cfg["splits"]["train_start"]
    val_end = cfg["splits"]["val_end"]

    staging_bytes = sum(p.stat().st_size for p in staging_dir.glob("*.parquet"))

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S1.1-ProfileRaw-v2")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(str(staging_dir))

    df_t = (
        df.withColumn("ts_utc", F.to_timestamp(F.from_unixtime(F.col("datetime"))))
        .withColumn("ts_vn", F.from_utc_timestamp(F.col("ts_utc"), tz_name))
        .withColumn("date_vn", F.date_format(F.col("ts_vn"), "yyyy-MM-dd"))
        .withColumn("hour_utc", F.hour(F.col("ts_utc")))
        .withColumn("hour_vn", F.hour(F.col("ts_vn")))
        .withColumn("minute_vn", F.minute(F.col("ts_vn")))
    )

    # ------------------------------------------------------------------
    # Pass 1: Overall stats, protobuf field semantics, coordinate orientation
    # ------------------------------------------------------------------
    print("[S1.1] Pass 1: Overall stats, protobuf field semantics, coordinate orientation...")
    is_std = F.col("x").between(lng_min, lng_max) & F.col("y").between(lat_min, lat_max)
    is_swp = F.col("x").between(lat_min, lat_max) & F.col("y").between(lng_min, lng_max)
    is_absurd = (F.abs(F.col("x")) > 180.0) | (F.abs(F.col("y")) > 90.0)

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
        F.sum(F.when(is_absurd, 1).otherwise(0)).alias("coord_absurd"),
        F.sum(F.when((F.col("x") == 0.0) & (F.col("y") == 0.0), 1).otherwise(0)).alias("coord_zero_zero"),
        F.sum(F.when(F.col("x").isNull() | F.col("y").isNull(), 1).otherwise(0)).alias("coord_null"),
        F.sum(F.when(F.coalesce(F.col("speed"), F.lit(0.0)) == 0.0, 1).otherwise(0)).alias("speed_eq_0"),
        F.sum(F.when(F.col("speed") > max_spd, 1).otherwise(0)).alias("speed_gt_max"),
        F.sum(F.when(F.col("speed") < 0.0, 1).otherwise(0)).alias("speed_lt_0"),
        F.expr(
            f"percentile_approx(CASE WHEN speed > 0 AND speed <= {max_spd} THEN speed END, array(0.05, 0.50, 0.95))"
        ).alias("pos_speed_pcts"),
        F.sum(
            F.when(F.coalesce(F.col("door_up"), F.lit(False)) | F.coalesce(F.col("door_down"), F.lit(False)), 1).otherwise(0)
        ).alias("door_open_cnt"),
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
    min_dt_int = int(ov["min_dt"])
    max_dt_int = int(ov["max_dt"])
    min_ts_utc_str = datetime.fromtimestamp(min_dt_int, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    max_ts_utc_str = datetime.fromtimestamp(max_dt_int, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    min_ts_vn_dt = datetime.fromtimestamp(min_dt_int, tz=vn_tz)
    max_ts_vn_dt = datetime.fromtimestamp(max_dt_int, tz=vn_tz)
    min_ts_vn_str = min_ts_vn_dt.strftime("%Y-%m-%d %H:%M:%S")
    max_ts_vn_str = max_ts_vn_dt.strftime("%Y-%m-%d %H:%M:%S")
    boundary_dates = {min_ts_vn_str[:10], max_ts_vn_str[:10]}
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

    # ------------------------------------------------------------------
    # Pass 1b: Out-of-bbox per-vehicle breakdown + stratified samples
    # ------------------------------------------------------------------
    print("[S1.1] Pass 1b: Out-of-bbox per-vehicle breakdown & stratified sampling...")
    oob_df = df_t.filter(~is_std & ~is_swp)
    oob_by_veh_rows = (
        oob_df.groupBy("vehicle")
        .agg(
            F.count("*").alias("out_pings"),
            F.sum(F.when(is_absurd, 1).otherwise(0)).alias("absurd_pings"),
            F.min(F.when(~is_absurd, F.col("x"))).alias("min_x_valid"),
            F.max(F.when(~is_absurd, F.col("x"))).alias("max_x_valid"),
            F.min(F.when(~is_absurd, F.col("y"))).alias("min_y_valid"),
            F.max(F.when(~is_absurd, F.col("y"))).alias("max_y_valid"),
            F.avg(F.when(~is_absurd, F.col("x"))).alias("mean_x_valid"),
            F.avg(F.when(~is_absurd, F.col("y"))).alias("mean_y_valid"),
            F.max(F.abs(F.col("x"))).alias("max_abs_x"),
            F.max(F.abs(F.col("y"))).alias("max_abs_y"),
        )
        .collect()
    )
    oob_veh_ids = [r["vehicle"] for r in oob_by_veh_rows]
    veh_totals_map = {}
    if oob_veh_ids:
        veh_totals_map = {
            r["vehicle"]: int(r["cnt"])
            for r in df_t.filter(F.col("vehicle").isin(oob_veh_ids))
            .groupBy("vehicle")
            .agg(F.count("*").alias("cnt"))
            .collect()
        }

    oob_by_vehicle = []
    for r in sorted(oob_by_veh_rows, key=lambda row: int(row["out_pings"]), reverse=True):
        v = r["vehicle"]
        out_p = int(r["out_pings"])
        tot_v = veh_totals_map.get(v, out_p)
        oob_by_vehicle.append({
            "vehicle": v,
            "out_pings": out_p,
            "total_vehicle_pings": tot_v,
            "out_pct": round(100.0 * out_p / max(tot_v, 1), 4),
            "absurd_pings": int(r["absurd_pings"]),
            "min_x_valid": round(float(r["min_x_valid"]), 6) if r["min_x_valid"] is not None else None,
            "max_x_valid": round(float(r["max_x_valid"]), 6) if r["max_x_valid"] is not None else None,
            "min_y_valid": round(float(r["min_y_valid"]), 6) if r["min_y_valid"] is not None else None,
            "max_y_valid": round(float(r["max_y_valid"]), 6) if r["max_y_valid"] is not None else None,
            "mean_x_valid": round(float(r["mean_x_valid"]), 4) if r["mean_x_valid"] is not None else None,
            "mean_y_valid": round(float(r["mean_y_valid"]), 4) if r["mean_y_valid"] is not None else None,
            "max_abs_x": float(r["max_abs_x"]) if r["max_abs_x"] is not None else None,
            "max_abs_y": float(r["max_abs_y"]) if r["max_abs_y"] is not None else None,
        })

    w_oob = Window.partitionBy("vehicle").orderBy("datetime", "shard_id")
    oob_stratified_samples = [
        r.asDict()
        for r in oob_df.withColumn("_rn", F.row_number().over(w_oob))
        .filter(F.col("_rn") <= samples_per_veh)
        .select("vehicle", "shard_id", "date_vn", "datetime", "x", "y", "speed", "ignition")
        .orderBy("vehicle", "datetime")
        .collect()
    ]

    # ------------------------------------------------------------------
    # Pass 2: Hour histograms (UTC vs VN), raw daily coverage, shard ranges
    # ------------------------------------------------------------------
    print("[S1.1] Pass 2: Hour histograms (UTC vs VN), raw daily coverage, shard time ranges...")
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
    daily_raw_map = {
        r["date_vn"]: (int(r["rows"]), int(r["active_vehicles"]))
        for r in df_t.groupBy("date_vn")
        .agg(F.count("*").alias("rows"), F.countDistinct("vehicle").alias("active_vehicles"))
        .collect()
    }

    shard_ranges = [
        {
            "shard_id": r["shard_id"],
            "rows": int(r["rows"]),
            "min_ts_vn": datetime.fromtimestamp(int(r["min_dt"]), tz=vn_tz).strftime("%Y-%m-%d %H:%M:%S")
            if r["min_dt"] is not None
            else None,
            "max_ts_vn": datetime.fromtimestamp(int(r["max_dt"]), tz=vn_tz).strftime("%Y-%m-%d %H:%M:%S")
            if r["max_dt"] is not None
            else None,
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

    # ------------------------------------------------------------------
    # Pass 3: Exact duplicates & rounded payload conflicts (per-field + distance)
    # ------------------------------------------------------------------
    print("[S1.1] Pass 3: Exact duplicates & rounded payload conflicts (per-field + distance m)...")
    within_shard_unique = df.select("shard_id", "vehicle", "datetime").distinct().count()
    within_shard_dups = total_rows - within_shard_unique

    x_r = F.round(F.col("x"), round_dec)
    y_r = F.round(F.col("y"), round_dec)
    valid_ll = (F.abs(F.col("x")) <= 180.0) & (F.abs(F.col("y")) <= 90.0)

    dup_groups_df = (
        df.groupBy("vehicle", "datetime")
        .agg(
            F.count("*").alias("cnt"),
            F.countDistinct(F.concat_ws("|", x_r.cast("string"), y_r.cast("string"))).alias("d_xy"),
            F.countDistinct(F.coalesce(F.col("speed"), F.lit(-1.0))).alias("d_speed"),
            F.countDistinct(F.coalesce(F.col("ignition"), F.lit(False))).alias("d_ign"),
            F.countDistinct(F.coalesce(F.col("door_up"), F.lit(False))).alias("d_du"),
            F.countDistinct(F.coalesce(F.col("door_down"), F.lit(False))).alias("d_dd"),
            F.min(F.when(valid_ll, x_r)).alias("min_x"),
            F.max(F.when(valid_ll, x_r)).alias("max_x"),
            F.min(F.when(valid_ll, y_r)).alias("min_y"),
            F.max(F.when(valid_ll, y_r)).alias("max_y"),
        )
    )

    xy_spread_m = F.when(
        (F.col("d_xy") > 1) & F.col("min_x").isNotNull() & F.col("max_x").isNotNull(),
        _haversine_m_expr(F.col("min_y"), F.col("min_x"), F.col("max_y"), F.col("max_x")),
    )
    any_conflict_rounded = (
        (F.col("d_xy") > 1)
        | (F.col("d_speed") > 1)
        | (F.col("d_ign") > 1)
        | (F.col("d_du") > 1)
        | (F.col("d_dd") > 1)
    )

    dup_stats_row = (
        dup_groups_df.withColumn("xy_spread_m", xy_spread_m)
        .agg(
            F.count("*").alias("global_unique_keys"),
            F.sum(F.when(F.col("cnt") > 1, 1).otherwise(0)).alias("dup_key_groups"),
            F.sum(F.when((F.col("cnt") > 1) & any_conflict_rounded, 1).otherwise(0)).alias("conflict_any"),
            F.sum(F.when((F.col("cnt") > 1) & (F.col("d_xy") > 1), 1).otherwise(0)).alias("conflict_xy"),
            F.sum(F.when((F.col("cnt") > 1) & (F.col("d_speed") > 1), 1).otherwise(0)).alias("conflict_speed"),
            F.sum(F.when((F.col("cnt") > 1) & (F.col("d_ign") > 1), 1).otherwise(0)).alias("conflict_ign"),
            F.sum(F.when((F.col("cnt") > 1) & (F.col("d_du") > 1), 1).otherwise(0)).alias("conflict_du"),
            F.sum(F.when((F.col("cnt") > 1) & (F.col("d_dd") > 1), 1).otherwise(0)).alias("conflict_dd"),
            F.expr("percentile_approx(xy_spread_m, array(0.50, 0.95, 0.99))").alias("xy_spread_pcts"),
            F.max("xy_spread_m").alias("xy_spread_max"),
        )
        .collect()[0]
    )
    global_unique = int(dup_stats_row["global_unique_keys"])
    global_dups = total_rows - global_unique
    cross_shard_dups = within_shard_unique - global_unique
    dup_groups = int(dup_stats_row["dup_key_groups"])
    conflict_any = int(dup_stats_row["conflict_any"])
    conflict_xy = int(dup_stats_row["conflict_xy"])
    conflict_speed = int(dup_stats_row["conflict_speed"])
    conflict_ign = int(dup_stats_row["conflict_ign"])
    conflict_du = int(dup_stats_row["conflict_du"])
    conflict_dd = int(dup_stats_row["conflict_dd"])
    xy_pcts = dup_stats_row["xy_spread_pcts"] or []

    # ------------------------------------------------------------------
    # Pass 4: Vehicle mapping cross-check (pure JVM isin)
    # ------------------------------------------------------------------
    print("[S1.1] Pass 4: Vehicle mapping cross-check...")
    mapping_summary, mapped_vehicles = _audit_vehicle_route_mapping(mapping_csv)
    pings_in_mapping = df.filter(F.col("vehicle").isin(list(mapped_vehicles))).count()
    mapping_summary["pings_with_vehicle_in_mapping_pct"] = round(100.0 * pings_in_mapping / total_rows, 4)

    # ------------------------------------------------------------------
    # Deterministic global exact dedup for Passes 5 & 6
    # Tie-break: most non-null fields -> smallest shard_id
    # Materialize once to temp Parquet (~1.3 GB) so Passes 5 & 6 avoid 4x re-shuffle
    # ------------------------------------------------------------------
    print("[S1.1] Materializing deterministic global exact-deduped staging to temp Parquet...")
    non_null_score = sum(
        F.when(F.col(c).isNotNull(), 1).otherwise(0)
        for c in ["driver", "speed", "heading", "ignition", "aircon", "door_up", "door_down", "working"]
    )
    w_dedup = Window.partitionBy("vehicle", "datetime").orderBy(non_null_score.desc(), F.col("shard_id").asc())
    tmp_dedup_dir = tempfile.mkdtemp(prefix="co5135_s11_dedup_")
    atexit.register(shutil.rmtree, tmp_dedup_dir, True)
    (
        df_t.withColumn("_rn", F.row_number().over(w_dedup))
        .filter(F.col("_rn") == 1)
        .select("shard_id", "vehicle", "datetime", "x", "y", "speed", "date_vn", "hour_vn", "minute_vn")
        .write.mode("overwrite")
        .parquet(tmp_dedup_dir)
    )
    dedup_df = spark.read.parquet(tmp_dedup_dir)

    # ------------------------------------------------------------------
    # Pass 5: Single window pass on dedup_df for dt, movement check (5 & 10 km/h / 30m),
    #         AND near-duplicate measurement (overall, by date, by shard pair)
    # ------------------------------------------------------------------
    print("[S1.1] Pass 5: dt, speed-missing movement (5 & 10 km/h / 30m), and near-duplicate measurement...")
    w_veh = Window.partitionBy("vehicle").orderBy("datetime")
    seg_base = (
        dedup_df.withColumn("prev_dt", F.lag("datetime").over(w_veh))
        .withColumn("prev_x", F.lag("x").over(w_veh))
        .withColumn("prev_y", F.lag("y").over(w_veh))
        .withColumn("prev_shard", F.lag("shard_id").over(w_veh))
        .withColumn("dt", F.col("datetime") - F.col("prev_dt"))
    )
    both_valid_ll = (
        (F.abs(F.col("x")) <= 180.0)
        & (F.abs(F.col("y")) <= 90.0)
        & (F.abs(F.col("prev_x")) <= 180.0)
        & (F.abs(F.col("prev_y")) <= 90.0)
    )
    both_in_bbox = (
        F.col("x").between(lng_min, lng_max)
        & F.col("y").between(lat_min, lat_max)
        & F.col("prev_x").between(lng_min, lng_max)
        & F.col("prev_y").between(lat_min, lat_max)
    )
    dist_m = F.when(both_valid_ll, _haversine_m_expr(F.col("prev_y"), F.col("prev_x"), F.col("y"), F.col("x")))
    v_gps_kmh = (dist_m / F.col("dt")) * F.lit(3.6)

    is_near_dup = (
        (F.col("dt") > 0)
        & (F.col("dt") <= nd_max_dt)
        & (
            (
                (F.round(F.col("x"), nd_round_dec) == F.round(F.col("prev_x"), nd_round_dec))
                & (F.round(F.col("y"), nd_round_dec) == F.round(F.col("prev_y"), nd_round_dec))
            )
            | (both_valid_ll & (dist_m < nd_max_dist_m))
        )
    )

    ms_valid_cond = F.col("speed").isNull() & (F.col("dt") > 0) & (F.col("dt") <= max_dt) & both_in_bbox

    seg_enriched = (
        seg_base.withColumn("dist_m", dist_m)
        .withColumn("v_gps_kmh", v_gps_kmh)
        .withColumn("is_near_dup", is_near_dup)
        .persist(StorageLevel.DISK_ONLY)
    )

    dt_stats = (
        seg_enriched.agg(
            F.sum(F.when(F.col("dt") > 0, 1).otherwise(0)).alias("total_intervals"),
            F.expr("percentile_approx(CASE WHEN dt > 0 THEN dt END, array(0.05, 0.50, 0.95))").alias("dt_pcts"),
            F.sum(F.when(F.col("dt") > 60, 1).otherwise(0)).alias("dt_gt_60"),
            F.sum(F.when(F.col("dt") > 300, 1).otherwise(0)).alias("dt_gt_300"),
            F.sum(F.when(ms_valid_cond, 1).otherwise(0)).alias("ms_valid"),
            F.sum(F.when(ms_valid_cond & (F.col("v_gps_kmh") > mov_low) & (F.col("v_gps_kmh") <= max_spd), 1).otherwise(0)).alias("ms_gt_5"),
            F.sum(F.when(ms_valid_cond & (F.col("v_gps_kmh") >= mov_high) & (F.col("v_gps_kmh") <= max_spd), 1).otherwise(0)).alias("ms_ge_10"),
            F.sum(F.when(ms_valid_cond & (F.col("dist_m") >= mov_dist_m) & (F.col("v_gps_kmh") <= max_spd), 1).otherwise(0)).alias("ms_dist_ge_30"),
            F.sum(
                F.when(
                    ms_valid_cond & ((F.col("v_gps_kmh") >= mov_high) | (F.col("dist_m") >= mov_dist_m)) & (F.col("v_gps_kmh") <= max_spd),
                    1,
                ).otherwise(0)
            ).alias("ms_ge_10_or_30m"),
            F.sum(F.when(F.col("is_near_dup"), 1).otherwise(0)).alias("nd_total"),
            F.sum(F.when(F.col("is_near_dup") & (F.col("shard_id") == F.col("prev_shard")), 1).otherwise(0)).alias("nd_same_shard"),
            F.sum(F.when(F.col("is_near_dup") & (F.col("shard_id") != F.col("prev_shard")), 1).otherwise(0)).alias("nd_cross_shard"),
        )
        .collect()[0]
    )
    tot_int = int(dt_stats["total_intervals"])
    ms_valid = int(dt_stats["ms_valid"])
    ms_gt_5 = int(dt_stats["ms_gt_5"])
    ms_ge_10 = int(dt_stats["ms_ge_10"])
    ms_dist_ge_30 = int(dt_stats["ms_dist_ge_30"])
    ms_ge_10_or_30m = int(dt_stats["ms_ge_10_or_30m"])
    nd_total = int(dt_stats["nd_total"])
    nd_same_shard = int(dt_stats["nd_same_shard"])
    nd_cross_shard = int(dt_stats["nd_cross_shard"])

    # Near-duplicates by date_vn
    nd_by_date_rows = (
        seg_enriched.groupBy("date_vn")
        .agg(
            F.count("*").alias("dedup_rows"),
            F.sum(F.when(F.col("is_near_dup"), 1).otherwise(0)).alias("near_dup_count"),
        )
        .orderBy("date_vn")
        .collect()
    )
    daily_dedup_map = {r["date_vn"]: int(r["dedup_rows"]) for r in nd_by_date_rows}
    nd_by_date = [
        {
            "date_vn": r["date_vn"],
            "dedup_rows": int(r["dedup_rows"]),
            "near_dup_count": int(r["near_dup_count"]),
            "near_dup_pct": round(100.0 * int(r["near_dup_count"]) / max(int(r["dedup_rows"]), 1), 4),
        }
        for r in nd_by_date_rows
    ]

    # Top 20 cross-shard overlapping pairs contributing to near-duplicates
    nd_shard_pairs = [
        {
            "shard_a": r["shard_a"],
            "shard_b": r["shard_b"],
            "near_dup_count": int(r["cnt"]),
        }
        for r in seg_enriched.filter(F.col("is_near_dup") & (F.col("shard_id") != F.col("prev_shard")))
        .withColumn("shard_a", F.least(F.col("shard_id"), F.col("prev_shard")))
        .withColumn("shard_b", F.greatest(F.col("shard_id"), F.col("prev_shard")))
        .groupBy("shard_a", "shard_b")
        .agg(F.count("*").alias("cnt"))
        .orderBy(F.col("cnt").desc())
        .limit(20)
        .collect()
    ]
    seg_enriched.unpersist()

    # ------------------------------------------------------------------
    # Pass 6: Deduped minute-level citywide & District-1 polygon counts
    #         -> relative outage detection (01_outage_hours.csv)
    #         -> minute-exact share-ratio parade verification
    # ------------------------------------------------------------------
    print("[S1.1] Pass 6: Deduped minute-level citywide & polygon counts (outage + parade verification)...")
    in_poly = _point_in_polygon_expr(F.col("x"), F.col("y"), polygon)
    minute_rows = (
        dedup_df.groupBy("date_vn", "hour_vn", "minute_vn")
        .agg(
            F.count("*").alias("city_pings"),
            F.sum(F.when(in_poly, 1).otherwise(0)).alias("poly_pings"),
        )
        .collect()
    )

    # Build hourly dedup map (date_vn, hour_vn) -> pings_dedup & minute lookup
    dh_dedup: Dict[Tuple[str, int], int] = defaultdict(int)
    min_lookup: Dict[Tuple[str, int, int], Tuple[int, int]] = {}
    for r in minute_rows:
        d = r["date_vn"]
        h = int(r["hour_vn"])
        m = int(r["minute_vn"])
        cp = int(r["city_pings"])
        pp = int(r["poly_pings"])
        dh_dedup[(d, h)] += cp
        min_lookup[(d, h, m)] = (cp, pp)

    all_dates_sorted = sorted(daily_raw_map.keys())

    # Daily coverage combining raw + dedup
    daily_coverage = []
    for d in all_dates_sorted:
        r_raw, act_v = daily_raw_map[d]
        r_dedup = daily_dedup_map.get(d, 0)
        daily_coverage.append({
            "date_vn": d,
            "day_type": _day_type(d, holidays, comp_workdays),
            "is_boundary_partial_day": d in boundary_dates,
            "rows_raw": r_raw,
            "rows_dedup": r_dedup,
            "active_vehicles": act_v,
        })

    full_days = [d for d in daily_coverage if not d["is_boundary_partial_day"]]
    avg_rows_per_day_dedup = round(sum(d["rows_dedup"] for d in full_days) / max(len(full_days), 1), 1)
    avg_active_veh_full = round(sum(d["active_vehicles"] for d in full_days) / max(len(full_days), 1), 1)

    # Relative outage detection on deduped hourly pings
    # Clean baseline dates from config: train_start..val_end, excluding holidays, parade dates, and boundary dates
    baseline_dates_by_dt: Dict[str, List[str]] = defaultdict(list)
    for d in all_dates_sorted:
        if train_start <= d <= val_end and d not in holidays and d not in parade_dates and d not in boundary_dates:
            dt_label = _day_type(d, holidays, comp_workdays)
            baseline_dates_by_dt[dt_label].append(d)

    # Compute median pings per (day_type, hour_vn)
    baseline_medians: Dict[Tuple[str, int], float] = {}
    for dt_label, b_dates in baseline_dates_by_dt.items():
        for h in range(24):
            vals = [dh_dedup.get((bd, h), 0) for bd in b_dates]
            baseline_medians[(dt_label, h)] = float(statistics.median(vals)) if vals else 0.0

    # Identify all in-range (date_vn, hour_vn) hours where pings_dedup < outage_ratio * baseline_median
    outage_rows: List[Dict[str, Any]] = []
    outage_set: Set[Tuple[str, int]] = set()
    for d in all_dates_sorted:
        dt_label = _day_type(d, holidays, comp_workdays)
        for h in range(24):
            # Check if this (date_vn, hour_vn) falls inside the dataset's actual UTC coverage window
            h_start_dt = datetime.strptime(f"{d} {h:02d}:00:00", "%Y-%m-%d %H:%M:%S").replace(tzinfo=vn_tz)
            h_end_dt = h_start_dt + timedelta(hours=1) - timedelta(seconds=1)
            if h_end_dt.timestamp() < min_dt_int or h_start_dt.timestamp() > max_dt_int:
                continue
            pings = dh_dedup.get((d, h), 0)
            med = baseline_medians.get((dt_label, h), 0.0)
            ratio = round(pings / med, 4) if med > 0 else 1.0
            if med > 0 and ratio < outage_ratio:
                outage_set.add((d, h))
                outage_rows.append({
                    "date_vn": d,
                    "hour_vn": h,
                    "day_type": dt_label,
                    "pings_dedup": pings,
                    "baseline_median": round(med, 1),
                    "ratio_to_median": ratio,
                })

    outage_csv = REPO_ROOT / "results" / "01_outage_hours.csv"

    # Parade closure verification (minute-exact, deduped share-ratio, outage-masked)
    # Control dates: clean dates in train_start..val_end (excluding holidays, parade dates, boundary dates) with same weekday
    control_dates_by_dow: Dict[int, List[str]] = defaultdict(list)
    for d in all_dates_sorted:
        if train_start <= d <= val_end and d not in holidays and d not in parade_dates and d not in boundary_dates:
            dow = datetime.strptime(d, "%Y-%m-%d").weekday()
            control_dates_by_dow[dow].append(d)

    def _eval_parade_window(ev_date: str, stage: str, win_ict: List[str]) -> Dict[str, Any]:
        m_start = _hhmm_to_min(win_ict[0])
        m_end = _hhmm_to_min(win_ict[1])
        dow = datetime.strptime(ev_date, "%Y-%m-%d").weekday()
        ctrl_dates = control_dates_by_dow[dow]

        # Collect minutes in [m_start, m_end]
        ev_city_unmasked = 0
        ev_poly_unmasked = 0
        ev_city_masked = 0
        ev_poly_masked = 0
        valid_minutes: List[Tuple[int, int]] = []
        outage_hours_in_window: Set[int] = set()

        for mod in range(m_start, m_end + 1):
            h, m = divmod(mod, 60)
            cp, pp = min_lookup.get((ev_date, h, m), (0, 0))
            ev_city_unmasked += cp
            ev_poly_unmasked += pp
            if (ev_date, h) in outage_set:
                outage_hours_in_window.add(h)
            else:
                ev_city_masked += cp
                ev_poly_masked += pp
                valid_minutes.append((h, m))

        # Control totals on unmasked window (for citywide completeness ratio) and on masked minutes (for share ratio)
        ctrl_city_unmasked_list = []
        ctrl_city_masked_sum = 0
        ctrl_poly_masked_sum = 0
        for cd in ctrl_dates:
            c_unm = 0
            for mod in range(m_start, m_end + 1):
                h, m = divmod(mod, 60)
                if (cd, h) not in outage_set:
                    c_unm += min_lookup.get((cd, h, m), (0, 0))[0]
            ctrl_city_unmasked_list.append(c_unm)
            for h, m in valid_minutes:
                if (cd, h) not in outage_set:
                    cp, pp = min_lookup.get((cd, h, m), (0, 0))
                    ctrl_city_masked_sum += cp
                    ctrl_poly_masked_sum += pp

        ctrl_avg_city_unmasked = sum(ctrl_city_unmasked_list) / len(ctrl_city_unmasked_list) if ctrl_city_unmasked_list else 0.0
        city_completeness_ratio = (ev_city_unmasked / ctrl_avg_city_unmasked) if ctrl_avg_city_unmasked > 0 else 0.0

        share_ev = (ev_poly_masked / ev_city_masked) if ev_city_masked > 0 else None
        share_ctrl = (ctrl_poly_masked_sum / ctrl_city_masked_sum) if ctrl_city_masked_sum > 0 else None

        if city_completeness_ratio < parade_outage_city_min or share_ev is None or share_ctrl is None or share_ctrl == 0:
            share_drop_pct = None
            status = "unverifiable_data_outage"
        else:
            share_drop_pct = round(100.0 * (1.0 - (share_ev / share_ctrl)), 2)
            status = "verified_by_data" if share_drop_pct >= parade_verify_drop else "unverified_by_data"

        return {
            "date": ev_date,
            "stage": stage,
            "window_ict": win_ict,
            "control_same_dow_dates": ctrl_dates,
            "outage_hours_excluded": sorted(outage_hours_in_window),
            "event_citywide_pings_unmasked": ev_city_unmasked,
            "control_avg_citywide_pings": round(ctrl_avg_city_unmasked, 1),
            "citywide_completeness_ratio": round(city_completeness_ratio, 4),
            "event_polygon_pings_non_outage": ev_poly_masked,
            "event_citywide_pings_non_outage": ev_city_masked,
            "event_polygon_share_pct": round(100.0 * share_ev, 4) if share_ev is not None else None,
            "control_polygon_share_pct": round(100.0 * share_ctrl, 4) if share_ctrl is not None else None,
            "share_ratio_drop_pct": share_drop_pct,
            "status": status,
        }

    parade_verification = []
    for ev in cal["parade_closure_events"]:
        parade_verification.append(_eval_parade_window(ev["date"], ev["stage"], ev["window_ict"]))
        if ev["date"] == "2025-04-30":
            parade_verification.append(
                _eval_parade_window(
                    ev["date"],
                    f"{ev['stage']} (khung sạch trước outage)",
                    apr30_clean_window,
                )
            )

    spark.stop()
    shutil.rmtree(tmp_dedup_dir, ignore_errors=True)
    runtime_s = round(time.time() - t0, 2)

    result_data = {
        "overview": {
            "total_rows_raw": total_rows,
            "total_rows_dedup": global_unique,
            "distinct_vehicles": int(ov["distinct_vehicles"]),
            "distinct_dates_vn": int(ov["distinct_dates_vn"]),
            "full_days_vn_count": len(full_days),
            "boundary_partial_dates_vn": sorted(boundary_dates),
            "avg_rows_per_day_dedup_full_days": avg_rows_per_day_dedup,
            "avg_active_vehicles_per_day_full_days": avg_active_veh_full,
            "min_ts_utc": min_ts_utc_str,
            "max_ts_utc": max_ts_utc_str,
            "min_ts_vn": min_ts_vn_str,
            "max_ts_vn": max_ts_vn_str,
            "staging_size_gb": round(staging_bytes / (1024 ** 3), 3),
            "runtime_s": runtime_s,
        },
        "duplicates": {
            "total_rows_raw": total_rows,
            "within_shard_unique": within_shard_unique,
            "within_shard_duplicates": within_shard_dups,
            "within_shard_dup_pct": round(100.0 * within_shard_dups / total_rows, 4),
            "cross_shard_duplicates": cross_shard_dups,
            "cross_shard_dup_pct": round(100.0 * cross_shard_dups / total_rows, 4),
            "global_unique_rows": global_unique,
            "global_duplicates": global_dups,
            "global_dup_pct": round(100.0 * global_dups / total_rows, 4),
            "duplicate_key_groups": dup_groups,
            "payload_conflicts_after_round6": {
                "coord_round_decimals": round_dec,
                "any_field_conflict_groups": conflict_any,
                "any_field_conflict_pct_of_dup_groups": round(100.0 * conflict_any / max(dup_groups, 1), 4),
                "by_field": {
                    "x_y_rounded": {"groups": conflict_xy, "pct_of_dup_groups": round(100.0 * conflict_xy / max(dup_groups, 1), 4)},
                    "speed": {"groups": conflict_speed, "pct_of_dup_groups": round(100.0 * conflict_speed / max(dup_groups, 1), 4)},
                    "ignition": {"groups": conflict_ign, "pct_of_dup_groups": round(100.0 * conflict_ign / max(dup_groups, 1), 4)},
                    "door_up": {"groups": conflict_du, "pct_of_dup_groups": round(100.0 * conflict_du / max(dup_groups, 1), 4)},
                    "door_down": {"groups": conflict_dd, "pct_of_dup_groups": round(100.0 * conflict_dd / max(dup_groups, 1), 4)},
                },
                "xy_conflict_distance_m": {
                    "count_groups": conflict_xy,
                    "p50_m": round(float(xy_pcts[0]), 2) if len(xy_pcts) > 0 else None,
                    "p95_m": round(float(xy_pcts[1]), 2) if len(xy_pcts) > 1 else None,
                    "p99_m": round(float(xy_pcts[2]), 2) if len(xy_pcts) > 2 else None,
                    "max_m": round(float(dup_stats_row["xy_spread_max"]), 2) if dup_stats_row["xy_spread_max"] is not None else None,
                },
            },
        },
        "near_duplicates_measurement_only": {
            "definition": f"After global exact dedup: same vehicle, 0 < dt <= {nd_max_dt}s, and (round(x,y,{nd_round_dec}) equal OR dist < {nd_max_dist_m}m)",
            "total_near_dup_pings": nd_total,
            "near_dup_pct_of_dedup": round(100.0 * nd_total / max(global_unique, 1), 4),
            "same_shard_count": nd_same_shard,
            "cross_shard_count": nd_cross_shard,
            "by_date_vn": nd_by_date,
            "top_20_cross_shard_pairs": nd_shard_pairs,
        },
        "field_semantics": field_semantics,
        "missing_speed_movement_check": {
            "valid_segments_with_missing_speed_dt_le_60s": ms_valid,
            "moving_gt_5kmh_count": ms_gt_5,
            "moving_gt_5kmh_pct": round(100.0 * ms_gt_5 / max(ms_valid, 1), 4),
            "moving_ge_10kmh_count": ms_ge_10,
            "moving_ge_10kmh_pct": round(100.0 * ms_ge_10 / max(ms_valid, 1), 4),
            "dist_ge_30m_count": ms_dist_ge_30,
            "dist_ge_30m_pct": round(100.0 * ms_dist_ge_30 / max(ms_valid, 1), 4),
            "moving_ge_10kmh_or_dist_ge_30m_count": ms_ge_10_or_30m,
            "moving_ge_10kmh_or_dist_ge_30m_pct": round(100.0 * ms_ge_10_or_30m / max(ms_valid, 1), 4),
        },
        "coordinates": {
            "x_lng_y_lat_standard_count": int(ov["coord_x_lng_std"]),
            "x_lng_y_lat_standard_pct": round(100.0 * int(ov["coord_x_lng_std"]) / total_rows, 4),
            "x_lat_y_lng_swapped_count": int(ov["coord_x_lat_swapped"]),
            "x_lat_y_lng_swapped_pct": round(100.0 * int(ov["coord_x_lat_swapped"]) / total_rows, 4),
            "neither_or_outside_bbox_count": int(ov["coord_neither"]),
            "neither_or_outside_bbox_pct": round(100.0 * int(ov["coord_neither"]) / total_rows, 4),
            "absurd_coord_count_gt180_or_gt90": int(ov["coord_absurd"]),
            "zero_zero_count": int(ov["coord_zero_zero"]),
            "null_coord_count": int(ov["coord_null"]),
            "outside_bbox_by_vehicle": oob_by_vehicle,
            "outside_bbox_stratified_samples": oob_stratified_samples,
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
            "speed_gt_85_pct": round(100.0 * int(ov["speed_gt_max"]) / total_rows, 4),
            "speed_lt_0_pct": round(100.0 * int(ov["speed_lt_0"]) / total_rows, 4),
            "positive_speed_p5_p50_p95": [round(float(v), 2) for v in (ov["pos_speed_pcts"] or [])],
            "door_up_or_down_true_pct": round(100.0 * int(ov["door_open_cnt"]) / total_rows, 4),
            "ignition_false_or_missing_pct": round(100.0 * int(ov["ignition_false_or_null"]) / total_rows, 4),
        },
        "vehicle_route_mapping_audit": mapping_summary,
        "hour_histogram_utc": {str(h): hist_utc.get(h, 0) for h in range(24)},
        "hour_histogram_vn": {str(h): hist_vn.get(h, 0) for h in range(24)},
        "daily_coverage_vn": daily_coverage,
        "outage_detection_relative": {
            "rule": f"deduped pings(date_vn, hour_vn) < {outage_ratio} * median(same hour_vn & day_type on clean train/val)",
            "baseline_dates_by_day_type": dict(baseline_dates_by_dt),
            "outage_hours_count": len(outage_rows),
            "outage_hours_csv": "results/01_outage_hours.csv",
            "outage_hours": outage_rows,
        },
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
        date_range=[min_ts_vn_str[:10], max_ts_vn_str[:10]],
        filters="lossless staging; dt/movement/near-dup/outage/parade computed on deterministic global exact-deduped (vehicle, datetime)",
        rows_in=total_rows,
        runtime_s=runtime_s,
    )

    # Write auxiliary CSVs AFTER write_result so git_sha in 01_data_profile.json is clean
    with outage_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=["date_vn", "hour_vn", "day_type", "pings_dedup", "baseline_median", "ratio_to_median"],
        )
        writer.writeheader()
        writer.writerows(outage_rows)

    shard_csv = REPO_ROOT / "results" / "01_shard_time_ranges.csv"
    with shard_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=["shard_id", "rows", "min_ts_vn", "max_ts_vn", "span_hours"])
        writer.writeheader()
        writer.writerows(shard_ranges)

    print(f"[S1.1] Done in {runtime_s}s -> {out}, {outage_csv}, {shard_csv}")


if __name__ == "__main__":
    main()
