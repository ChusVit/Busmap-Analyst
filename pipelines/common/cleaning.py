"""
Data cleaning & dwell-time isolation utilities (`PLAN.md` S2.1).

Verified Phase 1 rules:
  1. Coordinates: standard orientation is `x = lng (~106.7), y = lat (~10.7)`.
     Only swap when `(x, y)` is truly reversed (`x` in lat range and `y` in lng range).
  2. Protobuf3 omitted-default semantics:
     missing `ignition` -> False, missing `speed` -> 0.0, missing `door_*` -> False.
  3. Timezone: UTC Unix epoch -> `Asia/Ho_Chi_Minh` (UTC+7).
  4. Global exact dedup on `(vehicle, datetime)` with deterministic tie-break:
     round x/y to `coord_round_decimals` -> most non-null fields -> smallest `shard_id`.
  5. Near-duplicate merging: after exact dedup, drop ping i if `0 < dt <= near_dup_max_dt_sec`
     AND (`round(lat, lng, near_dup_round_decimals)` equal OR `haversine < near_dup_max_dist_m`).
"""
from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple

from .config import load_config
from .schema import (
    GRID_DEG_STEP,
    HCMC_LAT_MAX,
    HCMC_LAT_MIN,
    HCMC_LNG_MAX,
    HCMC_LNG_MIN,
    MAX_VALID_SPEED_KMH,
    MIN_VALID_SPEED_KMH,
)

VN_TZ = timezone(timedelta(hours=7))


def normalize_coordinates(
    x: Optional[float],
    y: Optional[float],
    *,
    lat_min: float = HCMC_LAT_MIN,
    lat_max: float = HCMC_LAT_MAX,
    lng_min: float = HCMC_LNG_MIN,
    lng_max: float = HCMC_LNG_MAX,
) -> Optional[Tuple[float, float]]:
    """
    Returns normalized `(lat, lng)` within HCMC bounding box, or `None` if invalid.
    Standard raw orientation is `x = lng, y = lat`. Only swaps if `(x, y)` is truly reversed.
    """
    if x is None or y is None:
        return None
    try:
        fx, fy = float(x), float(y)
    except (TypeError, ValueError):
        return None

    # Standard orientation in real data: x = lng (~106.7), y = lat (~10.7)
    if lng_min <= fx <= lng_max and lat_min <= fy <= lat_max:
        return (fy, fx)

    # Truly swapped orientation: x = lat (~10.7), y = lng (~106.7)
    if lat_min <= fx <= lat_max and lng_min <= fy <= lng_max:
        return (fx, fy)

    return None


def is_dwell_event(
    speed: float,
    door_up: bool,
    door_down: bool,
    ignition: bool,
    near_bus_stop: bool = False,
) -> bool:
    """
    Determines whether a GPS ping reflects bus stop dwell or depot idling
    rather than moving traffic.
    """
    if not ignition:
        return True
    if door_up or door_down:
        return True
    if near_bus_stop and speed < 3.0:
        return True
    return False


def compute_grid_cell_id(
    lat: float,
    lng: float,
    step: float = GRID_DEG_STEP,
    *,
    lat_min: float = HCMC_LAT_MIN,
    lng_min: float = HCMC_LNG_MIN,
) -> str:
    """Maps `(lat, lng)` to a ~275m grid cell identifier."""
    row = int((lat - lat_min) // step)
    col = int((lng - lng_min) // step)
    return f"hcmc_{row}_{col}"


def clean_gps_record(raw: Dict[str, Any], near_bus_stop: bool = False) -> Optional[Dict[str, Any]]:
    """
    Pure-Python cleaning function used by unit tests and lightweight streaming/replay.
    Uses verified Phase 1 rules:
      - Standard orientation `x = lng, y = lat` (swap only if truly reversed)
      - Protobuf3 omitted defaults (`ignition -> False`, `speed -> 0.0`, `door_* -> False`)
      - UTC Unix epoch -> `Asia/Ho_Chi_Minh` (UTC+7)
    """
    vehicle = raw.get("vehicle")
    ts = raw.get("datetime")
    if not vehicle or ts is None:
        return None

    coords = normalize_coordinates(raw.get("x"), raw.get("y"))
    if coords is None:
        return None
    lat, lng = coords

    # Protobuf3 omitted-default semantics: missing numeric -> 0.0, missing bool -> False
    speed = float(raw.get("speed") if raw.get("speed") is not None else 0.0)
    if speed < MIN_VALID_SPEED_KMH or speed > MAX_VALID_SPEED_KMH:
        return None

    ignition = bool(raw.get("ignition")) if raw.get("ignition") is not None else False
    door_up = bool(raw.get("door_up")) if raw.get("door_up") is not None else False
    door_down = bool(raw.get("door_down")) if raw.get("door_down") is not None else False

    dt_vn = datetime.fromtimestamp(int(ts), tz=timezone.utc).astimezone(VN_TZ)
    slot_15m = dt_vn.hour * 4 + (dt_vn.minute // 15)
    slot_start = f"{dt_vn.hour:02d}:{(dt_vn.minute // 15) * 15:02d}"
    dwell = is_dwell_event(speed, door_up, door_down, ignition, near_bus_stop=near_bus_stop)

    return {
        "vehicle": str(vehicle),
        "timestamp_utc": int(ts),
        "timestamp_vn": dt_vn.isoformat(),
        "date_vn": dt_vn.strftime("%Y-%m-%d"),
        "hour_vn": dt_vn.hour,
        "minute_vn": dt_vn.minute,
        "day_of_week": dt_vn.weekday(),
        "time_slot_15m": slot_15m,
        "slot_start": slot_start,
        "lat": round(lat, 6),
        "lng": round(lng, 6),
        "cell_id": compute_grid_cell_id(lat, lng),
        "speed_kmh": round(speed, 2),
        "ignition": ignition,
        "door_up": door_up,
        "door_down": door_down,
        "is_dwell": dwell,
    }


def haversine_m(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Pure-Python Haversine distance in meters (Earth radius = 6,371,000 m)."""
    r_lat1 = math.radians(lat1)
    r_lat2 = math.radians(lat2)
    dlat = r_lat2 - r_lat1
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat / 2.0) ** 2 + math.cos(r_lat1) * math.cos(r_lat2) * (math.sin(dlng / 2.0) ** 2)
    return 6371000.0 * 2.0 * math.asin(math.sqrt(min(1.0, max(0.0, a))))


def haversine_m_expr(lat1_col, lng1_col, lat2_col, lng2_col):
    """Haversine distance in meters as a pure Spark SQL Column expression (no Python UDF)."""
    from pyspark.sql import functions as F

    lat1 = F.radians(lat1_col)
    lat2 = F.radians(lat2_col)
    dlat = lat2 - lat1
    dlng = F.radians(lng2_col - lng1_col)
    a = F.pow(F.sin(dlat / 2.0), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlng / 2.0), 2)
    return F.lit(6371000.0) * F.lit(2.0) * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))))


def flag_r1_moving_dup_fix(df, dup_fix_window_sec: int = 30, round_decimals: int = 5):
    """
    R1 (`PLAN.md` S2.1b): flag ALL copies of moving duplicate fixes (`speed_kmh > 0`)
    grouped by `(vehicle, round(lat, 5), round(lng, 5), speed_kmh)` within `<= dup_fix_window_sec`.
    Does not touch stationary pings (`speed_kmh == 0`).
    """
    from pyspark.sql import Window, functions as F

    r1_lat = F.round(F.col("lat"), round_decimals)
    r1_lng = F.round(F.col("lng"), round_decimals)
    r1_zero_guard = F.when(F.col("speed_kmh") > F.lit(0.0), F.lit(0)).otherwise(F.col("datetime"))
    w_r1 = Window.partitionBy("vehicle", r1_lat, r1_lng, "speed_kmh", r1_zero_guard).orderBy("datetime")
    r1_prev_dt = F.lag("datetime").over(w_r1)
    r1_next_dt = F.lead("datetime").over(w_r1)
    is_r1 = (F.col("speed_kmh") > F.lit(0.0)) & (
        (r1_prev_dt.isNotNull() & ((F.col("datetime") - r1_prev_dt) <= F.lit(dup_fix_window_sec)))
        | (r1_next_dt.isNotNull() & ((r1_next_dt - F.col("datetime")) <= F.lit(dup_fix_window_sec)))
    )
    return df.withColumn("is_r1_dup_fix", is_r1)


def flag_r2_near_dup(df, max_dt_sec: int = 9, round_decimals: int = 5, max_dist_m: float = 5.0):
    """
    R2 (`PLAN.md` S2.1b): on pings ordered by `(vehicle, datetime)`, flag ping i if
    `0 < dt <= max_dt_sec` AND (`round(lat, lng, round_decimals)` equal OR `haversine < max_dist_m`).
    """
    from pyspark.sql import Window, functions as F

    w_veh = Window.partitionBy("vehicle").orderBy("datetime")
    prev_dt = F.lag("datetime").over(w_veh)
    prev_lat = F.lag("lat").over(w_veh)
    prev_lng = F.lag("lng").over(w_veh)
    dt_prev = F.col("datetime") - prev_dt
    dist_prev_m = haversine_m_expr(F.col("lat"), F.col("lng"), prev_lat, prev_lng)
    same_pos = (
        (F.round(F.col("lat"), round_decimals) == F.round(prev_lat, round_decimals))
        & (F.round(F.col("lng"), round_decimals) == F.round(prev_lng, round_decimals))
    )
    is_r2 = (
        prev_dt.isNotNull()
        & (dt_prev > F.lit(0))
        & (dt_prev <= F.lit(max_dt_sec))
        & (same_pos | (dist_prev_m < F.lit(max_dist_m)))
    )
    return df.withColumn("is_r2_near_dup", is_r2)


def dedup_exact_global(df, coord_round_decimals: int = 6):
    """
    Deterministic global exact deduplication on `(vehicle, datetime)` per `PLAN.md` S2.1:
      1. Round `x`, `y` to `coord_round_decimals` (6)
      2. Prefer record with the most non-null payload fields
      3. Tie-break by smallest `shard_id` (then rounded x, y for complete determinism)
    """
    from pyspark.sql import Window, functions as F

    payload_cols = [
        c for c in ["driver", "speed", "heading", "ignition", "aircon", "door_up", "door_down", "sos", "working", "x", "y"]
        if c in df.columns
    ]
    non_null_score = sum(F.when(F.col(c).isNotNull(), 1).otherwise(0) for c in payload_cols)

    x_r = F.round(F.col("x"), coord_round_decimals)
    y_r = F.round(F.col("y"), coord_round_decimals)

    order_cols = [non_null_score.desc()]
    if "shard_id" in df.columns:
        order_cols.append(F.col("shard_id").asc_nulls_last())
    order_cols.extend([x_r.asc_nulls_last(), y_r.asc_nulls_last()])

    w = Window.partitionBy("vehicle", "datetime").orderBy(*order_cols)
    return (
        df.withColumn("x", x_r)
        .withColumn("y", y_r)
        .withColumn("_rn_dedup", F.row_number().over(w))
        .filter(F.col("_rn_dedup") == 1)
        .drop("_rn_dedup")
    )


def apply_pyspark_cleaning(df, cfg: Optional[Dict[str, Any]] = None):
    """
    Vectorized PySpark cleaning transformation for Streaming and lightweight Batch reuse.
    Matches verified Phase 1 rules (standard `x=lng, y=lat`; protobuf3 `ignition -> False`).
    """
    from pyspark.sql import functions as F

    cfg = cfg or load_config()
    sp = cfg["spatial"]
    cl = cfg["cleaning"]
    tz_name = cfg["project"]["timezone"]
    slot_min = int(cfg["temporal"]["window_minutes"])
    slots_per_hour = 60 // slot_min
    round_dec = int(cfg["profiling"]["coord_round_decimals"])

    lat_min, lat_max = float(sp["lat_min"]), float(sp["lat_max"])
    lng_min, lng_max = float(sp["lng_min"]), float(sp["lng_max"])
    step = float(sp["grid_deg_step"])
    min_spd = float(cl["min_valid_speed_kmh"])
    max_spd = float(cl["max_valid_speed_kmh"])

    is_std = F.col("x").between(lng_min, lng_max) & F.col("y").between(lat_min, lat_max)
    is_swp = (~is_std) & F.col("x").between(lat_min, lat_max) & F.col("y").between(lng_min, lng_max)

    cleaned = (
        df.filter(F.col("vehicle").isNotNull() & F.col("datetime").isNotNull())
        .filter(is_std | is_swp)
        .withColumn("lat", F.round(F.when(is_swp, F.col("x")).otherwise(F.col("y")), round_dec))
        .withColumn("lng", F.round(F.when(is_swp, F.col("y")).otherwise(F.col("x")), round_dec))
        # Protobuf3 omitted-default coalesce
        .withColumn("speed_kmh", F.coalesce(F.col("speed").cast("double"), F.lit(0.0)))
        .withColumn("ignition_clean", F.coalesce(F.col("ignition"), F.lit(False)))
        .withColumn("door_up_clean", F.coalesce(F.col("door_up"), F.lit(False)))
        .withColumn("door_down_clean", F.coalesce(F.col("door_down"), F.lit(False)))
        .filter(F.col("speed_kmh").between(min_spd, max_spd))
        # Convert UTC Unix timestamp -> Vietnam time (UTC+7)
        .withColumn("event_time_utc", F.to_timestamp(F.from_unixtime(F.col("datetime"))))
        .withColumn("event_time_vn", F.from_utc_timestamp(F.col("event_time_utc"), tz_name))
        .withColumn("date_vn", F.date_format(F.col("event_time_vn"), "yyyy-MM-dd"))
        .withColumn("hour_vn", F.hour(F.col("event_time_vn")))
        .withColumn("minute_vn", F.minute(F.col("event_time_vn")))
        .withColumn("day_of_week", F.dayofweek(F.col("event_time_vn")))
        .withColumn("time_slot_15m", F.col("hour_vn") * F.lit(slots_per_hour) + F.floor(F.col("minute_vn") / F.lit(slot_min)))
        .withColumn("slot_start", F.format_string("%02d:%02d", F.col("hour_vn"), (F.floor(F.col("minute_vn") / F.lit(slot_min)) * F.lit(slot_min)).cast("int")))
        .withColumn(
            "is_dwell",
            (~F.col("ignition_clean")) | F.col("door_up_clean") | F.col("door_down_clean"),
        )
        .withColumn(
            "cell_id",
            F.concat(
                F.lit("hcmc_"),
                F.floor((F.col("lat") - F.lit(lat_min)) / F.lit(step)).cast("string"),
                F.lit("_"),
                F.floor((F.col("lng") - F.lit(lng_min)) / F.lit(step)).cast("string"),
            ),
        )
    )
    return cleaned
