"""
Data cleaning & dwell-time isolation utilities.
Addresses all 3 Milestone 1 data challenges:
  1. Noise: swapped (x, y) coordinates, UTC->UTC+7 conversion, omitted zero-valued fields,
            out-of-bounds GPS jumps, duplicate (vehicle, datetime) records.
  2. Confounding: isolates bus dwell time at stops using door_up/door_down/ignition flags
                  and low-speed stop proximity so passenger boarding isn't mislabeled as congestion.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple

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


def normalize_coordinates(x: Optional[float], y: Optional[float]) -> Optional[Tuple[float, float]]:
    """
    Returns normalized (lat, lng) within HCMC bounding box, or None if invalid.
    Automatically detects and fixes swapped (lng, lat) coordinates common in raw telemetry.
    """
    if x is None or y is None:
        return None
    try:
        fx, fy = float(x), float(y)
    except (TypeError, ValueError):
        return None

    # Normal orientation: x = lat (~10.7), y = lng (~106.7)
    if HCMC_LAT_MIN <= fx <= HCMC_LAT_MAX and HCMC_LNG_MIN <= fy <= HCMC_LNG_MAX:
        return (fx, fy)

    # Swapped orientation: x = lng (~106.7), y = lat (~10.7)
    if HCMC_LNG_MIN <= fx <= HCMC_LNG_MAX and HCMC_LAT_MIN <= fy <= HCMC_LAT_MAX:
        return (fy, fx)

    return None


def is_dwell_event(
    speed: float,
    door_up: bool,
    door_down: bool,
    ignition: bool,
    near_bus_stop: bool = False,
) -> bool:
    """
    Determines whether a low-speed GPS ping is caused by bus stop dwell time
    or depot idling rather than traffic congestion.
    """
    if not ignition:
        return True
    if door_up or door_down:
        return True
    if near_bus_stop and speed < 3.0:
        return True
    return False


def compute_grid_cell_id(lat: float, lng: float, step: float = GRID_DEG_STEP) -> str:
    """Maps (lat, lng) to a ~275m grid cell identifier."""
    row = int((lat - HCMC_LAT_MIN) / step)
    col = int((lng - HCMC_LNG_MIN) / step)
    return f"hcmc_{row}_{col}"


def clean_gps_record(raw: Dict[str, Any], near_bus_stop: bool = False) -> Optional[Dict[str, Any]]:
    """
    Pure-Python cleaning function used by both unit tests and lightweight streaming/replay.
    Handles omitted zero-valued fields (defaults speed/bools safely), fixes swapped coords,
    converts UTC Unix epoch -> Asia/Ho_Chi_Minh (UTC+7), and flags dwell events.
    """
    vehicle = raw.get("vehicle")
    ts = raw.get("datetime")
    if not vehicle or ts is None:
        return None

    coords = normalize_coordinates(raw.get("x"), raw.get("y"))
    if coords is None:
        return None
    lat, lng = coords

    # Omitted zero-valued fields in raw JSON are treated as 0.0 / False
    speed = float(raw.get("speed") or 0.0)
    if speed < MIN_VALID_SPEED_KMH or speed > MAX_VALID_SPEED_KMH:
        return None

    ignition = True if raw.get("ignition") is None else bool(raw.get("ignition"))
    door_up = bool(raw.get("door_up") or False)
    door_down = bool(raw.get("door_down") or False)

    dt_vn = datetime.fromtimestamp(int(ts), tz=timezone.utc).astimezone(VN_TZ)
    dwell = is_dwell_event(speed, door_up, door_down, ignition, near_bus_stop=near_bus_stop)

    return {
        "vehicle": str(vehicle),
        "timestamp_utc": int(ts),
        "timestamp_vn": dt_vn.isoformat(),
        "date_vn": dt_vn.strftime("%Y-%m-%d"),
        "hour_vn": dt_vn.hour,
        "day_of_week": dt_vn.weekday(),
        "time_slot_15m": dt_vn.hour * 4 + (dt_vn.minute // 15),
        "lat": round(lat, 6),
        "lng": round(lng, 6),
        "cell_id": compute_grid_cell_id(lat, lng),
        "speed_kmh": round(speed, 2),
        "heading": float(raw.get("heading") or 0.0),
        "ignition": ignition,
        "door_up": door_up,
        "door_down": door_down,
        "is_dwell": dwell,
    }


def apply_pyspark_cleaning(df):
    """
    Vectorized PySpark transformation mirroring `clean_gps_record` for 34GB Batch & Structured Streaming.
    """
    from pyspark.sql import functions as F

    # 1. Detect & fix swapped (x, y)
    is_normal = (
        F.col("x").between(HCMC_LAT_MIN, HCMC_LAT_MAX)
        & F.col("y").between(HCMC_LNG_MIN, HCMC_LNG_MAX)
    )
    is_swapped = (
        F.col("x").between(HCMC_LNG_MIN, HCMC_LNG_MAX)
        & F.col("y").between(HCMC_LAT_MIN, HCMC_LAT_MAX)
    )

    cleaned = (
        df.filter(F.col("vehicle").isNotNull() & F.col("datetime").isNotNull())
        .filter(is_normal | is_swapped)
        .withColumn("lat", F.when(is_normal, F.col("x")).otherwise(F.col("y")))
        .withColumn("lng", F.when(is_normal, F.col("y")).otherwise(F.col("x")))
        # Fill omitted zero-valued fields
        .withColumn("speed_kmh", F.coalesce(F.col("speed").cast("double"), F.lit(0.0)))
        .withColumn("ignition_clean", F.coalesce(F.col("ignition"), F.lit(True)))
        .withColumn("door_up_clean", F.coalesce(F.col("door_up"), F.lit(False)))
        .withColumn("door_down_clean", F.coalesce(F.col("door_down"), F.lit(False)))
        .filter(F.col("speed_kmh").between(MIN_VALID_SPEED_KMH, MAX_VALID_SPEED_KMH))
        # Convert UTC Unix timestamp -> Vietnam time (UTC+7)
        .withColumn("event_time_utc", F.to_timestamp(F.from_unixtime(F.col("datetime"))))
        .withColumn("event_time_vn", F.from_utc_timestamp(F.col("event_time_utc"), "Asia/Ho_Chi_Minh"))
        .withColumn("date_vn", F.to_date(F.col("event_time_vn")))
        .withColumn("hour_vn", F.hour(F.col("event_time_vn")))
        .withColumn("day_of_week", F.dayofweek(F.col("event_time_vn")))
        .withColumn("time_slot_15m", F.hour(F.col("event_time_vn")) * 4 + F.floor(F.minute(F.col("event_time_vn")) / 15))
        # Dwell-time confounding isolation
        .withColumn(
            "is_dwell",
            (~F.col("ignition_clean")) | F.col("door_up_clean") | F.col("door_down_clean"),
        )
        # Spatial grid cell (~275m)
        .withColumn(
            "cell_id",
            F.concat(
                F.lit("hcmc_"),
                F.floor((F.col("lat") - F.lit(HCMC_LAT_MIN)) / F.lit(GRID_DEG_STEP)).cast("string"),
                F.lit("_"),
                F.floor((F.col("lng") - F.lit(HCMC_LNG_MIN)) / F.lit(GRID_DEG_STEP)).cast("string"),
            ),
        )
        .dropDuplicates(["vehicle", "datetime"])
    )
    return cleaned
