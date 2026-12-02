"""
Exact schema definitions for the HCMC Bus GPS Dataset (ver. 1, HPC Lab, HCMUT).
Shared across Batch ETL, Streaming Consumer, and Unit Tests.

Verified Phase 1 facts (`PLAN.md` §2):
  - Standard coordinate orientation in real data is `x = lng (~106.7), y = lat (~10.7)`.
    (Dataset PDF Table 3 reversed x/y labels; 0 swapped pings exist in the 103M dataset.)
  - Missing fields follow protobuf3 omitted-default semantics:
    missing `speed` -> 0.0, missing `ignition` -> False, missing `door_*` -> False.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from .config import load_config

_CFG = load_config()
_SPATIAL = _CFG["spatial"]
_CLEANING = _CFG["cleaning"]

# HCMC Geographic Bounding Box (WGS84, loaded from config/project.yaml)
HCMC_LAT_MIN: float = float(_SPATIAL["lat_min"])
HCMC_LAT_MAX: float = float(_SPATIAL["lat_max"])
HCMC_LNG_MIN: float = float(_SPATIAL["lng_min"])
HCMC_LNG_MAX: float = float(_SPATIAL["lng_max"])

# Grid resolution (~275m x 275m)
GRID_DEG_STEP: float = float(_SPATIAL["grid_deg_step"])

# Speed validity bounds for urban buses (km/h)
MIN_VALID_SPEED_KMH: float = float(_CLEANING["min_valid_speed_kmh"])
MAX_VALID_SPEED_KMH: float = float(_CLEANING["max_valid_speed_kmh"])


@dataclass(frozen=True)
class RawBusGPSRecord:
    """
    Mirrors the actual raw telemetry payload inside `msgBusWayPoint`
    of HCMC_BUS_GPS_DATASET_ver_1 (protobuf3 omitted-default semantics).
    """
    vehicle: str
    driver: Optional[str]
    speed: Optional[float]
    datetime: int                   # Unix timestamp (UTC seconds)
    x: Optional[float]              # Longitude (lng, ~106.7 in HCMC)
    y: Optional[float]              # Latitude  (lat, ~10.7 in HCMC)
    heading: Optional[float] = None
    ignition: Optional[bool] = False
    aircon: Optional[bool] = False
    door_up: Optional[bool] = False
    door_down: Optional[bool] = False
    sos: Optional[bool] = False
    working: Optional[bool] = False


def get_pyspark_raw_schema():
    """Lazy-import PySpark StructType for raw `msgBusWayPoint` records."""
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        FloatType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType([
        StructField("vehicle", StringType(), True),
        StructField("driver", StringType(), True),
        StructField("speed", FloatType(), True),
        StructField("datetime", LongType(), True),
        StructField("x", DoubleType(), True),
        StructField("y", DoubleType(), True),
        StructField("heading", FloatType(), True),
        StructField("ignition", BooleanType(), True),
        StructField("aircon", BooleanType(), True),
        StructField("door_up", BooleanType(), True),
        StructField("door_down", BooleanType(), True),
        StructField("sos", BooleanType(), True),
        StructField("working", BooleanType(), True),
    ])


def get_pyspark_staging_schema():
    """Lazy-import PySpark StructType for S1.0 lossless staging Parquet."""
    from pyspark.sql.types import StringType, StructField, StructType

    base = get_pyspark_raw_schema()
    return StructType([
        StructField("shard_id", StringType(), True),
        StructField("msgType", StringType(), True),
        *base.fields,
    ])
