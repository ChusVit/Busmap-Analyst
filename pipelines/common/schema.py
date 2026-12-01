"""
Exact schema definitions for the HCMC Bus GPS Dataset (ver. 1, HPC Lab, HCMUT).
Shared across Batch ETL, Streaming Consumer, and Unit Tests.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

# HCMC Geographic Bounding Box (covers inner city to Can Gio / Cu Chi / Thu Duc)
HCMC_LAT_MIN = 10.35
HCMC_LAT_MAX = 11.16
HCMC_LNG_MIN = 106.35
HCMC_LNG_MAX = 107.02

# Grid resolution (~275m x 275m matching Milestone 1's 1,894 cells over ~144 km^2)
GRID_DEG_STEP = 0.0025

# Speed validity bounds for urban buses (km/h)
MIN_VALID_SPEED_KMH = 0.0
MAX_VALID_SPEED_KMH = 85.0


@dataclass(frozen=True)
class RawBusGPSRecord:
    """Mirrors Table 3 of HCMC_BUS_GPS_DATASET_ver_1.pdf."""
    vehicle: str
    driver: Optional[str]
    speed: Optional[float]
    datetime: int                 # Unix timestamp (UTC int32)
    x: Optional[float]            # Intended latitude (may be swapped with y!)
    y: Optional[float]            # Intended longitude (may be swapped with x!)
    heading: Optional[float] = 0.0
    ignition: Optional[bool] = True
    aircon: Optional[bool] = False
    door_up: Optional[bool] = False
    door_down: Optional[bool] = False
    sos: Optional[bool] = False
    working: Optional[bool] = False


def get_pyspark_raw_schema():
    """Lazy-import PySpark StructType so non-Spark services can still import constants."""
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
