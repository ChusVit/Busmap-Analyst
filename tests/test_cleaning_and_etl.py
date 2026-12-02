"""
S2.3 — Unit tests for Phase 2 ETL & Cleaning (`tests/test_cleaning_and_etl.py`).

Uses hand-calculated synthetic fixtures (per `PLAN.md` S2.3 & REVIEW #2-P2b):
  1. Coordinate normalization (standard x=lng/y=lat, swapped, outside bbox, absurd, null)
  2. Haversine distance (pure Python + PySpark SQL expression agreement)
  3. Grid cell assignment (~275m step from config/project.yaml)
  4. Midnight-crossing 15-min slot & VN date assignment (UTC -> Asia/Ho_Chi_Minh)
  5. Protobuf3 omitted defaults & dwell flag isolation
  6. Deterministic global exact deduplication (non-null count tie-break -> smallest shard_id)
  7. R1 moving duplicate fix (drops ALL copies within <= 30s; does NOT touch speed == 0)
  8. R2 near-duplicate stationary filter (dt <= 9s and same round5 or dist < 5m; keeps dt > 9s)
"""
from __future__ import annotations

import math
import os
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.cleaning import (  # noqa: E402
    clean_gps_record,
    compute_grid_cell_id,
    dedup_exact_global,
    flag_r1_moving_dup_fix,
    flag_r2_near_dup,
    haversine_m,
    haversine_m_expr,
    is_dwell_event,
    normalize_coordinates,
)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    session = (
        SparkSession.builder.appName("CO5135-S2.3-UnitTests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ------------------------------------------------------------------
# 1. Coordinate normalization
# ------------------------------------------------------------------
def test_normalize_coordinates_standard_swapped_and_invalid():
    # Standard real-data orientation: x = lng (~106.7), y = lat (~10.7) -> returns (lat, lng)
    assert normalize_coordinates(106.6952, 10.7830) == (10.7830, 106.6952)
    # Truly swapped orientation: x = lat, y = lng -> corrected to (lat, lng)
    assert normalize_coordinates(10.7830, 106.6952) == (10.7830, 106.6952)
    # Out of HCMC bbox / absurd / null -> None
    assert normalize_coordinates(0.0, 0.0) is None
    assert normalize_coordinates(105.8542, 21.0285) is None  # Hanoi
    assert normalize_coordinates(106.7, 1.09e14) is None      # Absurd coordinate
    assert normalize_coordinates(None, 10.78) is None
    assert normalize_coordinates("bad", 10.78) is None


# ------------------------------------------------------------------
# 2. Haversine distance (pure Python & PySpark SQL)
# ------------------------------------------------------------------
def test_haversine_hand_calculated_and_spark_parity(spark):
    from pyspark.sql import functions as F

    # Identical point -> 0 m
    assert haversine_m(10.77, 106.70, 10.77, 106.70) == pytest.approx(0.0, abs=1e-9)

    # 1 degree of latitude on sphere R = 6,371,000 m: 6371000 * pi / 180 = 111,194.92664455873 m
    expected_1deg = 6371000.0 * math.pi / 180.0
    assert haversine_m(0.0, 0.0, 1.0, 0.0) == pytest.approx(expected_1deg, abs=1e-3)

    # 0.001 degree of latitude in HCMC = 111.1949 m
    expected_001deg = expected_1deg / 1000.0
    d_py = haversine_m(10.7700, 106.7000, 10.7710, 106.7000)
    assert d_py == pytest.approx(expected_001deg, abs=1e-3)

    # Verify PySpark SQL expression matches Python exact formula
    df = spark.createDataFrame([(10.7700, 106.7000, 10.7710, 106.7000)], ["lat1", "lng1", "lat2", "lng2"])
    d_spark = df.select(haversine_m_expr(F.col("lat1"), F.col("lng1"), F.col("lat2"), F.col("lng2")).alias("d")).collect()[0]["d"]
    assert d_spark == pytest.approx(d_py, abs=1e-4)


# ------------------------------------------------------------------
# 3. Grid cell assignment (~275m, step=0.0025 from config)
# ------------------------------------------------------------------
def test_compute_grid_cell_id_hand_calculated():
    # Origin (lat_min=10.35, lng_min=106.35) -> hcmc_0_0
    assert compute_grid_cell_id(10.35, 106.35) == "hcmc_0_0"
    # lat = 10.775 -> (10.775 - 10.35) / 0.0025 = 170; lng = 106.700 -> (106.700 - 106.35) / 0.0025 = 140
    assert compute_grid_cell_id(10.7751, 106.7001) == "hcmc_170_140"


# ------------------------------------------------------------------
# 4. Midnight-crossing 15-min slot & VN date assignment
# ------------------------------------------------------------------
def test_midnight_crossing_slot_assignment_ict():
    # 2025-04-24 16:59:50 UTC = 2025-04-24 23:59:50 ICT -> date 2025-04-24, slot 95 (23:45)
    rec_before = clean_gps_record({
        "vehicle": "V1",
        "datetime": 1745513990,
        "x": 106.70,
        "y": 10.77,
        "speed": 20.0,
        "ignition": True,
    })
    assert rec_before is not None
    assert rec_before["date_vn"] == "2025-04-24"
    assert rec_before["hour_vn"] == 23
    assert rec_before["time_slot_15m"] == 95
    assert rec_before["slot_start"] == "23:45"

    # 2025-04-24 17:00:05 UTC = 2025-04-25 00:00:05 ICT -> date 2025-04-25, slot 0 (00:00)
    rec_after = clean_gps_record({
        "vehicle": "V1",
        "datetime": 1745514005,
        "x": 106.70,
        "y": 10.77,
        "speed": 20.0,
        "ignition": True,
    })
    assert rec_after is not None
    assert rec_after["date_vn"] == "2025-04-25"
    assert rec_after["hour_vn"] == 0
    assert rec_after["time_slot_15m"] == 0
    assert rec_after["slot_start"] == "00:00"

    # 2025-04-24 17:15:00 UTC = 2025-04-25 00:15:00 ICT -> slot 1 (00:15)
    rec_slot1 = clean_gps_record({
        "vehicle": "V1",
        "datetime": 1745514900,
        "x": 106.70,
        "y": 10.77,
        "speed": 20.0,
        "ignition": True,
    })
    assert rec_slot1 is not None
    assert rec_slot1["time_slot_15m"] == 1
    assert rec_slot1["slot_start"] == "00:15"


# ------------------------------------------------------------------
# 5. Protobuf3 omitted defaults & dwell flag
# ------------------------------------------------------------------
def test_protobuf3_defaults_and_dwell_flag():
    # Omitted ignition -> False -> is_dwell = True; omitted speed -> 0.0
    rec_omitted = clean_gps_record({
        "vehicle": "V2",
        "datetime": 1745575200,
        "x": 106.70,
        "y": 10.77,
    })
    assert rec_omitted is not None
    assert rec_omitted["ignition"] is False
    assert rec_omitted["speed_kmh"] == 0.0
    assert rec_omitted["door_up"] is False
    assert rec_omitted["door_down"] is False
    assert rec_omitted["is_dwell"] is True

    # Moving with ignition=True and doors closed -> is_dwell = False
    assert is_dwell_event(25.0, False, False, True) is False
    # Door open -> is_dwell = True
    assert is_dwell_event(5.0, True, False, True) is True
    assert is_dwell_event(5.0, False, True, True) is True
    # Engine off -> is_dwell = True
    assert is_dwell_event(0.0, False, False, False) is True


# ------------------------------------------------------------------
# 6. Global exact deduplication tie-break
# ------------------------------------------------------------------
def test_dedup_exact_global_tie_break(spark):
    from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType

    schema = StructType([
        StructField("shard_id", StringType(), True),
        StructField("vehicle", StringType(), True),
        StructField("datetime", LongType(), True),
        StructField("x", DoubleType(), True),
        StructField("y", DoubleType(), True),
        StructField("driver", StringType(), True),
        StructField("speed", DoubleType(), True),
        StructField("ignition", BooleanType(), True),
    ])
    rows = [
        # Group 1 (V1, 1000): shard_002 has MORE non-null fields -> must win over shard_001
        ("sub_raw_001", "V1", 1000, 106.7000001, 10.7700001, None, None, None),
        ("sub_raw_002", "V1", 1000, 106.7000004, 10.7700004, "D1", 25.0, True),
        # Group 2 (V1, 1020): tied non-null count -> smallest shard_id (sub_raw_010) must win
        ("sub_raw_050", "V1", 1020, 106.701, 10.771, "D1", 30.0, True),
        ("sub_raw_010", "V1", 1020, 106.701, 10.771, "D1", 30.0, True),
    ]
    df = spark.createDataFrame(rows, schema=schema)
    out = dedup_exact_global(df, coord_round_decimals=6).orderBy("datetime").collect()

    assert len(out) == 2
    assert out[0]["datetime"] == 1000
    assert out[0]["shard_id"] == "sub_raw_002"
    assert out[0]["driver"] == "D1"
    assert out[0]["x"] == 106.7
    assert out[1]["datetime"] == 1020
    assert out[1]["shard_id"] == "sub_raw_010"


# ------------------------------------------------------------------
# 7. R1 moving duplicate fix: drops ALL copies <= 30s; untouched if speed == 0
# ------------------------------------------------------------------
def test_r1_drops_both_moving_copies_and_ignores_speed_zero(spark):
    rows = [
        # Pair A: moving (speed=37.0), same round5 pos, dt=17s <= 30s -> BOTH dropped
        ("V1", 1000, 10.811733, 106.855630, 37.0),
        ("V1", 1017, 10.811733, 106.855630, 37.0),
        # Pair B: moving (speed=20.0), same pos, dt=31s > 30s -> NEITHER dropped
        ("V1", 2000, 10.820000, 106.860000, 20.0),
        ("V1", 2031, 10.820000, 106.860000, 20.0),
        # Pair C: moving, dt=10s <= 30s, same pos, DIFFERENT speed -> NEITHER dropped
        ("V1", 3000, 10.830000, 106.870000, 15.0),
        ("V1", 3010, 10.830000, 106.870000, 25.0),
        # Pair D: stationary (speed=0.0), same pos, dt=5s <= 30s -> NEITHER touched by R1!
        ("V1", 4000, 10.840000, 106.880000, 0.0),
        ("V1", 4005, 10.840000, 106.880000, 0.0),
    ]
    df = spark.createDataFrame(rows, ["vehicle", "datetime", "lat", "lng", "speed_kmh"])
    res = {
        r["datetime"]: r["is_r1_dup_fix"]
        for r in flag_r1_moving_dup_fix(df, dup_fix_window_sec=30, round_decimals=5).collect()
    }

    # Pair A: both copies dropped
    assert res[1000] is True
    assert res[1017] is True
    # Pair B: dt=31s > 30s -> kept
    assert res[2000] is False
    assert res[2031] is False
    # Pair C: different speed -> kept
    assert res[3000] is False
    assert res[3010] is False
    # Pair D: speed == 0 -> NOT touched by R1
    assert res[4000] is False
    assert res[4005] is False


# ------------------------------------------------------------------
# 8. R2 near-duplicate stationary filter (dt <= 9s, round5 or dist < 5m)
# ------------------------------------------------------------------
def test_r2_near_dup_stationary_rules(spark):
    rows = [
        # Base ping at t=1000
        ("V1", 1000, 10.770000, 106.700000),
        # t=1005 (dt=5s <= 9s, exact same pos) -> DROPPED by R2
        ("V1", 1005, 10.770000, 106.700000),
        # t=1013 (dt=8s from 1005, ~1.1m away < 5m) -> DROPPED by R2
        ("V1", 1013, 10.770010, 106.700000),
        # t=1023 (dt=10s > 9s from 1013, exact same pos) -> KEPT (R2 must NOT exceed 9s)
        ("V1", 1023, 10.770010, 106.700000),
        # t=1028 (dt=5s <= 9s, ~111m away >= 5m) -> KEPT (moved significantly)
        ("V1", 1028, 10.771010, 106.700000),
    ]
    df = spark.createDataFrame(rows, ["vehicle", "datetime", "lat", "lng"])
    res = {
        r["datetime"]: r["is_r2_near_dup"]
        for r in flag_r2_near_dup(df, max_dt_sec=9, round_decimals=5, max_dist_m=5.0).collect()
    }

    assert res[1000] is False
    assert res[1005] is True
    assert res[1013] is True
    assert res[1023] is False
    assert res[1028] is False
