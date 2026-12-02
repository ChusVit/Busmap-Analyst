"""
S2.3b — Single-Source PySpark Unit Tests (`tests/test_cleaning_and_etl.py`).

EVERY test calls the EXACT production Spark functions in `pipelines/common/cleaning.py`
used by `02_etl.py` and `02_segments.py` (using a local SparkSession and `config/project.yaml`):
  1. `normalize_coords_cols`: standard (x=lng, y=lat), swapped, outside bbox, absurd, null
  2. `haversine_m_expr`: hand-calculated distances (0 m, 1 deg lat, 0.001 deg lat)
  3. `cell_id_expr`: hand-calculated cells including exact boundary & sub-boundary point
  4. `add_vn_time_cols` / `slot_cols`: ICT midnight crossing (23:59:59 vs 00:00:00)
  5. `flag_dwell_seg`: door open at start, ignition=False at end, moving clean segment
  6. `flag_layover`: (a) 310s continuous slow -> True; (b) 290s -> False; (c) 200s + gap + 200s -> False
  7. `dedup_exact_global`: non-null count tie-break -> smallest shard_id -> rounded coords
  8. `flag_r1_moving_dup_fix`: drops BOTH moving copies <= 30s; untouched when speed == 0
  9. `flag_r2_near_dup`: drops dt <= 9s same round5 or < 5m; keeps dt > 9s and moved >= 5m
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
    add_vn_time_cols,
    build_segments,
    cell_id_expr,
    dedup_exact_global,
    flag_dwell_seg,
    flag_layover,
    flag_r1_moving_dup_fix,
    flag_r2_near_dup,
    haversine_m_expr,
    normalize_coords_cols,
)
from pipelines.common.config import load_config  # noqa: E402


@pytest.fixture(scope="module")
def cfg():
    return load_config()


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    session = (
        SparkSession.builder.appName("CO5135-S2.3b-UnitTests")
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
# 1. Coordinate normalization (Spark production helper)
# ------------------------------------------------------------------
def test_normalize_coords_cols(spark, cfg):
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    schema = StructType([
        StructField("id", StringType(), False),
        StructField("x", DoubleType(), True),
        StructField("y", DoubleType(), True),
    ])
    rows = [
        ("std", 106.6952, 10.7830),         # standard x=lng, y=lat
        ("swapped", 10.7830, 106.6952),     # swapped x=lat, y=lng
        ("hanoi", 105.8542, 21.0285),       # outside HCMC bbox
        ("absurd", 106.7, 1.09e14),         # absurd coordinate
        ("null_y", 106.7, None),            # null
    ]
    df = spark.createDataFrame(rows, schema=schema)
    is_absurd, is_std, is_swp, in_bbox, lat_col, lng_col = normalize_coords_cols(cfg)
    out = {
        r["id"]: r.asDict()
        for r in df.select(
            "id",
            is_absurd.alias("is_absurd"),
            is_std.alias("is_std"),
            is_swp.alias("is_swp"),
            in_bbox.alias("in_bbox"),
            lat_col.alias("lat"),
            lng_col.alias("lng"),
        ).collect()
    }

    assert out["std"]["is_std"] is True and out["std"]["in_bbox"] is True
    assert out["std"]["lat"] == pytest.approx(10.7830) and out["std"]["lng"] == pytest.approx(106.6952)

    assert out["swapped"]["is_swp"] is True and out["swapped"]["in_bbox"] is True
    assert out["swapped"]["lat"] == pytest.approx(10.7830) and out["swapped"]["lng"] == pytest.approx(106.6952)

    assert out["hanoi"]["is_absurd"] is False and out["hanoi"]["in_bbox"] is False
    assert out["absurd"]["is_absurd"] is True and out["absurd"]["in_bbox"] is False
    assert out["null_y"]["is_absurd"] is True


# ------------------------------------------------------------------
# 2. Haversine distance (Spark SQL expression)
# ------------------------------------------------------------------
def test_haversine_m_expr_hand_calculated(spark):
    from pyspark.sql import functions as F

    expected_1deg = 6371000.0 * math.pi / 180.0  # 111,194.92664455873 m
    rows = [
        ("same", 10.7700, 106.7000, 10.7700, 106.7000),
        ("one_deg", 0.0, 0.0, 1.0, 0.0),
        ("hcmc_001", 10.7700, 106.7000, 10.7710, 106.7000),
    ]
    df = spark.createDataFrame(rows, ["id", "lat1", "lng1", "lat2", "lng2"])
    out = {
        r["id"]: r["d"]
        for r in df.select("id", haversine_m_expr(F.col("lat1"), F.col("lng1"), F.col("lat2"), F.col("lng2")).alias("d")).collect()
    }
    assert out["same"] == pytest.approx(0.0, abs=1e-9)
    assert out["one_deg"] == pytest.approx(expected_1deg, abs=1e-3)
    assert out["hcmc_001"] == pytest.approx(expected_1deg / 1000.0, abs=1e-3)


# ------------------------------------------------------------------
# 3. Grid cell assignment (`cell_id_expr`, including cell boundary)
# ------------------------------------------------------------------
def test_cell_id_expr_hand_calculated_and_boundary(spark, cfg):
    from pyspark.sql import functions as F

    # lat_min=10.35, lng_min=106.35, step=0.0025:
    # (10.775, 106.700) -> (0.425 / 0.0025 = 170.0, 0.350 / 0.0025 = 140.0) -> hcmc_170_140
    # Just below boundary: (10.774999, 106.699999) -> (169.9996, 139.9996) -> hcmc_169_139
    rows = [
        ("origin", 10.35, 106.35),
        ("on_boundary", 10.775, 106.700),
        ("below_boundary", 10.774999, 106.699999),
    ]
    df = spark.createDataFrame(rows, ["id", "lat", "lng"])
    out = {
        r["id"]: r["cell_id"]
        for r in df.select("id", cell_id_expr(F.col("lat"), F.col("lng"), cfg).alias("cell_id")).collect()
    }
    assert out["origin"] == "hcmc_0_0"
    assert out["on_boundary"] == "hcmc_170_140"
    assert out["below_boundary"] == "hcmc_169_139"


# ------------------------------------------------------------------
# 4. Midnight-crossing 15-min slot & VN date (`add_vn_time_cols` / `slot_cols`)
# ------------------------------------------------------------------
def test_slot_cols_midnight_crossing_ict(spark, cfg):
    rows = [
        # 2025-04-24 16:59:59 UTC = 2025-04-24 23:59:59 ICT -> slot 95 (23:45)
        ("before_midnight", 1745513999),
        # 2025-04-24 17:00:00 UTC = 2025-04-25 00:00:00 ICT -> slot 0 (00:00)
        ("at_midnight", 1745514000),
        # 2025-04-24 17:15:00 UTC = 2025-04-25 00:15:00 ICT -> slot 1 (00:15)
        ("slot_1", 1745514900),
    ]
    df = spark.createDataFrame(rows, ["id", "datetime"])
    out = {r["id"]: r.asDict() for r in add_vn_time_cols(df, cfg).collect()}

    assert out["before_midnight"]["date_vn"] == "2025-04-24"
    assert out["before_midnight"]["hour_vn"] == 23
    assert out["before_midnight"]["slot_15m"] == 95
    assert out["before_midnight"]["slot_start"] == "23:45"

    assert out["at_midnight"]["date_vn"] == "2025-04-25"
    assert out["at_midnight"]["hour_vn"] == 0
    assert out["at_midnight"]["slot_15m"] == 0
    assert out["at_midnight"]["slot_start"] == "00:00"

    assert out["slot_1"]["date_vn"] == "2025-04-25"
    assert out["slot_1"]["slot_15m"] == 1
    assert out["slot_1"]["slot_start"] == "00:15"


# ------------------------------------------------------------------
# 5. Segment dwell flag (`flag_dwell_seg`)
# ------------------------------------------------------------------
def test_flag_dwell_seg(spark):
    rows = [
        # Door open at START of segment -> dwell = True
        ("door_start", True, True, True, False, False, False),
        # Ignition=False at END of segment -> dwell = True
        ("ign_off_end", True, False, False, False, False, False),
        # Both ends ignition=True and all doors closed -> dwell = False
        ("clean_moving", True, True, False, False, False, False),
    ]
    cols = ["id", "prev_ignition", "ignition", "prev_door_up", "prev_door_down", "door_up", "door_down"]
    df = spark.createDataFrame(rows, cols)
    out = {r["id"]: r["is_dwell_seg"] for r in flag_dwell_seg(df).collect()}

    assert out["door_start"] is True
    assert out["ign_off_end"] is True
    assert out["clean_moving"] is False


# ------------------------------------------------------------------
# 6. Contiguous layover flag (`flag_layover`) — 3 runs: 310s, 290s, 200s+gap+200s
# ------------------------------------------------------------------
def test_flag_layover_three_runs(spark, cfg):
    # Config: layover_speed_kmh = 1.0, layover_min_minutes = 5 (300 s)
    rows = []

    # (a) Vehicle A: continuous slow (0.2 km/h) for 310 s (5*60 + 10 = 310s > 300s) -> ALL True
    t = 1000
    for dt in [60, 60, 60, 60, 60, 10]:
        rows.append(("VA", "2025-04-01", t, t + dt, dt, 0.2))
        t += dt

    # (b) Vehicle B: continuous slow (0.2 km/h) for 290 s (4*60 + 50 = 290s <= 300s) -> ALL False
    t = 2000
    for dt in [60, 60, 60, 60, 50]:
        rows.append(("VB", "2025-04-01", t, t + dt, dt, 0.2))
        t += dt

    # (c) Vehicle C: slow 200 s (4*50) + gap (120 s missing segment, dt>60 filtered out) + slow 200 s (4*50)
    #     Total slow time is 400 s, but split by gap into two 200 s runs -> ALL False!
    t = 3000
    for dt in [50, 50, 50, 50]:
        rows.append(("VC", "2025-04-01", t, t + dt, dt, 0.2))
        t += dt
    t += 120  # gap (segment with dt=120s was dropped as invalid)
    for dt in [50, 50, 50, 50]:
        rows.append(("VC", "2025-04-01", t, t + dt, dt, 0.2))
        t += dt

    df = spark.createDataFrame(rows, ["vehicle", "date_vn", "start_ts", "end_ts", "dt_sec", "v_seg_kmh"])
    res = flag_layover(df, cfg).collect()

    va_flags = [r["is_layover"] for r in res if r["vehicle"] == "VA"]
    vb_flags = [r["is_layover"] for r in res if r["vehicle"] == "VB"]
    vc_flags = [r["is_layover"] for r in res if r["vehicle"] == "VC"]

    assert len(va_flags) == 6 and all(va_flags), f"Expected all True for 310s run, got {va_flags}"
    assert len(vb_flags) == 5 and not any(vb_flags), f"Expected all False for 290s run, got {vb_flags}"
    assert len(vc_flags) == 8 and not any(vc_flags), f"Expected all False for 200s+gap+200s, got {vc_flags}"


# ------------------------------------------------------------------
# 7. Global exact deduplication tie-break (`dedup_exact_global`)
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
        ("sub_raw_001", "V1", 1000, 106.7000001, 10.7700001, None, None, None),
        ("sub_raw_002", "V1", 1000, 106.7000004, 10.7700004, "D1", 25.0, True),
        ("sub_raw_050", "V1", 1020, 106.701, 10.771, "D1", 30.0, True),
        ("sub_raw_010", "V1", 1020, 106.701, 10.771, "D1", 30.0, True),
    ]
    df = spark.createDataFrame(rows, schema=schema)
    out = dedup_exact_global(df, coord_round_decimals=6).orderBy("datetime").collect()

    assert len(out) == 2
    assert out[0]["shard_id"] == "sub_raw_002" and out[0]["driver"] == "D1" and out[0]["x"] == 106.7
    assert out[1]["shard_id"] == "sub_raw_010"


# ------------------------------------------------------------------
# 8. R1 moving duplicate fix (`flag_r1_moving_dup_fix`)
# ------------------------------------------------------------------
def test_r1_drops_both_moving_copies_and_ignores_speed_zero(spark, cfg):
    rows = [
        ("V1", 1000, 10.811733, 106.855630, 37.0),
        ("V1", 1017, 10.811733, 106.855630, 37.0),
        ("V1", 2000, 10.820000, 106.860000, 20.0),
        ("V1", 2031, 10.820000, 106.860000, 20.0),
        ("V1", 3000, 10.830000, 106.870000, 15.0),
        ("V1", 3010, 10.830000, 106.870000, 25.0),
        ("V1", 4000, 10.840000, 106.880000, 0.0),
        ("V1", 4005, 10.840000, 106.880000, 0.0),
    ]
    df = spark.createDataFrame(rows, ["vehicle", "datetime", "lat", "lng", "speed_kmh"])
    res = {r["datetime"]: r["is_r1_dup_fix"] for r in flag_r1_moving_dup_fix(df, cfg).collect()}

    assert res[1000] is True and res[1017] is True
    assert res[2000] is False and res[2031] is False
    assert res[3000] is False and res[3010] is False
    assert res[4000] is False and res[4005] is False


# ------------------------------------------------------------------
# 9. R2 near-duplicate stationary filter (`flag_r2_near_dup`)
# ------------------------------------------------------------------
def test_r2_near_dup_stationary_rules(spark, cfg):
    rows = [
        ("V1", 1000, 10.770000, 106.700000),
        ("V1", 1005, 10.770000, 106.700000),
        ("V1", 1013, 10.770010, 106.700000),
        ("V1", 1023, 10.770010, 106.700000),
        ("V1", 1028, 10.771010, 106.700000),
    ]
    df = spark.createDataFrame(rows, ["vehicle", "datetime", "lat", "lng"])
    res = {r["datetime"]: r["is_r2_near_dup"] for r in flag_r2_near_dup(df, cfg).collect()}

    assert res[1000] is False
    assert res[1005] is True
    assert res[1013] is True
    assert res[1023] is False
    assert res[1028] is False


# ------------------------------------------------------------------
# 10. Segment builder (`build_segments`): 3 pings -> 2 segs, dt>60, v>85
# ------------------------------------------------------------------
def test_build_segments_validity_and_filtering(spark, cfg):
    # 0.001 deg lat = 111.1949 m:
    #   - 20 s -> 20.015 km/h (valid)
    #   - 65 s -> dt > 60 (invalid_dt)
    #   - 0.003 deg lat = 333.58 m in 10 s -> 120.09 km/h > 85 (invalid_v)
    cols = [
        "vehicle", "date_vn", "datetime", "lat", "lng", "speed_kmh",
        "ignition", "door_up", "door_down", "hour_vn", "slot_15m", "slot_start", "is_outage_slot",
    ]
    rows = [
        # V1: 3 pings -> 2 valid segments (each 20s, ~20.015 km/h)
        ("V1", "2025-04-01", 1000, 10.7700, 106.7000, 20.0, True, False, False, 8, 32, "08:00", False),
        ("V1", "2025-04-01", 1020, 10.7710, 106.7000, 20.0, True, False, False, 8, 32, "08:00", False),
        ("V1", "2025-04-01", 1040, 10.7720, 106.7000, 20.0, True, False, False, 8, 32, "08:00", False),
        # V2: 1 pair with dt=65s > 60 -> dropped (is_valid_dt=False, is_valid_seg=False)
        ("V2", "2025-04-01", 2000, 10.7700, 106.7000, 10.0, True, False, False, 8, 32, "08:00", False),
        ("V2", "2025-04-01", 2065, 10.7710, 106.7000, 10.0, True, False, False, 8, 32, "08:00", False),
        # V3: 1 pair with dt=10s, dist=333.58m -> v=120.09 km/h > 85 -> dropped (is_valid_v=False, is_valid_seg=False)
        ("V3", "2025-04-01", 3000, 10.7700, 106.7000, 30.0, True, False, False, 8, 32, "08:00", False),
        ("V3", "2025-04-01", 3010, 10.7730, 106.7000, 30.0, True, False, False, 8, 32, "08:00", False),
    ]
    df = spark.createDataFrame(rows, cols)
    segs = build_segments(df, cfg).orderBy("vehicle", "start_ts").collect()

    assert len(segs) == 4  # 2 from V1 + 1 from V2 + 1 from V3
    v1_segs = [s for s in segs if s["vehicle"] == "V1"]
    assert len(v1_segs) == 2
    assert all(s["is_valid_seg"] for s in v1_segs)
    assert v1_segs[0]["dt_sec"] == 20 and v1_segs[0]["v_seg_kmh"] == pytest.approx(20.015, abs=0.05)

    v2_seg = [s for s in segs if s["vehicle"] == "V2"][0]
    assert v2_seg["dt_sec"] == 65 and v2_seg["is_valid_dt"] is False and v2_seg["is_valid_seg"] is False

    v3_seg = [s for s in segs if s["vehicle"] == "V3"][0]
    assert v3_seg["dt_sec"] == 10 and v3_seg["is_valid_dt"] is True
    assert v3_seg["v_seg_kmh"] > 85.0 and v3_seg["is_valid_v"] is False and v3_seg["is_valid_seg"] is False

