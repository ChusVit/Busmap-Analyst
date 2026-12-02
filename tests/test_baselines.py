"""
S3.2 — Unit Tests for Train-Only Baselines (`tests/test_baselines.py`).

Calls the EXACT production Spark functions in `pipelines/common/baselines.py`:
  1. Exact P85 free-flow calculation on hand-calculated fixture
  2. Fallback from `free_flow_hours` to `free_flow_fallback_hours`, and `none` (no citywide median fill)
  3. Anti-leakage assertion blocks when input contains any date > `splits.train_end`
  4. Historical profile median with `min_profile_days` nulling
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.baselines import assert_train_only, compute_free_flow, compute_hist_profile  # noqa: E402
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
        SparkSession.builder.appName("CO5135-S3.2-BaselineTests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _make_cell_slot_df(spark, rows):
    cols = ["cell_id", "date_vn", "slot_15m", "hour_vn", "day_type", "v_sm_kmh", "n_buses", "total_dist_m", "is_outage_slot"]
    return spark.createDataFrame(rows, cols)


def test_free_flow_p85_hand_calculated_and_fallback_and_none(spark, cfg):
    # Config: free_flow_hours=[5,6], fallback=[5,6,21,22], min_ff_cell_slots=20, min_cell_slot_dist_m=150, P85
    rows = []

    # Cell A: 21 weekday hour=5 slots with v_sm = 10, 11, ..., 30 (sorted, index 0..20).
    # Exact linear-interpolation P85 on 21 values (idx = 0.85 * 20 = 17.0) = 10 + 17 = 27.0 km/h!
    for i in range(21):
        rows.append(("cell_A", f"2025-03-{(20 + (i % 10)):02d}", 20 + (i % 4), 5, "weekday", float(10 + i), 2, 250.0, False))
    # Add an outage slot and a short-dist (<150m) slot with huge speed -> MUST be ignored!
    rows.append(("cell_A", "2025-03-21", 20, 5, "weekday", 80.0, 2, 250.0, True))
    rows.append(("cell_A", "2025-03-22", 21, 5, "weekday", 80.0, 2, 80.0, False))

    # Cell B: only 5 weekday hour=5 slots (<20), plus 16 weekend hour=21 slots -> total 21 in fallback_hours!
    # Values = 20, 21, ..., 40 -> exact P85 (idx = 0.85 * 20 = 17.0) = 20 + 17 = 37.0 km/h, ff_source="fallback_hours"
    for i in range(5):
        rows.append(("cell_B", f"2025-03-{21 + i:02d}", 20, 5, "weekday", float(20 + i), 2, 200.0, False))
    for i in range(5, 21):
        rows.append(("cell_B", f"2025-03-{20 + (i % 10):02d}", 84 + (i % 4), 21, "sat", float(20 + i), 2, 200.0, False))

    # Cell C: only 4 slots total -> ff_source="none", v_ff_kmh=None (NOT filled with citywide median!)
    for i in range(4):
        rows.append(("cell_C", f"2025-03-{21 + i:02d}", 20, 5, "weekday", 25.0, 2, 200.0, False))

    df = _make_cell_slot_df(spark, rows)
    out = {r["cell_id"]: r.asDict() for r in compute_free_flow(df, cfg).collect()}

    assert out["cell_A"]["ff_source"] == "free_flow_hours"
    assert out["cell_A"]["ff_n_slots"] == 21
    assert out["cell_A"]["v_ff_kmh"] == pytest.approx(27.0, abs=1e-6)

    assert out["cell_B"]["ff_source"] == "fallback_hours"
    assert out["cell_B"]["ff_n_slots"] == 21
    assert out["cell_B"]["v_ff_kmh"] == pytest.approx(37.0, abs=1e-6)

    assert out["cell_C"]["ff_source"] == "none"
    assert out["cell_C"]["v_ff_kmh"] is None


def test_anti_leakage_blocks_dates_after_train_end(spark, cfg):
    # splits.train_end is "2025-04-13"; injecting "2025-04-14" MUST raise AssertionError!
    rows = [
        ("cell_A", "2025-04-13", 20, 5, "weekday", 30.0, 2, 200.0, False),
        ("cell_A", "2025-04-14", 20, 5, "weekday", 35.0, 2, 200.0, False),
    ]
    df = _make_cell_slot_df(spark, rows)

    with pytest.raises(AssertionError, match="DATA LEAKAGE"):
        assert_train_only(df, cfg["splits"]["train_end"])

    with pytest.raises(AssertionError, match="DATA LEAKAGE"):
        compute_free_flow(df, cfg)

    with pytest.raises(AssertionError, match="DATA LEAKAGE"):
        compute_hist_profile(df, cfg)


def test_hist_profile_min_profile_days(spark, cfg):
    # min_profile_days = 3, min_cell_slot_dist_m = 150
    rows = [
        # Group 1: 3 distinct days -> median([10, 20, 30]) = 20.0
        ("cell_A", "2025-03-21", 32, 8, "weekday", 10.0, 2, 200.0, False),
        ("cell_A", "2025-03-24", 32, 8, "weekday", 20.0, 3, 200.0, False),
        ("cell_A", "2025-03-25", 32, 8, "weekday", 30.0, 4, 200.0, False),
        # Group 2: only 2 distinct days -> v_hist_median_kmh MUST be None
        ("cell_A", "2025-03-22", 32, 8, "sat", 15.0, 2, 200.0, False),
        ("cell_A", "2025-03-29", 32, 8, "sat", 25.0, 2, 200.0, False),
    ]
    df = _make_cell_slot_df(spark, rows)
    out = {(r["cell_id"], r["day_type"], r["slot_15m"]): r.asDict() for r in compute_hist_profile(df, cfg).collect()}

    g1 = out[("cell_A", "weekday", 32)]
    assert g1["n_days"] == 3
    assert g1["v_hist_median_kmh"] == pytest.approx(20.0, abs=1e-6)

    g2 = out[("cell_A", "sat", 32)]
    assert g2["n_days"] == 2
    assert g2["v_hist_median_kmh"] is None
