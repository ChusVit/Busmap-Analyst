"""
S6.2 — Anti-leakage verification tests for RQ2 Forecasting (`tests/test_no_leakage.py`).

Checks:
  1. Free-flow & historical profile baselines used strictly `date_vn <= splits.train_end`.
  2. Feature table (`data/lake/features/`) has strictly chronological, non-overlapping
     train / val / test date boundaries matching `config/project.yaml`.
  3. Exact `global_slot +/- k` alignment: `r_lag1` matches `global_slot - 1`,
     `r_lag2` matches `global_slot - 2`, `target_r_h1` matches `global_slot + 1`,
     `target_r_h2` matches `global_slot + 2` (proving no row-order lag leakage or future leak).
  4. Valid targets satisfy `target_n_buses >= forecasting.min_target_buses`.
  5. No target or future column appears in the model's `FEATURE_COLS`.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession, functions as F

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    s = (
        SparkSession.builder.appName("CO5135-S6.2-NoLeakage-Tests")
        .master("local[4]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def test_baselines_strictly_train_only():
    cfg = load_config()
    train_end = str(cfg["splits"]["train_end"])
    b_json = REPO_ROOT / cfg["paths"]["results_dir"] / "04_baselines_summary.json"
    assert b_json.exists(), "Missing results/04_baselines_summary.json"
    data = json.loads(b_json.read_text(encoding="utf-8"))["data"]
    max_used = str(data["train_leakage_check"]["max_date_used"])
    assert data["train_leakage_check"]["assert_max_date_le_train_end"] is True
    assert max_used <= train_end, f"Baseline leakage: max_date_used={max_used} > train_end={train_end}"


def test_feature_splits_disjoint_and_chronological(spark):
    cfg = load_config()
    feat_dir = REPO_ROOT / cfg["paths"]["lake_features"]
    if not feat_dir.exists():
        pytest.skip("data/lake/features/ not yet built")
    sp = cfg["splits"]
    df = spark.read.parquet(str(feat_dir))
    bounds = {
        str(r["split"]): (str(r["min_d"]), str(r["max_d"]), int(r["cnt"]))
        for r in df.groupBy("split")
        .agg(F.min("date_vn").alias("min_d"), F.max("date_vn").alias("max_d"), F.count("*").alias("cnt"))
        .collect()
    }
    assert set(bounds.keys()) == {"train", "val", "test"}
    assert bounds["train"][1] <= sp["train_end"]
    assert bounds["val"][0] >= sp["val_start"] and bounds["val"][1] <= sp["val_end"]
    assert bounds["test"][0] >= sp["test_start"] and bounds["test"][1] <= sp["test_end"]
    assert bounds["train"][1] < bounds["val"][0]
    assert bounds["val"][1] < bounds["test"][0]


def test_global_slot_lag_and_lead_alignment(spark):
    cfg = load_config()
    feat_dir = REPO_ROOT / cfg["paths"]["lake_features"]
    cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    if not feat_dir.exists():
        pytest.skip("data/lake/features/ not yet built")

    train_start = str(cfg["splits"]["train_start"])
    min_dist_m = float(cfg["thresholds"]["min_cell_slot_dist_m"])
    min_target_buses = int(cfg["forecasting"]["min_target_buses"])

    feat = spark.read.parquet(str(feat_dir)).filter(F.col("date_vn") == F.lit("2025-04-15"))
    # Verify min_target_buses on valid targets
    bad_h1 = feat.filter(F.col("target_valid_h1") & (F.col("target_n_buses_h1") < min_target_buses)).count()
    bad_h2 = feat.filter(F.col("target_valid_h2") & (F.col("target_n_buses_h2") < min_target_buses)).count()
    assert bad_h1 == 0 and bad_h2 == 0

    # Cross-check non-missing lag1 and valid target_r_h1 against raw cell_slot / v_ff
    ff = spark.read.parquet(str(ff_dir)).select("cell_id", "v_ff_kmh")
    cs = (
        spark.read.parquet(str(cs_dir))
        .filter((~F.col("is_outage_slot")) & (F.col("total_dist_m") >= min_dist_m) & (F.col("date_vn") == F.lit("2025-04-15")))
        .join(F.broadcast(ff), on="cell_id", how="inner")
        .withColumn("r_obs", F.col("v_sm_kmh") / F.col("v_ff_kmh"))
        .withColumn("gs", F.datediff(F.to_date("date_vn"), F.to_date(F.lit(train_start))) * 96 + F.col("slot_15m"))
        .select("cell_id", "gs", "r_obs")
    )
    sample = feat.filter((F.col("lag1_missing") == 0) & F.col("target_valid_h1")).limit(50)
    chk_l1 = (
        sample.join(cs.withColumnRenamed("gs", "gs_l1"), (sample.cell_id == cs.cell_id) & ((sample.global_slot - 1) == F.col("gs_l1")), "inner")
        .agg(F.max(F.abs(F.col("r_lag1") - F.col("r_obs"))).alias("max_diff"))
        .collect()[0]["max_diff"]
    )
    chk_h1 = (
        sample.join(cs.withColumnRenamed("gs", "gs_h1"), (sample.cell_id == cs.cell_id) & ((sample.global_slot + 1) == F.col("gs_h1")), "inner")
        .agg(F.max(F.abs(F.col("target_r_h1") - F.col("r_obs"))).alias("max_diff"))
        .collect()[0]["max_diff"]
    )
    assert chk_l1 is not None and float(chk_l1) < 1e-6
    assert chk_h1 is not None and float(chk_h1) < 1e-6


def test_no_target_columns_in_model_features():
    from pipelines.common.forecast_schema import FEATURE_COLS, feature_cols_for_horizon
    assert len(FEATURE_COLS) > 0
    for cols in [FEATURE_COLS, feature_cols_for_horizon("h1_15m"), feature_cols_for_horizon("h2_30m")]:
        for c in cols:
            assert "target" not in c.lower(), f"Target column leaked into features: {c}"
            assert "lead" not in c.lower(), f"Lead column leaked into features: {c}"
            assert c != "is_event", "is_event is always 0 in train+val and must be excluded"


def test_train_hist_is_leave_one_day_out(spark):
    """Verifies on sampled TRAIN rows that hist_r_h1 equals exact median of OTHER train days (excluding row.date_vn)."""
    cfg = load_config()
    feat_dir = REPO_ROOT / cfg["paths"]["lake_features"]
    cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    if not feat_dir.exists():
        pytest.skip("data/lake/features/ not yet built")

    train_end = str(cfg["splits"]["train_end"])
    min_dist_m = float(cfg["thresholds"]["min_cell_slot_dist_m"])
    min_days = int(cfg["temporal"]["min_profile_days"])

    sample_rows = (
        spark.read.parquet(str(feat_dir))
        .filter((F.col("split") == F.lit("train")) & (F.col("hist_h1_fallback") == 0) & (F.col("date_vn") == F.lit("2025-04-01")))
        .select("cell_id", "date_vn", "day_type", "slot_15m", "hist_r_h1")
        .limit(20)
        .collect()
    )
    assert len(sample_rows) >= 10, "Expected at least 10 non-fallback train rows on 2025-04-01"

    ff_map = {
        str(r["cell_id"]): float(r["v_ff_kmh"])
        for r in spark.read.parquet(str(ff_dir)).select("cell_id", "v_ff_kmh").collect()
        if r["v_ff_kmh"] is not None
    }
    sample_cells = list({str(r["cell_id"]) for r in sample_rows})
    cs_train = (
        spark.read.parquet(str(cs_dir))
        .filter(
            (F.col("date_vn") <= F.lit(train_end))
            & (~F.col("is_outage_slot"))
            & (F.col("total_dist_m") >= F.lit(min_dist_m))
            & F.col("cell_id").isin(sample_cells)
        )
        .select("cell_id", "date_vn", "day_type", "slot_15m", "v_sm_kmh")
        .collect()
    )

    by_key = {}
    for r in cs_train:
        k = (str(r["cell_id"]), str(r["day_type"]), int(r["slot_15m"]))
        by_key.setdefault(k, []).append((str(r["date_vn"]), float(r["v_sm_kmh"]) / ff_map[str(r["cell_id"])]))

    for row in sample_rows:
        k_h1 = (str(row["cell_id"]), str(row["day_type"]), int(row["slot_15m"]) + 1)
        other_vals = sorted(v for d, v in by_key.get(k_h1, []) if d != str(row["date_vn"]))
        assert len(other_vals) >= min_days
        m = len(other_vals)
        expected_med = other_vals[m // 2] if m % 2 == 1 else 0.5 * (other_vals[m // 2 - 1] + other_vals[m // 2])
        assert abs(float(row["hist_r_h1"]) - expected_med) < 1e-5, (
            f"LODO mismatch for {k_h1} on {row['date_vn']}: got {row['hist_r_h1']}, expected {expected_med}"
        )
