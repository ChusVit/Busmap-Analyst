"""
S11.4 — Action Mode Batch Insights (`pipelines/batch/11_action_insights.py`).

Generates two `_meta`-verified artifacts for the Action Mode ("Hành động") tab:
  1. `results/rq3/hotspot_peak_hours.json`:
     For each top-50 hotspot cell in `results/rq3/top50_by_delay_per_pass_primary_ff.csv`,
     computes peak congested hour (`hour_vn` with highest `% r < moderate_min` on non-outage
     service-hour cell-slots) and lists the bus routes traversing that cell (from
     `results/routes/route_network.geojson`).
  2. `results/rq2/forecast_2025-04-27.json` (P1):
     Applies the trained Spark GBT models (`data/models/rq2_gbt_h1_15m`, `rq2_gbt_h2_30m`)
     STRICTLY to test-set day `2025-04-27` (morning replay window 06:00–10:00 ICT) to produce
     +15 min and +30 min forecasts per `(slot_15m, cell_id)`. NEVER runs on train-set dates.

Usage:
    .venv/bin/python pipelines/batch/11_action_insights.py
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Set

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.forecast_schema import feature_cols_for_horizon
from pipelines.common.results import _git_sha, write_result

SCRIPT_REL = "pipelines/batch/11_action_insights.py"
FORECAST_DATE = "2025-04-27"


def build_spark(cfg: Dict[str, Any]):
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession

    sp = cfg["spark"]
    return (
        SparkSession.builder.appName("CO5135_S11_4_ActionInsights")
        .master(sp["master"])
        .config("spark.driver.memory", sp["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(sp["shuffle_partitions"]))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def build_cell_routes_map(network_geojson_path: Path) -> Dict[str, List[str]]:
    if not network_geojson_path.exists():
        return {}
    gj = json.loads(network_geojson_path.read_text(encoding="utf-8"))
    cell_routes: Dict[str, Set[str]] = defaultdict(set)
    for feat in gj.get("features", []):
        props = feat.get("properties") or {}
        cid = str(props.get("cell_id") or "")
        if not cid:
            continue
        for r in props.get("routes") or []:
            cell_routes[cid].add(str(r))

    def _rkey(rn: str):
        digits = ""
        for ch in rn:
            if ch.isdigit():
                digits += ch
            else:
                break
        return (int(digits) if digits else 99999, rn)

    return {cid: sorted(rs, key=_rkey) for cid, rs in cell_routes.items()}


def main() -> None:
    t0 = time.perf_counter()
    cfg = load_config()
    git_sha = _git_sha()

    # Anti-leakage guard: forecast date MUST belong to the test split
    test_start = str(cfg["splits"]["test_start"])
    test_end = str(cfg["splits"]["test_end"])
    assert test_start <= FORECAST_DATE <= test_end, (
        f"Anti-leakage violation: {FORECAST_DATE} is outside test split [{test_start}, {test_end}]"
    )

    results_dir = REPO_ROOT / cfg["paths"]["results_dir"]
    hotspots_csv = results_dir / "rq3" / "top50_by_delay_per_pass_primary_ff.csv"
    network_path = results_dir / "routes" / "route_network.geojson"
    cell_slot_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"]
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    features_dir = REPO_ROOT / cfg["paths"]["lake_features"]
    models_dir = REPO_ROOT / cfg["paths"]["models_dir"]

    hotspots_pdf = pd.read_csv(hotspots_csv)
    top_cell_ids = hotspots_pdf["cell_id"].astype(str).tolist()
    cell_routes_map = build_cell_routes_map(network_path)

    mod_min = float(cfg["thresholds"]["moderate_min"])
    min_dist_m = float(cfg["thresholds"]["min_cell_slot_dist_m"])
    svc_start = int(cfg["temporal"]["service_start_hour"])
    svc_end = int(cfg["temporal"]["service_end_hour"])

    spark = build_spark(cfg)
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import GBTRegressionModel
    from pyspark.sql import functions as F

    try:
        # 1. Hotspot peak congested hours from data/lake/cell_slot + free_flow
        cs_df = spark.read.parquet(str(cell_slot_dir))
        ff_df = spark.read.parquet(str(ff_dir)).select("cell_id", "v_ff_kmh")

        cs_top = (
            cs_df.filter(
                F.col("cell_id").isin(top_cell_ids)
                & (F.col("is_outage_slot") == False)
                & (F.col("total_dist_m") >= F.lit(min_dist_m))
                & (F.col("hour_vn") >= F.lit(svc_start))
                & (F.col("hour_vn") < F.lit(svc_end))
            )
            .join(ff_df, on="cell_id", how="inner")
            .filter(F.col("v_ff_kmh") > 0)
            .withColumn("r_val", F.col("v_sm_kmh") / F.col("v_ff_kmh"))
            .withColumn("is_cong", F.when(F.col("r_val") < F.lit(mod_min), F.lit(1.0)).otherwise(F.lit(0.0)))
        )
        n_cs_rows = cs_top.count()

        by_ch = (
            cs_top.groupBy("cell_id", "hour_vn")
            .agg(
                F.count("*").alias("n_slots"),
                F.avg("is_cong").alias("pct_congested"),
                F.avg("r_val").alias("mean_r"),
            )
            .filter(F.col("n_slots") >= 5)
            .collect()
        )

        hours_by_cell: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for row in by_ch:
            hours_by_cell[str(row["cell_id"])].append(
                {
                    "hour_vn": int(row["hour_vn"]),
                    "n_slots": int(row["n_slots"]),
                    "pct_congested": round(float(row["pct_congested"]) * 100.0, 1),
                    "mean_r": round(float(row["mean_r"]), 3),
                }
            )

        hotspots_enriched: Dict[str, Dict[str, Any]] = {}
        for cid in top_cell_ids:
            hlist = sorted(
                hours_by_cell.get(cid, []),
                key=lambda x: (-x["pct_congested"], x["mean_r"]),
            )
            top_h = hlist[0] if hlist else None
            routes = cell_routes_map.get(cid, [])
            hotspots_enriched[cid] = {
                "cell_id": cid,
                "routes": routes,
                "n_routes": len(routes),
                "peak_hour_vn": top_h["hour_vn"] if top_h else None,
                "peak_hour_label": f"{top_h['hour_vn']:02d}:00–{top_h['hour_vn'] + 1:02d}:00" if top_h else None,
                "peak_hour_pct_congested": top_h["pct_congested"] if top_h else None,
                "peak_hour_mean_r": top_h["mean_r"] if top_h else None,
                "peak_hour_slots": top_h["n_slots"] if top_h else 0,
            }

        rt1 = round(time.perf_counter() - t0, 2)
        write_result(
            "hotspot_peak_hours",
            {
                "congestion_r_threshold": mod_min,
                "n_hotspots": len(top_cell_ids),
                "by_cell": hotspots_enriched,
            },
            script=SCRIPT_REL,
            input_ref=f"{cfg['paths']['lake_cell_slot']} + results/rq3/top50_by_delay_per_pass_primary_ff.csv + results/routes/route_network.geojson",
            date_range=[cfg["calendar"]["dataset_start_utc"], cfg["calendar"]["dataset_end_utc"]],
            filters=f"top50 primary_ff, is_outage_slot=false, total_dist_m>={min_dist_m}, hour_vn in [{svc_start},{svc_end}), n_slots>=5",
            rows_in=n_cs_rows,
            runtime_s=rt1,
            subdir="rq3",
            git_sha=git_sha,
        )
        print(f"[S11.4] Wrote results/rq3/hotspot_peak_hours.json ({len(hotspots_enriched)} hotspots, {rt1:.2f}s)")

        # 2. P1 Forecast (+15m / +30m) strictly for test-set date 2025-04-27 (06:00-10:00 ICT)
        t1 = time.perf_counter()
        ft_df = (
            spark.read.parquet(str(features_dir))
            .filter(
                (F.col("date_vn") == F.lit(FORECAST_DATE))
                & (F.col("hour_vn") >= 6)
                & (F.col("hour_vn") <= 10)
            )
            .cache()
        )
        n_ft_rows = ft_df.count()

        m_h1 = GBTRegressionModel.load(str(models_dir / "rq2_gbt_h1_15m"))
        m_h2 = GBTRegressionModel.load(str(models_dir / "rq2_gbt_h2_30m"))

        asm_h1 = VectorAssembler(
            inputCols=feature_cols_for_horizon("h1_15m"),
            outputCol="features",
            handleInvalid="keep",
        )
        asm_h2 = VectorAssembler(
            inputCols=feature_cols_for_horizon("h2_30m"),
            outputCol="features",
            handleInvalid="keep",
        )

        p1 = (
            m_h1.transform(asm_h1.transform(ft_df))
            .select(
                "cell_id",
                "slot_15m",
                "hour_vn",
                "r_t",
                "n_buses_t",
                "target_r_h1",
                "target_valid_h1",
                F.col("prediction").alias("pred_r_h1"),
            )
        )
        p2 = (
            m_h2.transform(asm_h2.transform(ft_df))
            .select(
                "cell_id",
                "slot_15m",
                "target_r_h2",
                "target_valid_h2",
                F.col("prediction").alias("pred_r_h2"),
            )
        )
        joined = p1.join(p2, on=["cell_id", "slot_15m"], how="inner").collect()

        by_slot: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        err_h1: List[float] = []
        err_h2: List[float] = []

        for row in joined:
            slot = int(row["slot_15m"])
            h = slot // 4
            m = (slot % 4) * 15
            slot_label = f"{h:02d}:{m:02d}"
            cid = str(row["cell_id"])
            pr1 = round(float(row["pred_r_h1"]), 3)
            pr2 = round(float(row["pred_r_h2"]), 3)
            rt_val = round(float(row["r_t"]), 3) if row["r_t"] is not None else None
            tr1 = round(float(row["target_r_h1"]), 3) if row["target_r_h1"] is not None else None
            tr2 = round(float(row["target_r_h2"]), 3) if row["target_r_h2"] is not None else None

            if bool(row["target_valid_h1"]) and tr1 is not None:
                err_h1.append(abs(pr1 - tr1))
            if bool(row["target_valid_h2"]) and tr2 is not None:
                err_h2.append(abs(pr2 - tr2))

            by_slot[slot_label].append(
                {
                    "cell_id": cid,
                    "r_t": rt_val,
                    "pred_r_h1": pr1,
                    "pred_r_h2": pr2,
                    "actual_r_h1": tr1 if bool(row["target_valid_h1"]) else None,
                    "actual_r_h2": tr2 if bool(row["target_valid_h2"]) else None,
                    "n_buses_t": int(row["n_buses_t"] or 0),
                    "routes": cell_routes_map.get(cid, []),
                }
            )

        # Sort each slot's cells by lowest predicted +15m r first (most congested predicted first)
        for sl in by_slot:
            by_slot[sl].sort(key=lambda x: x["pred_r_h1"])

        mae_h1 = round(sum(err_h1) / len(err_h1), 4) if err_h1 else None
        mae_h2 = round(sum(err_h2) / len(err_h2), 4) if err_h2 else None
        rt2 = round(time.perf_counter() - t1, 2)

        write_result(
            f"forecast_{FORECAST_DATE}",
            {
                "date_vn": FORECAST_DATE,
                "split": "test",
                "test_split_range": [test_start, test_end],
                "models": {
                    "h1_15m": "data/models/rq2_gbt_h1_15m",
                    "h2_30m": "data/models/rq2_gbt_h2_30m",
                },
                "summary": {
                    "n_slots": len(by_slot),
                    "n_cell_slots": len(joined),
                    "eval_n_h1": len(err_h1),
                    "eval_n_h2": len(err_h2),
                    "mae_h1_15m": mae_h1,
                    "mae_h2_30m": mae_h2,
                },
                "slots": sorted(by_slot.keys()),
                "by_slot": dict(by_slot),
            },
            script=SCRIPT_REL,
            input_ref=f"{cfg['paths']['lake_features']} (date_vn={FORECAST_DATE}) + data/models/rq2_gbt_h1_15m + rq2_gbt_h2_30m",
            date_range=[FORECAST_DATE, FORECAST_DATE],
            filters=f"STRICT test split only (date_vn={FORECAST_DATE}, hour_vn in [6,10])",
            rows_in=n_ft_rows,
            runtime_s=rt2,
            subdir="rq2",
            git_sha=git_sha,
        )
        print(
            f"[S11.4] Wrote results/rq2/forecast_{FORECAST_DATE}.json "
            f"({len(by_slot)} slots, {len(joined):,} cell-slots, MAE_h1={mae_h1}, MAE_h2={mae_h2}, {rt2:.2f}s)"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
