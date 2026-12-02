"""
S6.3 — RQ2 Short-Term Congestion Forecasting (+15m & +30m) (`pipelines/batch/09_rq2_forecast.py`).

Models (per PLAN.md S6.3):
  1. Historical (train-only profile `hist_r_t`)
  2. Persistence (`r_t`)
  3. LinearRegression (tuned on val, refit on train+val)
  4. GBTRegressor (tuned on val, refit on train+val)

Evaluation on chronological TEST (`2025-04-18..2025-05-10`):
  - MAE / RMSE on `r` and in `km/h` (`|pred - target| * v_ff_kmh`)
  - Precision / Recall / F1 for `congested = r < 0.6`
  - Stratified by: `test_normal`, `test_event`, `test_holiday`, `test_event_and_holiday`
  - Stratified by confidence (`n_buses_t >= 3`, `== 2`, `<= 1`)
  - Onset analysis (`r_t >= 0.6` -> `target_r < 0.6`)
  - REVIEW #4 mandatory breakdown: `polygon` / `ring_1km` / `rest` x `in_diversion_regime` vs `out_of_regime`

Sanity gate:
  - GBT MAE improvement over Persistence at +15 min must be <= 40% (else suspect leakage & FAIL).

Outputs:
  - `results/rq2/metrics.json`
  - `results/rq2/feature_importance.json`
  - `results/rq2/predictions_sample.parquet`
  - `data/models/rq2_{lr,gbt}_{h1,h2}/`
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import DataFrame, SparkSession, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.forecast_schema import FEATURE_COLS
from pipelines.common.results import _git_sha, write_result


def _eval_slice(df: DataFrame, target_col: str, pred_col: str, cong_th: float) -> Dict[str, Any]:
    err = F.col(pred_col) - F.col(target_col)
    err_kmh = err * F.col("v_ff_kmh")
    y_true = F.col(target_col) < F.lit(cong_th)
    y_pred = F.col(pred_col) < F.lit(cong_th)

    row = df.agg(
        F.count("*").alias("n"),
        F.avg(F.abs(err)).alias("mae_r"),
        F.sqrt(F.avg(err * err)).alias("rmse_r"),
        F.avg(F.abs(err_kmh)).alias("mae_kmh"),
        F.sqrt(F.avg(err_kmh * err_kmh)).alias("rmse_kmh"),
        F.sum(F.when(y_true & y_pred, 1).otherwise(0)).alias("tp"),
        F.sum(F.when((~y_true) & y_pred, 1).otherwise(0)).alias("fp"),
        F.sum(F.when(y_true & (~y_pred), 1).otherwise(0)).alias("fn"),
    ).collect()[0]

    n = int(row["n"])
    if n == 0:
        return {"n": 0, "mae_r": None, "rmse_r": None, "mae_kmh": None, "rmse_kmh": None, "precision": None, "recall": None, "f1": None}
    tp, fp, fn = int(row["tp"]), int(row["fp"]), int(row["fn"])
    prec = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    rec = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2.0 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
    return {
        "n": n,
        "mae_r": round(float(row["mae_r"]), 4),
        "rmse_r": round(float(row["rmse_r"]), 4),
        "mae_kmh": round(float(row["mae_kmh"]), 4),
        "rmse_kmh": round(float(row["rmse_kmh"]), 4),
        "precision": round(prec, 4),
        "recall": round(rec, 4),
        "f1": round(f1, 4),
        "tp": tp,
        "fp": fp,
        "fn": fn,
    }


def _eval_all_models_on_slice(df: DataFrame, target_col: str, cong_th: float) -> Dict[str, Any]:
    return {
        "historical": _eval_slice(df, target_col, "pred_hist", cong_th),
        "persistence": _eval_slice(df, target_col, "pred_pers", cong_th),
        "linear_regression": _eval_slice(df, target_col, "pred_lr", cong_th),
        "gbt": _eval_slice(df, target_col, "pred_gbt", cong_th),
    }


def main() -> None:
    t0 = time.time()
    run_git_sha = _git_sha()
    cfg = load_config()

    feat_dir = REPO_ROOT / cfg["paths"]["lake_features"]
    models_dir = REPO_ROOT / cfg["paths"]["models_dir"]
    rq2_dir = REPO_ROOT / cfg["paths"]["results_dir"] / "rq2"
    models_dir.mkdir(parents=True, exist_ok=True)
    rq2_dir.mkdir(parents=True, exist_ok=True)

    cong_th = float(cfg["thresholds"]["moderate_min"])
    splits = cfg["splits"]

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S6.3-RQ2-Forecast")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    print(f"[S6.3] Loading feature table from {feat_dir}...")
    df_all = spark.read.parquet(str(feat_dir))
    rows_in = int(df_all.count())

    assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features", handleInvalid="skip")
    df_vec = assembler.transform(df_all).cache()

    horizons_cfg = [
        ("h1_15m", "target_r_h1", "target_valid_h1"),
        ("h2_30m", "target_r_h2", "target_valid_h2"),
    ]

    metrics_out: Dict[str, Any] = {}
    fi_out: Dict[str, Any] = {}
    sample_written = False

    for h_tag, t_col, v_col in horizons_cfg:
        print(f"\n[S6.3] === Horizon {h_tag} ({t_col}) ===")
        h_df = df_vec.filter(F.col(v_col))
        tr_df = h_df.filter(F.col("split") == F.lit("train")).cache()
        val_df = h_df.filter(F.col("split") == F.lit("val")).cache()
        tr_val_df = h_df.filter(F.col("split").isin(["train", "val"])).cache()
        te_df = h_df.filter(F.col("split") == F.lit("test")).cache()

        print(f"  Rows: train={tr_df.count():,} | val={val_df.count():,} | test={te_df.count():,}")

        # 1. Tune LinearRegression on val
        best_lr_reg, best_lr_mae = 0.01, float("inf")
        lr_val_grid = {}
        for reg in [0.001, 0.01, 0.1]:
            lr_m = LinearRegression(featuresCol="features", labelCol=t_col, regParam=reg, maxIter=50).fit(tr_df)
            v_pred = lr_m.transform(val_df).withColumnRenamed("prediction", "pred_lr")
            v_mae = _eval_slice(v_pred, t_col, "pred_lr", cong_th)["mae_r"]
            lr_val_grid[str(reg)] = v_mae
            if v_mae < best_lr_mae:
                best_lr_mae, best_lr_reg = v_mae, reg
        print(f"  LR tuning (val MAE_r): {lr_val_grid} -> best regParam={best_lr_reg}")

        # 2. Tune GBTRegressor on val
        best_gbt_cfg, best_gbt_mae = (5, 40), float("inf")
        gbt_val_grid = {}
        for depth, iters in [(4, 30), (6, 40)]:
            gbt_m = GBTRegressor(
                featuresCol="features", labelCol=t_col, maxDepth=depth, maxIter=iters, stepSize=0.1, seed=42
            ).fit(tr_df)
            v_pred = gbt_m.transform(val_df).withColumnRenamed("prediction", "pred_gbt")
            v_mae = _eval_slice(v_pred, t_col, "pred_gbt", cong_th)["mae_r"]
            gbt_val_grid[f"d{depth}_i{iters}"] = v_mae
            if v_mae < best_gbt_mae:
                best_gbt_mae, best_gbt_cfg = v_mae, (depth, iters)
        print(f"  GBT tuning (val MAE_r): {gbt_val_grid} -> best={best_gbt_cfg}")

        # 3. Refit final LR & GBT on train + val, save models
        final_lr = LinearRegression(featuresCol="features", labelCol=t_col, regParam=best_lr_reg, maxIter=50).fit(tr_val_df)
        final_gbt = GBTRegressor(
            featuresCol="features", labelCol=t_col, maxDepth=best_gbt_cfg[0], maxIter=best_gbt_cfg[1], stepSize=0.1, seed=42
        ).fit(tr_val_df)

        final_lr.write().overwrite().save(str(models_dir / f"rq2_lr_{h_tag}"))
        final_gbt.write().overwrite().save(str(models_dir / f"rq2_gbt_{h_tag}"))

        # Feature importance from GBT
        imps = [float(x) for x in final_gbt.featureImportances.toArray()]
        fi_ranked = sorted(
            [{"feature": f, "importance": round(v, 6)} for f, v in zip(FEATURE_COLS, imps)],
            key=lambda x: -x["importance"],
        )
        fi_out[h_tag] = fi_ranked

        # 4. Predict on TEST with all 4 models
        te_pred = (
            final_gbt.transform(
                final_lr.transform(te_df).withColumnRenamed("prediction", "pred_lr")
            )
            .withColumnRenamed("prediction", "pred_gbt")
            .withColumn("pred_hist", F.col("hist_r_t"))
            .withColumn("pred_pers", F.col("r_t"))
            .cache()
        )

        # Save sample predictions for h1_15m
        if not sample_written and h_tag == "h1_15m":
            sample_df = (
                te_pred.select(
                    "cell_id", "date_vn", "slot_15m", "hour_vn", "zone", "is_diversion_regime",
                    "test_stratum", "v_ff_kmh", "r_t", "n_buses_t", "hist_r_t",
                    F.col(t_col).alias("target_r"), "pred_hist", "pred_pers", "pred_lr", "pred_gbt",
                )
                .orderBy("date_vn", "slot_15m", "cell_id")
                .limit(20000)
            )
            sample_df.write.mode("overwrite").parquet(str(rq2_dir / "predictions_sample.parquet"))
            sample_written = True

        overall = _eval_all_models_on_slice(te_pred, t_col, cong_th)

        # By test_stratum
        by_stratum = {}
        for st in ["test_normal", "test_event", "test_holiday", "test_event_and_holiday"]:
            by_stratum[st] = _eval_all_models_on_slice(te_pred.filter(F.col("test_stratum") == F.lit(st)), t_col, cong_th)

        # By confidence (n_buses_t)
        by_conf = {
            "high_n_buses_ge_3": _eval_all_models_on_slice(te_pred.filter(F.col("n_buses_t") >= 3), t_col, cong_th),
            "medium_n_buses_eq_2": _eval_all_models_on_slice(te_pred.filter(F.col("n_buses_t") == 2), t_col, cong_th),
            "low_or_missing_n_buses_le_1": _eval_all_models_on_slice(te_pred.filter(F.col("n_buses_t") <= 1), t_col, cong_th),
        }

        # Onset analysis:
        # (i) candidate non-congested slots (r_t >= 0.6 and r_t_missing == 0) -> onset classification (target < 0.6)
        # (ii) true onset slots only (r_t >= 0.6, r_t_missing == 0, target < 0.6) -> MAE_r & MAE_kmh
        onset_candidates = te_pred.filter((F.col("r_t_missing") == 0) & (F.col("r_t") >= F.lit(cong_th)))
        onset_true_only = onset_candidates.filter(F.col(t_col) < F.lit(cong_th))
        onset_block = {
            "from_non_congested_r_t_ge_0_6_classification": _eval_all_models_on_slice(onset_candidates, t_col, cong_th),
            "true_onset_slots_only_r_t_ge_0_6_target_lt_0_6": _eval_all_models_on_slice(onset_true_only, t_col, cong_th),
        }

        # REVIEW #4 mandatory breakdown: zone (polygon / ring_1km / rest) x diversion_regime (in vs out)
        by_zone_regime = {}
        for z in ["polygon", "ring_1km", "rest"]:
            in_reg = _eval_all_models_on_slice(
                te_pred.filter((F.col("zone") == F.lit(z)) & (F.col("is_diversion_regime") == 1)), t_col, cong_th
            )
            out_reg = _eval_all_models_on_slice(
                te_pred.filter((F.col("zone") == F.lit(z)) & (F.col("is_diversion_regime") == 0)), t_col, cong_th
            )
            by_zone_regime[z] = {
                "in_regime_18_30_apr": in_reg,
                "out_of_regime_01_10_may": out_reg,
                "delta_gbt_mae_r_in_minus_out": round(in_reg["gbt"]["mae_r"] - out_reg["gbt"]["mae_r"], 4)
                if (in_reg["gbt"]["mae_r"] is not None and out_reg["gbt"]["mae_r"] is not None)
                else None,
                "delta_gbt_mae_kmh_in_minus_out": round(in_reg["gbt"]["mae_kmh"] - out_reg["gbt"]["mae_kmh"], 4)
                if (in_reg["gbt"]["mae_kmh"] is not None and out_reg["gbt"]["mae_kmh"] is not None)
                else None,
            }

        # Key deltas: GBT vs Persistence and GBT vs Historical
        gbt_mae = overall["gbt"]["mae_r"]
        pers_mae = overall["persistence"]["mae_r"]
        hist_mae = overall["historical"]["mae_r"]
        improv_vs_pers_pct = round(100.0 * (pers_mae - gbt_mae) / pers_mae, 2) if pers_mae > 0 else None
        improv_vs_hist_pct = round(100.0 * (hist_mae - gbt_mae) / hist_mae, 2) if hist_mae > 0 else None

        print(
            f"  TEST {h_tag}: Hist MAE={hist_mae} | Pers MAE={pers_mae} | LR MAE={overall['linear_regression']['mae_r']} | "
            f"GBT MAE={gbt_mae} (vs Pers: {improv_vs_pers_pct:+.2f}%, F1={overall['gbt']['f1']} | "
            f"onset recall: Pers={onset_block['from_non_congested_r_t_ge_0_6_classification']['persistence']['recall']}, "
            f"GBT={onset_block['from_non_congested_r_t_ge_0_6_classification']['gbt']['recall']})"
        )

        metrics_out[h_tag] = {
            "tuning_val_mae_r": {"lr": lr_val_grid, "best_lr_reg": best_lr_reg, "gbt": gbt_val_grid, "best_gbt": list(best_gbt_cfg)},
            "overall_test": overall,
            "deltas_gbt_vs_baselines_overall": {
                "delta_mae_r_gbt_minus_persistence": round(gbt_mae - pers_mae, 4),
                "pct_mae_improvement_over_persistence": improv_vs_pers_pct,
                "delta_mae_r_gbt_minus_historical": round(gbt_mae - hist_mae, 4),
                "pct_mae_improvement_over_historical": improv_vs_hist_pct,
            },
            "by_test_stratum": by_stratum,
            "by_confidence": by_conf,
            "onset_analysis": onset_block,
            "by_zone_and_diversion_regime": by_zone_regime,
        }

        te_pred.unpersist()
        tr_df.unpersist()
        val_df.unpersist()
        tr_val_df.unpersist()
        te_df.unpersist()

    df_vec.unpersist()
    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    h1_improv = metrics_out["h1_15m"]["deltas_gbt_vs_baselines_overall"]["pct_mae_improvement_over_persistence"]
    sanity_gate_pass = (h1_improv is not None) and (h1_improv <= 40.0)

    write_result(
        "feature_importance.json",
        {"feature_cols": FEATURE_COLS, "gbt_feature_importance": fi_out},
        script="pipelines/batch/09_rq2_forecast.py",
        input_ref=cfg["paths"]["lake_features"],
        date_range=[splits["train_start"], splits["test_end"]],
        filters="GBTRegressor trained on train+val",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
        subdir="rq2",
        git_sha=run_git_sha,
    )
    write_result(
        "metrics.json",
        {
            "horizons": metrics_out,
            "sanity_gate_gbt_improv_vs_persistence_h1_le_40pct": {
                "h1_pct_improvement": h1_improv,
                "threshold_max_pct": 40.0,
                "pass": sanity_gate_pass,
            },
            "total_runtime_s": total_runtime_s,
        },
        script="pipelines/batch/09_rq2_forecast.py",
        input_ref=cfg["paths"]["lake_features"],
        date_range=[splits["train_start"], splits["test_end"]],
        filters="chronological split train/val/test; models refit on train+val, evaluated on test",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
        subdir="rq2",
        git_sha=run_git_sha,
    )
    print(f"\n[S6.3] DONE in {total_runtime_s}s | sanity_gate_pass={sanity_gate_pass} (h1_improv={h1_improv}%)")


if __name__ == "__main__":
    main()
