"""
S6.3b — RQ2 Short-Term Congestion Forecasting (+15m & +30m) (`pipelines/batch/09_rq2_forecast.py`).

Updates per REVIEW #5:
  - Horizon-specific features (`feature_cols_for_horizon`): includes target-slot `hist_r_h1`/`hist_r_h2`
    (LODO on train) and drops zero-signal `is_event`.
  - Baseline `historical` uses target-slot `hist_r_h{1,2}` (with `historical_slot_t_ref` retained for reference).
  - Tunes classification threshold `tau` on VAL to maximize F1 for EVERY model; reports BOTH `tau=0.6`
    and `tau_val_opt`, plus congested `base_rate_pct`.
  - Onset true-only slice reports ONLY `n`, `mae_r`, `mae_kmh`, `recall` (no trivial precision).
  - Expanded GBT tuning grid: `(4, 30), (6, 40), (6, 80), (8, 60)`.
  - Zone x Diversion Regime splits `in_regime_parade` vs `in_regime_non_parade` vs `out_of_regime_05_10_may`
    (excluding holiday 01-04/05 from out-of-regime baseline).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressionModel, GBTRegressor, LinearRegression, LinearRegressionModel
from pyspark.sql import DataFrame, SparkSession, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.forecast_schema import feature_cols_for_horizon
from pipelines.common.results import _git_sha, write_result

TAU_GRID = [0.50, 0.55, 0.58, 0.60, 0.62, 0.64, 0.66, 0.68, 0.70, 0.72, 0.75]


def _tune_tau_on_val(df: DataFrame, target_col: str, pred_col: str, cong_th: float) -> float:
    """Finds tau in TAU_GRID maximizing F1 on val in a single Spark agg pass."""
    y_true = F.col(target_col) < F.lit(cong_th)
    exprs = []
    for idx, tau in enumerate(TAU_GRID):
        yp = F.col(pred_col) < F.lit(tau)
        exprs.append(F.sum(F.when(y_true & yp, 1).otherwise(0)).alias(f"tp_{idx}"))
        exprs.append(F.sum(F.when((~y_true) & yp, 1).otherwise(0)).alias(f"fp_{idx}"))
        exprs.append(F.sum(F.when(y_true & (~yp), 1).otherwise(0)).alias(f"fn_{idx}"))
    row = df.agg(*exprs).collect()[0]
    best_tau, best_f1 = cong_th, -1.0
    for idx, tau in enumerate(TAU_GRID):
        tp, fp, fn = int(row[f"tp_{idx}"]), int(row[f"fp_{idx}"]), int(row[f"fn_{idx}"])
        p = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        r = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1 = (2.0 * p * r / (p + r)) if (p + r) > 0 else 0.0
        if f1 > best_f1:
            best_f1, best_tau = f1, tau
    return best_tau


def _eval_slice(
    df: DataFrame,
    target_col: str,
    pred_col: str,
    cong_th: float,
    tau_opt: float,
    onset_true_only: bool = False,
) -> Dict[str, Any]:
    err = F.col(pred_col) - F.col(target_col)
    err_kmh = err * F.col("v_ff_kmh")
    y_true = F.col(target_col) < F.lit(cong_th)
    yp_06 = F.col(pred_col) < F.lit(cong_th)
    yp_opt = F.col(pred_col) < F.lit(tau_opt)

    row = df.agg(
        F.count("*").alias("n"),
        F.sum(F.when(y_true, 1).otherwise(0)).alias("n_pos"),
        F.avg(F.abs(err)).alias("mae_r"),
        F.sqrt(F.avg(err * err)).alias("rmse_r"),
        F.avg(F.abs(err_kmh)).alias("mae_kmh"),
        F.sqrt(F.avg(err_kmh * err_kmh)).alias("rmse_kmh"),
        F.sum(F.when(y_true & yp_06, 1).otherwise(0)).alias("tp_06"),
        F.sum(F.when((~y_true) & yp_06, 1).otherwise(0)).alias("fp_06"),
        F.sum(F.when(y_true & (~yp_06), 1).otherwise(0)).alias("fn_06"),
        F.sum(F.when(y_true & yp_opt, 1).otherwise(0)).alias("tp_opt"),
        F.sum(F.when((~y_true) & yp_opt, 1).otherwise(0)).alias("fp_opt"),
        F.sum(F.when(y_true & (~yp_opt), 1).otherwise(0)).alias("fn_opt"),
    ).collect()[0]

    n = int(row["n"])
    if n == 0:
        return {"n": 0, "mae_r": None, "rmse_r": None, "mae_kmh": None, "rmse_kmh": None}

    n_pos = int(row["n_pos"])
    out: Dict[str, Any] = {
        "n": n,
        "base_rate_congested_pct": round(100.0 * n_pos / n, 2),
        "mae_r": round(float(row["mae_r"]), 4),
        "rmse_r": round(float(row["rmse_r"]), 4),
        "mae_kmh": round(float(row["mae_kmh"]), 4),
        "rmse_kmh": round(float(row["rmse_kmh"]), 4),
    }

    def _cls(tp: int, fp: int, fn: int) -> Dict[str, Any]:
        p = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        r = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1 = (2.0 * p * r / (p + r)) if (p + r) > 0 else 0.0
        return {"precision": round(p, 4), "recall": round(r, 4), "f1": round(f1, 4)}

    tp06, fp06, fn06 = int(row["tp_06"]), int(row["fp_06"]), int(row["fn_06"])
    tpo, fpo, fno = int(row["tp_opt"]), int(row["fp_opt"]), int(row["fn_opt"])
    if onset_true_only:
        # On true-onset-only slice, precision is trivially 1.0 -> report recall and MAE only
        out["recall_tau_0_6"] = round(tp06 / n, 4)
        out["tau_opt"] = tau_opt
        out["recall_tau_opt"] = round(tpo / n, 4)
    else:
        out["cls_tau_0_6"] = _cls(tp06, fp06, fn06)
        out["tau_opt"] = tau_opt
        out["cls_tau_opt"] = _cls(tpo, fpo, fno)
    return out


def _eval_all_models(
    df: DataFrame,
    target_col: str,
    cong_th: float,
    taus: Dict[str, float],
    onset_true_only: bool = False,
) -> Dict[str, Any]:
    return {
        "historical": _eval_slice(df, target_col, "pred_hist", cong_th, taus["historical"], onset_true_only),
        "historical_slot_t_ref": _eval_slice(df, target_col, "pred_hist_t", cong_th, taus["historical_slot_t_ref"], onset_true_only),
        "persistence": _eval_slice(df, target_col, "pred_pers", cong_th, taus["persistence"], onset_true_only),
        "linear_regression": _eval_slice(df, target_col, "pred_lr", cong_th, taus["linear_regression"], onset_true_only),
        "gbt": _eval_slice(df, target_col, "pred_gbt", cong_th, taus["gbt"], onset_true_only),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--reuse-models", action="store_true", help="Load saved train+val models & val tuning metadata")
    args = parser.parse_args()

    t0 = time.time()
    run_git_sha = _git_sha()
    cfg = load_config()

    feat_dir = REPO_ROOT / cfg["paths"]["lake_features"]
    models_dir = REPO_ROOT / cfg["paths"]["models_dir"]
    rq2_dir = REPO_ROOT / cfg["paths"]["results_dir"] / "rq2"
    models_dir.mkdir(parents=True, exist_ok=True)
    rq2_dir.mkdir(parents=True, exist_ok=True)

    prev_metrics = None
    if args.reuse_models and (rq2_dir / "metrics.json").exists():
        prev_metrics = json.loads((rq2_dir / "metrics.json").read_text(encoding="utf-8"))["data"]["horizons"]

    cong_th = float(cfg["thresholds"]["moderate_min"])
    splits = cfg["splits"]

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S6.3b-RQ2-Forecast")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    print(f"[S6.3b] Loading feature table from {feat_dir}...")
    df_all = spark.read.parquet(str(feat_dir)).cache()
    rows_in = int(df_all.count())

    horizons_cfg = [
        ("h1_15m", "target_r_h1", "target_valid_h1", "hist_r_h1"),
        ("h2_30m", "target_r_h2", "target_valid_h2", "hist_r_h2"),
    ]

    metrics_out: Dict[str, Any] = {}
    fi_out: Dict[str, Any] = {}
    sample_written = False

    for h_tag, t_col, v_col, hist_target_col in horizons_cfg:
        f_cols = feature_cols_for_horizon(h_tag)
        print(f"\n[S6.3b] === Horizon {h_tag} ({t_col}, features={len(f_cols)}) ===")
        assembler = VectorAssembler(inputCols=f_cols, outputCol="features", handleInvalid="skip")
        h_df = assembler.transform(df_all.filter(F.col(v_col)))

        tr_df = h_df.filter(F.col("split") == F.lit("train")).cache()
        val_df = h_df.filter(F.col("split") == F.lit("val")).cache()
        tr_val_df = h_df.filter(F.col("split").isin(["train", "val"])).cache()
        te_df = h_df.filter(F.col("split") == F.lit("test")).cache()
        print(f"  Rows: train={tr_df.count():,} | val={val_df.count():,} | test={te_df.count():,}")

        if args.reuse_models and prev_metrics and h_tag in prev_metrics:
            pm = prev_metrics[h_tag]
            lr_val_grid = pm["tuning_val_mae_r"]["lr"]
            best_lr_reg = pm["tuning_val_mae_r"]["best_lr_reg"]
            gbt_val_grid = pm["tuning_val_mae_r"]["gbt"]
            best_gbt_cfg = tuple(pm["tuning_val_mae_r"]["best_gbt"])
            taus = pm["tuned_val_thresholds_max_f1"]
            final_lr = LinearRegressionModel.load(str(models_dir / f"rq2_lr_{h_tag}"))
            final_gbt = GBTRegressionModel.load(str(models_dir / f"rq2_gbt_{h_tag}"))
            print(f"  Reused saved models & val thresholds: {taus}")
        else:
            # 1. Tune LR on val
            best_lr_reg, best_lr_mae, best_lr_val_m = 0.01, float("inf"), None
            lr_val_grid = {}
            for reg in [0.001, 0.01, 0.1]:
                m = LinearRegression(featuresCol="features", labelCol=t_col, regParam=reg, maxIter=50).fit(tr_df)
                vp = m.transform(val_df).withColumnRenamed("prediction", "pred_lr")
                v_mae = _eval_slice(vp, t_col, "pred_lr", cong_th, cong_th)["mae_r"]
                lr_val_grid[str(reg)] = v_mae
                if v_mae < best_lr_mae:
                    best_lr_mae, best_lr_reg, best_lr_val_m = v_mae, reg, m
            print(f"  LR tuning (val MAE_r): {lr_val_grid} -> best regParam={best_lr_reg}")

            # 2. Expanded GBT tuning grid on val: (4,30), (6,40), (6,80), (8,60)
            best_gbt_cfg, best_gbt_mae, best_gbt_val_m = (6, 40), float("inf"), None
            gbt_val_grid = {}
            for depth, iters in [(4, 30), (6, 40), (6, 80), (8, 60)]:
                m = GBTRegressor(
                    featuresCol="features", labelCol=t_col, maxDepth=depth, maxIter=iters, stepSize=0.1, seed=42
                ).fit(tr_df)
                vp = m.transform(val_df).withColumnRenamed("prediction", "pred_gbt")
                v_mae = _eval_slice(vp, t_col, "pred_gbt", cong_th, cong_th)["mae_r"]
                gbt_val_grid[f"d{depth}_i{iters}"] = v_mae
                if v_mae < best_gbt_mae:
                    best_gbt_mae, best_gbt_cfg, best_gbt_val_m = v_mae, (depth, iters), m
            print(f"  GBT tuning (val MAE_r): {gbt_val_grid} -> best={best_gbt_cfg}")

            # 3. Tune decision threshold tau on VAL for EVERY model (to maximize F1)
            val_scored = (
                best_gbt_val_m.transform(
                    best_lr_val_m.transform(val_df).withColumnRenamed("prediction", "pred_lr")
                )
                .withColumnRenamed("prediction", "pred_gbt")
                .withColumn("pred_hist", F.col(hist_target_col))
                .withColumn("pred_hist_t", F.col("hist_r_t"))
                .withColumn("pred_pers", F.col("r_t"))
                .cache()
            )
            taus = {
                "historical": _tune_tau_on_val(val_scored, t_col, "pred_hist", cong_th),
                "historical_slot_t_ref": _tune_tau_on_val(val_scored, t_col, "pred_hist_t", cong_th),
                "persistence": _tune_tau_on_val(val_scored, t_col, "pred_pers", cong_th),
                "linear_regression": _tune_tau_on_val(val_scored, t_col, "pred_lr", cong_th),
                "gbt": _tune_tau_on_val(val_scored, t_col, "pred_gbt", cong_th),
            }
            val_scored.unpersist()
            print(f"  Tuned val decision thresholds (max F1): {taus}")

            # 4. Refit final LR & GBT on train + val, save models
            final_lr = LinearRegression(featuresCol="features", labelCol=t_col, regParam=best_lr_reg, maxIter=50).fit(tr_val_df)
            final_gbt = GBTRegressor(
                featuresCol="features", labelCol=t_col, maxDepth=best_gbt_cfg[0], maxIter=best_gbt_cfg[1], stepSize=0.1, seed=42
            ).fit(tr_val_df)
            final_lr.write().overwrite().save(str(models_dir / f"rq2_lr_{h_tag}"))
            final_gbt.write().overwrite().save(str(models_dir / f"rq2_gbt_{h_tag}"))

        imps = [float(x) for x in final_gbt.featureImportances.toArray()]
        fi_out[h_tag] = sorted(
            [{"feature": f, "importance": round(v, 6)} for f, v in zip(f_cols, imps)],
            key=lambda x: -x["importance"],
        )

        # 5. Evaluate on TEST
        te_pred = (
            final_gbt.transform(
                final_lr.transform(te_df).withColumnRenamed("prediction", "pred_lr")
            )
            .withColumnRenamed("prediction", "pred_gbt")
            .withColumn("pred_hist", F.col(hist_target_col))
            .withColumn("pred_hist_t", F.col("hist_r_t"))
            .withColumn("pred_pers", F.col("r_t"))
            .cache()
        )

        if not sample_written and h_tag == "h1_15m":
            (
                te_pred.select(
                    "cell_id", "date_vn", "slot_15m", "hour_vn", "zone", "is_diversion_regime",
                    "test_stratum", "v_ff_kmh", "r_t", "n_buses_t", "hist_r_t", hist_target_col,
                    F.col(t_col).alias("target_r"), "pred_hist", "pred_pers", "pred_lr", "pred_gbt",
                )
                .orderBy("date_vn", "slot_15m", "cell_id")
                .limit(20000)
                .write.mode("overwrite")
                .parquet(str(rq2_dir / "predictions_sample.parquet"))
            )
            sample_written = True

        overall = _eval_all_models(te_pred, t_col, cong_th, taus)

        by_stratum = {
            st: _eval_all_models(te_pred.filter(F.col("test_stratum") == F.lit(st)), t_col, cong_th, taus)
            for st in ["test_normal", "test_event", "test_holiday", "test_event_and_holiday"]
        }

        by_conf = {
            "high_n_buses_ge_3": _eval_all_models(te_pred.filter(F.col("n_buses_t") >= 3), t_col, cong_th, taus),
            "medium_n_buses_eq_2": _eval_all_models(te_pred.filter(F.col("n_buses_t") == 2), t_col, cong_th, taus),
            "low_or_missing_n_buses_le_1": _eval_all_models(te_pred.filter(F.col("n_buses_t") <= 1), t_col, cong_th, taus),
        }

        onset_candidates = te_pred.filter((F.col("r_t_missing") == 0) & (F.col("r_t") >= F.lit(cong_th)))
        onset_true_only = onset_candidates.filter(F.col(t_col) < F.lit(cong_th))
        onset_block = {
            "from_non_congested_r_t_ge_0_6_classification": _eval_all_models(onset_candidates, t_col, cong_th, taus, onset_true_only=False),
            "true_onset_slots_only_recall_and_mae": _eval_all_models(onset_true_only, t_col, cong_th, taus, onset_true_only=True),
        }

        # REVIEW #5 Zone x Diversion Regime:
        #   - in_regime_parade (18, 22, 25, 27, 30/04)
        #   - in_regime_non_parade (19-21, 23-24, 26, 28-29/04)
        #   - out_of_regime_05_10_may (05-10/05 only; excludes holiday 01-04/05!)
        by_zone_regime = {}
        for z in ["polygon", "ring_1km", "rest"]:
            z_df = te_pred.filter(F.col("zone") == F.lit(z))
            in_par = _eval_all_models(z_df.filter((F.col("is_diversion_regime") == 1) & (F.col("is_event") == 1)), t_col, cong_th, taus)
            in_non = _eval_all_models(z_df.filter((F.col("is_diversion_regime") == 1) & (F.col("is_event") == 0)), t_col, cong_th, taus)
            out_may = _eval_all_models(z_df.filter(F.col("date_vn") >= F.lit("2025-05-05")), t_col, cong_th, taus)
            by_zone_regime[z] = {
                "in_regime_parade": in_par,
                "in_regime_non_parade": in_non,
                "out_of_regime_05_10_may": out_may,
                "delta_gbt_mae_r_parade_minus_out": round(in_par["gbt"]["mae_r"] - out_may["gbt"]["mae_r"], 4),
                "delta_gbt_mae_kmh_parade_minus_out": round(in_par["gbt"]["mae_kmh"] - out_may["gbt"]["mae_kmh"], 4),
                "delta_gbt_mae_r_non_parade_minus_out": round(in_non["gbt"]["mae_r"] - out_may["gbt"]["mae_r"], 4),
                "delta_gbt_mae_kmh_non_parade_minus_out": round(in_non["gbt"]["mae_kmh"] - out_may["gbt"]["mae_kmh"], 4),
            }

        # Per-day robustness on TEST (GBT vs Historical target-slot vs Persistence)
        day_rows = (
            te_pred.groupBy("date_vn")
            .agg(
                F.count("*").alias("n"),
                F.avg(F.abs(F.col("pred_gbt") - F.col(t_col))).alias("gbt_mae_r"),
                F.avg(F.abs(F.col("pred_hist") - F.col(t_col))).alias("hist_mae_r"),
                F.avg(F.abs(F.col("pred_pers") - F.col(t_col))).alias("pers_mae_r"),
            )
            .orderBy("date_vn")
            .collect()
        )
        per_day_list = []
        wins_hist, wins_pers = 0, 0
        for r in day_rows:
            gm, hm, pm = round(float(r["gbt_mae_r"]), 4), round(float(r["hist_mae_r"]), 4), round(float(r["pers_mae_r"]), 4)
            wh = gm < hm
            wp = gm < pm
            if wh:
                wins_hist += 1
            if wp:
                wins_pers += 1
            per_day_list.append({
                "date_vn": str(r["date_vn"]),
                "n": int(r["n"]),
                "gbt_mae_r": gm,
                "historical_mae_r": hm,
                "persistence_mae_r": pm,
                "gbt_beats_historical": wh,
                "gbt_beats_persistence": wp,
            })
        per_day_robustness = {
            "n_test_days": len(per_day_list),
            "gbt_beats_historical_days": wins_hist,
            "gbt_beats_persistence_days": wins_pers,
            "by_date": per_day_list,
        }
        print(f"  Per-day robustness ({h_tag}): GBT beats Historical on {wins_hist}/{len(per_day_list)} days, beats Persistence on {wins_pers}/{len(per_day_list)} days")

        gbt_mae = overall["gbt"]["mae_r"]
        pers_mae = overall["persistence"]["mae_r"]
        hist_mae = overall["historical"]["mae_r"]
        hist_t_mae = overall["historical_slot_t_ref"]["mae_r"]
        improv_pers = round(100.0 * (pers_mae - gbt_mae) / pers_mae, 2)
        improv_hist = round(100.0 * (hist_mae - gbt_mae) / hist_mae, 2)

        print(
            f"  TEST {h_tag}: Hist(target)={hist_mae} (slot_t={hist_t_mae}) | Pers={pers_mae} | "
            f"LR={overall['linear_regression']['mae_r']} | GBT={gbt_mae} "
            f"(vs Pers: +{improv_pers}%, vs Hist(target): +{improv_hist}%) | "
            f"F1@0.6: Pers={overall['persistence']['cls_tau_0_6']['f1']}, GBT={overall['gbt']['cls_tau_0_6']['f1']} | "
            f"F1@opt: Hist={overall['historical']['cls_tau_opt']['f1']}, GBT={overall['gbt']['cls_tau_opt']['f1']}"
        )

        metrics_out[h_tag] = {
            "feature_cols": f_cols,
            "tuning_val_mae_r": {"lr": lr_val_grid, "best_lr_reg": best_lr_reg, "gbt": gbt_val_grid, "best_gbt": list(best_gbt_cfg)},
            "tuned_val_thresholds_max_f1": taus,
            "overall_test": overall,
            "deltas_gbt_vs_baselines_overall": {
                "delta_mae_r_gbt_minus_persistence": round(gbt_mae - pers_mae, 4),
                "pct_mae_improvement_over_persistence": improv_pers,
                "delta_mae_r_gbt_minus_historical_target_slot": round(gbt_mae - hist_mae, 4),
                "pct_mae_improvement_over_historical_target_slot": improv_hist,
            },
            "by_test_stratum": by_stratum,
            "by_confidence": by_conf,
            "onset_analysis": onset_block,
            "by_zone_and_diversion_regime": by_zone_regime,
            "per_day_robustness": per_day_robustness,
        }

        for df_c in [te_pred, tr_df, val_df, tr_val_df, te_df]:
            df_c.unpersist()

    df_all.unpersist()
    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    h1_improv = metrics_out["h1_15m"]["deltas_gbt_vs_baselines_overall"]["pct_mae_improvement_over_persistence"]
    sanity_gate_pass = (h1_improv is not None) and (h1_improv <= 40.0)

    write_result(
        "feature_importance.json",
        {
            "omitted_features_note": "is_event omitted from FEATURE_COLS because train+val (2025-03-20..2025-04-17) has 0 parade events.",
            "gbt_feature_importance": fi_out,
        },
        script="pipelines/batch/09_rq2_forecast.py",
        input_ref=cfg["paths"]["lake_features"],
        date_range=[splits["train_start"], splits["test_end"]],
        filters="GBTRegressor trained on train+val (LODO hist on train)",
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
        filters="chronological split train/val/test; LODO hist on train; target-slot Historical baseline; tau tuned on val",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
        subdir="rq2",
        git_sha=run_git_sha,
    )
    print(f"\n[S6.3b] DONE in {total_runtime_s}s | sanity_gate_pass={sanity_gate_pass} (h1_improv={h1_improv}%)")


if __name__ == "__main__":
    main()
