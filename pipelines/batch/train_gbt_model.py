"""
PySpark MLlib Training Pipeline: Short-Term Traffic Forecasting (+15m & +30m).
Follows Milestone 1 Evaluation Protocol:
  * Chronological Train/Test split (no temporal data leakage)
  * Features: lag speeds (t, t-15m, t-30m), velocity delta, temporal harmonics,
              free-flow speed, historical profile average, active bus count, weather
  * Models: GBTRegressor (Spark MLlib) benchmarked strictly against:
      1. Same-Hour Historical Average Baseline
      2. Persistence (Last-Value) Baseline
"""
import argparse
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession, Window, functions as F


def build_feature_table(spark: SparkSession, lake_path: str, baselines_path: str):
    df = spark.read.parquet(lake_path).filter(~F.col("is_dwell"))
    free_flow = spark.read.parquet(f"{baselines_path}/free_flow_speeds")
    hist = spark.read.parquet(f"{baselines_path}/historical_profiles")

    # Aggregate into 15-minute buckets per cell
    agg = (
        df.groupBy("cell_id", "date_vn", "day_of_week", "hour_vn", "time_slot_15m")
        .agg(
            F.avg("speed_kmh").alias("speed_t"),
            F.countDistinct("vehicle").alias("active_buses"),
        )
        .join(free_flow, on="cell_id", how="inner")
        .join(hist, on=["cell_id", "day_of_week", "time_slot_15m"], how="left")
        .withColumn("hist_avg_speed", F.coalesce(F.col("hist_avg_speed"), F.col("free_flow_speed") * 0.75))
    )

    # Chronological lag & lead features per cell
    w = Window.partitionBy("cell_id").orderBy("date_vn", "time_slot_15m")
    feat_df = (
        agg.withColumn("speed_t_minus_15m", F.lag("speed_t", 1).over(w))
        .withColumn("speed_t_minus_30m", F.lag("speed_t", 2).over(w))
        .withColumn("speed_delta", F.col("speed_t") - F.coalesce(F.col("speed_t_minus_15m"), F.col("speed_t")))
        .withColumn("target_speed_plus_15m", F.lead("speed_t", 1).over(w))
        .withColumn("target_speed_plus_30m", F.lead("speed_t", 2).over(w))
        .withColumn("is_weekend", F.when(F.col("day_of_week").isin([1, 7]), 1.0).otherwise(0.0))
        .na.drop(subset=["speed_t_minus_15m", "speed_t_minus_30m", "target_speed_plus_15m", "target_speed_plus_30m"])
    )
    return feat_df


def train_and_evaluate(feat_df, target_col: str, model_out: str):
    # Chronological split: Train <= 2025-04-28, Test > 2025-04-28 (includes holiday & post-parade)
    train_df = feat_df.filter(F.col("date_vn") <= F.lit("2025-04-28"))
    test_df = feat_df.filter(F.col("date_vn") > F.lit("2025-04-28"))

    feature_cols = [
        "speed_t",
        "speed_t_minus_15m",
        "speed_t_minus_30m",
        "speed_delta",
        "free_flow_speed",
        "hist_avg_speed",
        "active_buses",
        "hour_vn",
        "day_of_week",
        "is_weekend",
    ]

    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
    gbt = GBTRegressor(
        featuresCol="features",
        labelCol=target_col,
        maxIter=60,
        maxDepth=6,
        stepSize=0.08,
        seed=42,
    )
    pipeline = Pipeline(stages=[assembler, gbt])
    model = pipeline.fit(train_df)
    preds = model.transform(test_df)

    mae_eval = RegressionEvaluator(labelCol=target_col, metricName="mae")
    rmse_eval = RegressionEvaluator(labelCol=target_col, metricName="rmse")

    gbt_mae = mae_eval.setPredictionCol("prediction").evaluate(preds)
    gbt_rmse = rmse_eval.setPredictionCol("prediction").evaluate(preds)
    hist_mae = mae_eval.setPredictionCol("hist_avg_speed").evaluate(preds)
    pers_mae = mae_eval.setPredictionCol("speed_t").evaluate(preds)

    print(f"\n=== Evaluation ({target_col}) ===")
    print(f"  Historical Baseline MAE : {hist_mae:.3f} km/h")
    print(f"  Persistence Baseline MAE: {pers_mae:.3f} km/h")
    print(f"  Spark MLlib GBT MAE     : {gbt_mae:.3f} km/h (RMSE: {gbt_rmse:.3f})")

    model.write().overwrite().save(model_out)
    print(f"  Saved model -> {model_out}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Train Spark MLlib GBT Traffic Forecaster")
    parser.add_argument("--lake", required=True)
    parser.add_argument("--baselines", required=True)
    parser.add_argument("--models-dir", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("HCMC-Train-GBT-Forecast").getOrCreate()
    feat_df = build_feature_table(spark, args.lake, args.baselines).cache()

    train_and_evaluate(feat_df, "target_speed_plus_15m", f"{args.models_dir}/gbt_15m")
    train_and_evaluate(feat_df, "target_speed_plus_30m", f"{args.models_dir}/gbt_30m")
    spark.stop()


if __name__ == "__main__":
    main()
