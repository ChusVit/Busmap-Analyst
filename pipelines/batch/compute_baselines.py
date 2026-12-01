"""
PySpark Batch Layer: Computes Free-Flow Speed (P85 during 05:00-06:30 weekdays)
and Historical Speed Profiles (cell_id x day_of_week x time_slot_15m)
as both the Congestion Normalization baseline (RQ1) and Historical Baseline (RQ2).
"""
import argparse
from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser(description="Compute Free-Flow & Historical Profiles")
    parser.add_argument("--input", required=True, help="Cleaned Parquet lake path")
    parser.add_argument("--output", required=True, help="Output directory for profiles")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("HCMC-Compute-Baselines").getOrCreate()
    df = spark.read.parquet(args.input).filter(~F.col("is_dwell"))

    # 1. Free-Flow Speed per cell: 85th percentile during 05:00-06:30 on weekdays
    free_flow = (
        df.filter((F.col("hour_vn").isin([5, 6])) & (~F.col("day_of_week").isin([1, 7])))
        .groupBy("cell_id")
        .agg(
            F.expr("percentile_approx(speed_kmh, 0.85)").alias("free_flow_speed"),
            F.count("*").alias("ff_samples"),
        )
        .filter(F.col("ff_samples") >= 20)
    )
    free_flow.write.mode("overwrite").parquet(f"{args.output}/free_flow_speeds")

    # 2. Historical Profile per (cell_id, day_of_week, time_slot_15m)
    hist_profiles = (
        df.groupBy("cell_id", "day_of_week", "time_slot_15m")
        .agg(
            F.avg("speed_kmh").alias("hist_avg_speed"),
            F.expr("percentile_approx(speed_kmh, 0.50)").alias("hist_p50_speed"),
            F.countDistinct("vehicle").alias("avg_unique_buses"),
            F.count("*").alias("sample_count"),
        )
    )
    hist_profiles.write.mode("overwrite").parquet(f"{args.output}/historical_profiles")

    print(f"[Baselines] Saved free-flow speeds & historical profiles to {args.output}")
    spark.stop()


if __name__ == "__main__":
    main()
