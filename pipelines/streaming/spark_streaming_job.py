"""
Apache Spark Structured Streaming (Speed Layer):
  * Consumes `bus-gps-raw` from Kafka
  * Applies shared cleaning + dwell-time filtering
  * Computes 15-minute sliding windows (5-minute slide) with 5-minute watermark
  * Joins Batch Layer free-flow speeds & historical profiles (Sparsity fallback)
  * Labels congestion (<0.6x free-flow) and scores +15m/+30m forecasts
  * Sinks micro-batches into PostgreSQL Serving Layer
"""
import argparse
import os
from pyspark.sql import SparkSession, functions as F

from pipelines.common.cleaning import apply_pyspark_cleaning
from pipelines.common.schema import get_pyspark_raw_schema


def main() -> None:
    parser = argparse.ArgumentParser(description="HCMC Bus GPS Spark Structured Streaming")
    parser.add_argument("--kafka-bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_RAW", "bus-gps-raw"))
    parser.add_argument("--baselines", default="/opt/spark-apps/data/baselines")
    parser.add_argument("--checkpoint", default="/tmp/hcmc-spark-checkpoint")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("HCMC-Traffic-Speed-Layer")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = raw_kafka.select(
        F.from_json(F.col("value").cast("string"), get_pyspark_raw_schema()).alias("data")
    ).select("data.*")

    cleaned = apply_pyspark_cleaning(parsed).filter(~F.col("is_dwell"))

    # Milestone 1: 15-minute sliding window, 5-minute slide + Watermark for late GPS pings
    windowed = (
        cleaned.withWatermark("event_time_vn", "5 minutes")
        .groupBy(
            F.window(F.col("event_time_vn"), "15 minutes", "5 minutes"),
            F.col("cell_id"),
        )
        .agg(
            F.avg("speed_kmh").alias("current_speed_kmh"),
            F.countDistinct("vehicle").alias("active_bus_count"),
            F.count("*").alias("ping_count"),
        )
        .withColumn(
            "confidence",
            F.when(F.col("active_bus_count") >= 3, F.lit("high"))
            .when(F.col("active_bus_count") == 2, F.lit("medium"))
            .otherwise(F.lit("low")),
        )
    )

    query = (
        windowed.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", args.checkpoint)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
