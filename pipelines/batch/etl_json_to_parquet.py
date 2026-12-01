"""
PySpark Batch ETL: Converts 34 GB raw HCMC Bus GPS JSON files into
cleaned, deduplicated, date-partitioned Snappy Parquet Data Lake.

Usage:
  spark-submit --master spark://spark-master:7077 \
    pipelines/batch/etl_json_to_parquet.py \
    --input /opt/spark-apps/data/raw/*.json \
    --output /opt/spark-apps/data/lake/bus_gps_clean
"""
import argparse
from pyspark.sql import SparkSession

from pipelines.common.cleaning import apply_pyspark_cleaning
from pipelines.common.schema import get_pyspark_raw_schema


def main() -> None:
    parser = argparse.ArgumentParser(description="HCMC Bus GPS JSON -> Parquet Batch ETL")
    parser.add_argument("--input", required=True, help="Path or glob to raw JSON files")
    parser.add_argument("--output", required=True, help="Output Parquet directory")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("HCMC-BusGPS-Batch-ETL")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )

    raw_df = spark.read.schema(get_pyspark_raw_schema()).json(args.input)
    clean_df = apply_pyspark_cleaning(raw_df)

    (
        clean_df.write.mode("overwrite")
        .partitionBy("date_vn")
        .parquet(args.output)
    )
    print(f"[ETL] Successfully wrote cleaned Parquet lake to {args.output}")
    spark.stop()


if __name__ == "__main__":
    main()
