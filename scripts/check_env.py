"""
S0.2 Gate Verification Script:
Verifies Java (JDK 17), Python 3.11, and PySpark local mode (`local[8]`, 10g driver memory)
by reading the synthetic test fixture JSONL and printing record count & runtime versions.
"""
import os
import platform
import subprocess
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def main() -> None:
    print(f"Python version : {platform.python_version()} ({sys.executable})")
    print(f"JAVA_HOME      : {os.environ.get('JAVA_HOME', '<unset>')}")
    java_ver = subprocess.check_output(["java", "-version"], stderr=subprocess.STDOUT, text=True)
    print(f"Java version   :\n{java_ver.strip()}")

    repo_root = Path(__file__).resolve().parents[1]
    sample_candidates = [
        repo_root / "tests" / "fixtures" / "hcmc_bus_gps_synthetic.jsonl",
        repo_root / "data" / "sample" / "hcmc_bus_gps_sample.jsonl",
    ]
    sample_path = next((p for p in sample_candidates if p.exists()), None)
    if sample_path is None:
        raise FileNotFoundError("No sample/fixture JSONL found for Spark verification.")

    spark = (
        SparkSession.builder.appName("CO5135-EnvCheck")
        .master("local[8]")
        .config("spark.driver.memory", "10g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    print(f"Spark version  : {spark.version}")

    df = spark.read.json(str(sample_path))
    row_count = df.count()
    print(f"Fixture file   : {sample_path.relative_to(repo_root)}")
    print(f"Row count      : {row_count}")
    print(f"Columns        : {df.columns}")
    assert row_count > 0, "Expected non-zero row count from fixture file."

    spark.stop()
    print("S0.2 ENV CHECK: PASS")


if __name__ == "__main__":
    main()
