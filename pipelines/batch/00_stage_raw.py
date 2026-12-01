"""
S1.0 — Lossless Staging Parquet (`pipelines/batch/00_stage_raw.py`).

Converts all 517 raw JSON array shards (`data/raw/archive/part*/part*/sub_raw_*.json`)
into lossless Snappy Parquet files under `data/lake/staging/` (one Parquet file per shard,
with resume support).
- Flattens `msgBusWayPoint` while preserving ALL nulls (NO coalescing, NO cleaning, NO dedup).
- Adds `shard_id` and `msgType`.
- Independently counts JSON array elements in Python per shard, then verifies total row count
  via PySpark (`spark.read.parquet`).
- Writes `results/01_staging_counts.json` with `_meta` provenance block.
"""
from __future__ import annotations

import glob
import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import write_result

STAGING_SCHEMA = pa.schema([
    ("shard_id", pa.string()),
    ("msgType", pa.string()),
    ("vehicle", pa.string()),
    ("driver", pa.string()),
    ("speed", pa.float64()),
    ("datetime", pa.int64()),
    ("x", pa.float64()),
    ("y", pa.float64()),
    ("heading", pa.float64()),
    ("ignition", pa.bool_()),
    ("aircon", pa.bool_()),
    ("door_up", pa.bool_()),
    ("door_down", pa.bool_()),
    ("sos", pa.bool_()),
    ("working", pa.bool_()),
])

INNER_FIELDS = [
    "vehicle",
    "driver",
    "speed",
    "datetime",
    "x",
    "y",
    "heading",
    "ignition",
    "aircon",
    "door_up",
    "door_down",
    "sos",
    "working",
]


def _stage_one_shard(args: Tuple[str, str]) -> Dict[str, Any]:
    raw_file_str, staging_dir_str = args
    t0 = time.time()
    raw_path = Path(raw_file_str)
    shard_id = raw_path.stem  # e.g. sub_raw_100
    out_parquet = Path(staging_dir_str) / f"{shard_id}.parquet"
    meta_sidecar = Path(staging_dir_str) / f".{shard_id}.count"

    # Resume support: skip if Parquet + verified count sidecar already exist
    if out_parquet.exists() and meta_sidecar.exists():
        json_count = int(meta_sidecar.read_text(encoding="utf-8").strip())
        pq_meta = pq.read_metadata(out_parquet)
        if pq_meta.num_rows == json_count:
            return {
                "shard_id": shard_id,
                "json_elements": json_count,
                "parquet_rows": pq_meta.num_rows,
                "parquet_bytes": out_parquet.stat().st_size,
                "resumed": True,
                "runtime_s": round(time.time() - t0, 3),
            }

    with raw_path.open("r", encoding="utf-8") as fh:
        records = json.load(fh)

    if not isinstance(records, list):
        raise ValueError(f"Expected JSON array in {raw_path}, got {type(records).__name__}")

    n = len(records)
    cols: Dict[str, List[Any]] = {
        "shard_id": [shard_id] * n,
        "msgType": [None] * n,
    }
    for f in INNER_FIELDS:
        cols[f] = [None] * n

    for idx, rec in enumerate(records):
        if not isinstance(rec, dict):
            continue
        cols["msgType"][idx] = rec.get("msgType")
        wp = rec.get("msgBusWayPoint")
        if isinstance(wp, dict):
            for f in INNER_FIELDS:
                if f in wp:
                    val = wp[f]
                    if f in ("speed", "x", "y", "heading") and val is not None:
                        val = float(val)
                    elif f == "datetime" and val is not None:
                        val = int(val)
                    elif f in ("vehicle", "driver") and val is not None:
                        val = str(val)
                    elif f in ("ignition", "aircon", "door_up", "door_down", "sos", "working") and val is not None:
                        val = bool(val)
                    cols[f][idx] = val

    table = pa.Table.from_pydict(cols, schema=STAGING_SCHEMA)
    tmp_parquet = out_parquet.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp_parquet, compression="snappy")
    tmp_parquet.replace(out_parquet)
    meta_sidecar.write_text(str(n), encoding="utf-8")

    return {
        "shard_id": shard_id,
        "json_elements": n,
        "parquet_rows": table.num_rows,
        "parquet_bytes": out_parquet.stat().st_size,
        "resumed": False,
        "runtime_s": round(time.time() - t0, 3),
    }


def main() -> None:
    t_start = time.time()
    cfg = load_config()
    raw_glob_pattern = str(REPO_ROOT / cfg["paths"]["raw_glob"])
    staging_dir = REPO_ROOT / cfg["paths"]["lake_staging"]
    staging_dir.mkdir(parents=True, exist_ok=True)

    raw_files = sorted(glob.glob(raw_glob_pattern))
    if not raw_files:
        raise FileNotFoundError(f"No raw shards matched pattern: {raw_glob_pattern}")

    print(f"[S1.0] Staging {len(raw_files)} JSON array shards -> {staging_dir}")
    workers = min(8, os.cpu_count() or 4)
    shard_results: List[Dict[str, Any]] = []

    with ProcessPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(_stage_one_shard, (rf, str(staging_dir))) for rf in raw_files]
        done_cnt = 0
        for fut in as_completed(futures):
            res = fut.result()
            shard_results.append(res)
            done_cnt += 1
            if done_cnt % 50 == 0 or done_cnt == len(raw_files):
                elapsed = time.time() - t_start
                print(f"[S1.0] Progress: {done_cnt}/{len(raw_files)} shards ({elapsed:.1f}s)")

    shard_results.sort(key=lambda r: r["shard_id"])
    total_json = sum(r["json_elements"] for r in shard_results)
    total_pq = sum(r["parquet_rows"] for r in shard_results)
    total_bytes = sum(r["parquet_bytes"] for r in shard_results)
    mismatches = [r for r in shard_results if r["json_elements"] != r["parquet_rows"]]

    # Independent PySpark read verification on staging directory
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("CO5135-S1.0-VerifyStaging")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark_total_rows = spark.read.parquet(str(staging_dir)).count()
    spark.stop()

    runtime_s = round(time.time() - t_start, 2)
    print(
        f"[S1.0] Done in {runtime_s}s | JSON={total_json:,} | PyArrow={total_pq:,} | "
        f"Spark={spark_total_rows:,} | Staging={total_bytes / (1024**3):.3f} GB"
    )

    assert not mismatches, f"Row mismatch in shards: {mismatches[:5]}"
    assert total_json == total_pq == spark_total_rows, (
        f"Count mismatch: JSON={total_json}, PyArrow={total_pq}, Spark={spark_total_rows}"
    )

    out_path = write_result(
        name="01_staging_counts",
        data={
            "shard_count": len(shard_results),
            "total_json_elements": total_json,
            "total_parquet_rows": total_pq,
            "spark_verified_rows": spark_total_rows,
            "exact_match": (total_json == total_pq == spark_total_rows),
            "staging_size_bytes": total_bytes,
            "staging_size_gb": round(total_bytes / (1024 ** 3), 3),
            "runtime_s": runtime_s,
            "per_shard": [
                {
                    "shard_id": r["shard_id"],
                    "rows": r["json_elements"],
                    "parquet_mb": round(r["parquet_bytes"] / (1024 ** 2), 2),
                }
                for r in shard_results
            ],
        },
        script="pipelines/batch/00_stage_raw.py",
        input_ref=cfg["paths"]["raw_glob"],
        rows_in=total_json,
        runtime_s=runtime_s,
    )
    print(f"[S1.0] Wrote {out_path}")


if __name__ == "__main__":
    main()
