"""
S7.2 — Real Spark Structured Streaming Speed Layer (`pipelines/streaming/speed_layer.py`).

Pipeline (per PLAN.md S7.2 & REVIEW #5b):
  - Reads JSON GPS pings from Apache Kafka (`bus-gps-raw`).
  - Cleans using shared `pipelines/common/cleaning.py::cell_id_expr` and config bounds
    (bbox, speed in (0, max_valid_speed_kmh], moving: ignition=true & door_up=false).
  - Watermark (`temporal.watermark_minutes` = 5m) + `dropDuplicatesWithinWatermark(vehicle, event_ts)`.
  - Sliding window (`window_minutes` = 15m, `slide_minutes` = 5m) aggregating:
      * `stream_v_kmh = avg(speed)` (reported speed on moving pings; S2.2 correlation validated)
      * `n_buses = approx_count_distinct(vehicle)`
      * `n_pings = count("*")`
  - `foreachBatch`:
      * Broadcast-joins non-terminal `v_ff` baseline from `data/lake/baselines/free_flow/`
      * Computes `r_stream = stream_v_kmh / v_ff_kmh`, congestion level, confidence
      * Upserts into PostgreSQL `live_cell_state` + appends into `cell_state_history`
      * Logs real `StreamingQueryProgress` metrics + end-to-end latency to JSON.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.cleaning import cell_id_expr
from pipelines.common.config import load_config

PING_SCHEMA = StructType([
    StructField("vehicle", StringType(), True),
    StructField("datetime", LongType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lng", DoubleType(), True),
    StructField("speed", DoubleType(), True),
    StructField("door_up", BooleanType(), True),
    StructField("ignition", BooleanType(), True),
    StructField("replay_day", StringType(), True),
    StructField("replay_produced_ts_ms", LongType(), True),
])


def _pg_conn(dbname: str, user: str, host: str, port: int):
    return psycopg2.connect(dbname=dbname, user=user, host=host, port=port)


def main() -> None:
    parser = argparse.ArgumentParser(description="Spark Structured Streaming speed layer")
    parser.add_argument("--run-id", required=True, help="Unique run ID for cell_state_history")
    parser.add_argument("--replay-day", required=True, help="Expected replay day YYYY-MM-DD")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="bus-gps-raw")
    parser.add_argument("--starting-offsets", default="latest", choices=["earliest", "latest"])
    parser.add_argument("--idle-stop-sec", type=int, default=25, help="Stop gracefully after N sec with 0 new rows (after receiving data)")
    parser.add_argument("--max-wall-sec", type=int, default=600, help="Hard safety cap in seconds")
    parser.add_argument("--progress-out", required=True, help="Path to write StreamingQueryProgress JSON")
    parser.add_argument("--pg-db", default="hcmc_traffic")
    parser.add_argument("--pg-user", default=os.environ.get("USER", "huynhxuanquocviet"))
    parser.add_argument("--pg-host", default="localhost")
    parser.add_argument("--pg-port", type=int, default=5432)
    args = parser.parse_args()

    cfg = load_config()
    sp_cfg = cfg["spatial"]
    cl_cfg = cfg["cleaning"]
    th_cfg = cfg["thresholds"]
    temp_cfg = cfg["temporal"]

    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    seg_dir = REPO_ROOT / cfg["paths"]["lake_segments"]
    ckpt_dir = Path(f"/tmp/hcmc_spark_ckpt_{args.run_id}")

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName(f"CO5135-S7.2-SpeedLayer-{args.run_id}")
        .master("local[4]")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # Pre-load non-terminal v_ff cells as broadcast lookup
    print(f"[S7.2] Loading non-terminal v_ff baselines for run_id={args.run_id}...")
    seg_no_out = spark.read.parquet(str(seg_dir)).filter(~F.col("is_outage_slot"))
    term_df = (
        seg_no_out.groupBy("cell_id")
        .agg(
            F.sum(F.when(F.col("is_dwell_seg") | F.col("is_layover"), F.col("dt_sec")).otherwise(0.0)).alias("dl"),
            F.sum("dt_sec").alias("tot"),
        )
        .withColumn("is_terminal_cell", (F.col("dl") / F.col("tot")) > F.lit(float(th_cfg["terminal_cell_dwell_share"])))
        .select("cell_id", "is_terminal_cell")
    )
    ff_nt = (
        spark.read.parquet(str(ff_dir))
        .filter(F.col("v_ff_kmh").isNotNull())
        .select("cell_id", "v_ff_kmh")
        .join(F.broadcast(term_df), on="cell_id", how="left")
        .filter(~F.coalesce(F.col("is_terminal_cell"), F.lit(False)))
        .select("cell_id", "v_ff_kmh")
        .cache()
    )
    ff_count = ff_nt.count()
    print(f"[S7.2] Loaded {ff_count:,} non-terminal v_ff cells. Connecting to Kafka {args.bootstrap}/{args.topic}...")

    # Read Kafka stream
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream.select(F.from_json(F.col("value").cast("string"), PING_SCHEMA).alias("p"))
        .select("p.*")
        .filter(
            F.col("vehicle").isNotNull()
            & F.col("datetime").isNotNull()
            & F.col("lat").between(float(sp_cfg["lat_min"]), float(sp_cfg["lat_max"]))
            & F.col("lng").between(float(sp_cfg["lng_min"]), float(sp_cfg["lng_max"]))
            & (F.col("speed") > F.lit(0.0))
            & (F.col("speed") <= F.lit(float(cl_cfg["max_valid_speed_kmh"])))
            & (F.col("ignition") == F.lit(True))
            & (F.col("door_up") == F.lit(False))
        )
        .withColumn("event_ts", F.to_timestamp(F.col("datetime")))
        .withColumn("cell_id", cell_id_expr(F.col("lat"), F.col("lng"), cfg))
        .withWatermark("event_ts", f"{int(temp_cfg['watermark_minutes'])} minutes")
        .dropDuplicatesWithinWatermark(["vehicle", "event_ts"])
    )

    win_min = int(temp_cfg["window_minutes"])
    slide_min = int(temp_cfg["slide_minutes"])

    agg_stream = (
        parsed.groupBy(
            F.window("event_ts", f"{win_min} minutes", f"{slide_min} minutes").alias("w"),
            F.col("cell_id"),
        )
        .agg(
            F.avg("speed").alias("stream_v_kmh"),
            F.approx_count_distinct("vehicle").alias("n_buses"),
            F.count("*").alias("n_pings"),
            F.max("replay_produced_ts_ms").alias("max_produced_ts_ms"),
        )
    )

    batch_stats: List[Dict[str, Any]] = []
    free_min = float(th_cfg["free_flow_min"])
    mod_min = float(th_cfg["moderate_min"])
    cong_min = float(th_cfg["congested_min"])
    hi_buses = int(th_cfg["confidence_high_min_buses"])
    med_buses = int(th_cfg["confidence_medium_min_buses"])

    def write_to_postgres(batch_df: DataFrame, batch_id: int) -> None:
        t_b0 = time.time()
        joined = (
            batch_df.join(F.broadcast(ff_nt), on="cell_id", how="inner")
            .withColumn("r_stream", F.col("stream_v_kmh") / F.col("v_ff_kmh"))
            .withColumn(
                "congestion_level",
                F.when(F.col("r_stream") >= F.lit(free_min), F.lit("free_flow"))
                .when(F.col("r_stream") >= F.lit(mod_min), F.lit("moderate"))
                .when(F.col("r_stream") >= F.lit(cong_min), F.lit("congested"))
                .otherwise(F.lit("severe")),
            )
            .withColumn(
                "confidence",
                F.when(F.col("n_buses") >= F.lit(hi_buses), F.lit("high"))
                .when(F.col("n_buses") >= F.lit(med_buses), F.lit("medium"))
                .otherwise(F.lit("low")),
            )
            .select(
                "cell_id",
                F.col("w.start").alias("window_start"),
                F.col("w.end").alias("window_end"),
                "stream_v_kmh",
                "v_ff_kmh",
                "r_stream",
                "congestion_level",
                "n_buses",
                "n_pings",
                "confidence",
                "max_produced_ts_ms",
            )
            .collect()
        )
        if not joined:
            return

        now_utc = datetime.now(timezone.utc)
        now_ms = int(now_utc.timestamp() * 1000)

        # Deduplicate per cell_id for live_cell_state (keep latest window_end)
        latest_by_cell: Dict[str, Any] = {}
        hist_tuples = []
        latencies = []
        for r in joined:
            cid = str(r["cell_id"])
            ws = r["window_start"].replace(tzinfo=timezone.utc)
            we = r["window_end"].replace(tzinfo=timezone.utc)
            lat_ms = max(0.0, float(now_ms - int(r["max_produced_ts_ms"])))
            latencies.append(lat_ms)
            hist_tuples.append((
                args.run_id, args.replay_day, cid, args.replay_day, ws, we,
                float(r["stream_v_kmh"]), float(r["v_ff_kmh"]), float(r["r_stream"]),
                str(r["congestion_level"]), int(r["n_buses"]), int(r["n_pings"]),
                str(r["confidence"]), now_utc, lat_ms,
            ))
            if cid not in latest_by_cell or we >= latest_by_cell[cid][3]:
                latest_by_cell[cid] = (
                    cid, args.replay_day, ws, we,
                    float(r["stream_v_kmh"]), float(r["v_ff_kmh"]), float(r["r_stream"]),
                    str(r["congestion_level"]), int(r["n_buses"]), int(r["n_pings"]),
                    str(r["confidence"]), now_utc, lat_ms,
                )

        conn = _pg_conn(args.pg_db, args.pg_user, args.pg_host, args.pg_port)
        try:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO live_cell_state
                    (cell_id, date_vn, window_start, window_end, stream_v_kmh, v_ff_kmh, r_stream,
                     congestion_level, n_buses, n_pings, confidence, ingested_at, e2e_latency_ms)
                    VALUES %s
                    ON CONFLICT (cell_id) DO UPDATE SET
                        date_vn = EXCLUDED.date_vn,
                        window_start = EXCLUDED.window_start,
                        window_end = EXCLUDED.window_end,
                        stream_v_kmh = EXCLUDED.stream_v_kmh,
                        v_ff_kmh = EXCLUDED.v_ff_kmh,
                        r_stream = EXCLUDED.r_stream,
                        congestion_level = EXCLUDED.congestion_level,
                        n_buses = EXCLUDED.n_buses,
                        n_pings = EXCLUDED.n_pings,
                        confidence = EXCLUDED.confidence,
                        ingested_at = EXCLUDED.ingested_at,
                        e2e_latency_ms = EXCLUDED.e2e_latency_ms
                    """,
                    list(latest_by_cell.values()),
                )
                execute_values(
                    cur,
                    """
                    INSERT INTO cell_state_history
                    (run_id, replay_day, cell_id, date_vn, window_start, window_end, stream_v_kmh, v_ff_kmh,
                     r_stream, congestion_level, n_buses, n_pings, confidence, ingested_at, e2e_latency_ms)
                    VALUES %s
                    """,
                    hist_tuples,
                )
            conn.commit()
        finally:
            conn.close()

        batch_stats.append({
            "batch_id": batch_id,
            "rows_written_history": len(hist_tuples),
            "cells_upserted_live": len(latest_by_cell),
            "pg_write_ms": round((time.time() - t_b0) * 1000.0, 2),
            "e2e_latency_p50_ms": round(sorted(latencies)[len(latencies) // 2], 2),
            "e2e_latency_p95_ms": round(sorted(latencies)[int(0.95 * (len(latencies) - 1))], 2),
        })

    query = (
        agg_stream.writeStream.outputMode("update")
        .foreachBatch(write_to_postgres)
        .option("checkpointLocation", str(ckpt_dir))
        .trigger(processingTime="3 seconds")
        .start()
    )
    print(f"[S7.2] StreamingQuery started (id={query.id}). Waiting for Kafka messages...")

    t_run0 = time.time()
    saw_data = False
    last_data_wall = time.time()
    progress_records: List[Dict[str, Any]] = []
    seen_batch_ids = set()

    while query.isActive:
        time.sleep(2.0)
        lp = query.lastProgress
        if lp and lp.get("batchId") not in seen_batch_ids:
            bid = lp["batchId"]
            seen_batch_ids.add(bid)
            n_in = int(lp.get("numInputRows", 0))
            if n_in > 0:
                saw_data = True
                last_data_wall = time.time()
                progress_records.append({
                    "batch_id": bid,
                    "num_input_rows": n_in,
                    "input_rows_per_sec": round(float(lp.get("inputRowsPerSecond", 0.0) or 0.0), 2),
                    "processed_rows_per_sec": round(float(lp.get("processedRowsPerSecond", 0.0) or 0.0), 2),
                    "batch_duration_ms": int(lp.get("batchDuration", 0) or 0),
                    "trigger_execution_ms": int((lp.get("durationMs") or {}).get("triggerExecution", 0) or 0),
                })
                if len(progress_records) % 5 == 1:
                    print(
                        f"  [S7.2] batch={bid} in={n_in:,} | proc={progress_records[-1]['processed_rows_per_sec']:,.0f} rows/s | "
                        f"dur={progress_records[-1]['batch_duration_ms']} ms"
                    )
        if saw_data and (time.time() - last_data_wall) >= args.idle_stop_sec:
            print(f"[S7.2] No new rows for {args.idle_stop_sec}s after receiving data -> stopping gracefully.")
            query.stop()
            break
        if (time.time() - t_run0) >= args.max_wall_sec:
            print(f"[S7.2] Reached max_wall_sec={args.max_wall_sec}s -> stopping.")
            query.stop()
            break

    total_in = sum(p["num_input_rows"] for p in progress_records)
    dur_list = [p["batch_duration_ms"] for p in progress_records]
    proc_list = [p["processed_rows_per_sec"] for p in progress_records if p["processed_rows_per_sec"] > 0]
    out_payload = {
        "run_id": args.run_id,
        "replay_day": args.replay_day,
        "wall_runtime_s": round(time.time() - t_run0, 2),
        "n_non_empty_microbatches": len(progress_records),
        "total_input_rows": total_in,
        "avg_processed_rows_per_sec": round(sum(proc_list) / len(proc_list), 2) if proc_list else 0.0,
        "max_processed_rows_per_sec": round(max(proc_list), 2) if proc_list else 0.0,
        "avg_microbatch_duration_ms": round(sum(dur_list) / len(dur_list), 2) if dur_list else 0.0,
        "max_microbatch_duration_ms": max(dur_list) if dur_list else 0,
        "total_history_rows_written": sum(b["rows_written_history"] for b in batch_stats),
        "microbatches": progress_records,
        "pg_write_batches": batch_stats,
    }
    out_p = Path(args.progress_out)
    out_p.parent.mkdir(parents=True, exist_ok=True)
    out_p.write_text(json.dumps(out_payload, indent=2), encoding="utf-8")
    print(f"[S7.2] DONE run_id={args.run_id}: total_in={total_in:,}, batches={len(progress_records)}, history_rows={out_payload['total_history_rows_written']:,}")
    ff_nt.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
