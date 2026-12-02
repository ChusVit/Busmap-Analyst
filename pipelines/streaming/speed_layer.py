"""
S7.2b — Real Spark Structured Streaming Speed Layer (`pipelines/streaming/speed_layer.py`).

Pipeline (per PLAN.md S7.2 & REVIEW #5b / #6):
  - Reads JSON GPS pings from Apache Kafka (`bus-gps-raw`).
  - Cleans using shared `pipelines/common/cleaning.py::cell_id_expr` and config bounds
    (bbox, ignition=true, door_up=false, 0 <= speed <= max_valid_speed_kmh).
  - Watermark (`temporal.watermark_minutes` = 5m) + `dropDuplicatesWithinWatermark(vehicle, event_ts)`.
  - Sliding window (`window_minutes` = 15m, `slide_minutes` = 5m) aggregating:
      * `stream_v_kmh = avg(speed)` on ALL non-dwell pings (including speed = 0) — primary
      * `stream_v_kmh_pos = avg(speed where speed > 0)` — sensitivity
      * `n_buses = approx_count_distinct(vehicle)`, `n_pings = count("*")`
  - Passes window_start / window_end as integer Unix epochs (`unix_timestamp`) to avoid
    PySpark local-timezone naive datetime shift (+7h bug fixed per REVIEW #6 / Lesson 44).
  - `foreachBatch`:
      * Broadcast-joins non-terminal `v_ff` baseline from `data/lake/baselines/free_flow/`
      * Computes `r_stream`, `congestion_level` (primary) and `r_stream_pos`, `congestion_level_pos` (sensitivity)
      * Upserts into PostgreSQL `live_cell_state` + appends into `cell_state_history`
      * Measures `ingest_to_serving_latency_ms = commit_done_ms - max_produced_ts_ms` strictly AFTER `conn.commit()`.
  - Drains `query.recentProgress` every 0.5s + post-stop so 100% of micro-batches are captured
    (`sum(numInputRows) == producer.pings_sent`), along with `stateOperators` memory/rows over time.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.cleaning import cell_id_expr
from pipelines.common.config import load_config

ICT = timezone(timedelta(hours=7))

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


def _pct(sorted_vals: List[float], q: float) -> Optional[float]:
    if not sorted_vals:
        return None
    idx = min(len(sorted_vals) - 1, max(0, int(q * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 2)


def main() -> None:
    parser = argparse.ArgumentParser(description="Spark Structured Streaming speed layer (S7.2b)")
    parser.add_argument("--run-id", required=True, help="Unique run ID for cell_state_history")
    parser.add_argument("--replay-day", required=True, help="Expected replay day YYYY-MM-DD")
    parser.add_argument("--start-hour", type=int, default=0, help="Replay start hour ICT (for window assertion)")
    parser.add_argument("--end-hour", type=int, default=24, help="Replay end hour ICT (for window assertion)")
    parser.add_argument("--expected-rows", type=int, default=None, help="Optional expected total input rows to assert")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="bus-gps-raw")
    parser.add_argument("--starting-offsets", default="latest", choices=["earliest", "latest"])
    parser.add_argument("--idle-stop-sec", type=int, default=25, help="Stop gracefully after N sec with 0 new rows")
    parser.add_argument("--max-wall-sec", type=int, default=2400, help="Hard safety cap in seconds")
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
        SparkSession.builder.appName(f"CO5135-S7.2b-SpeedLayer-{args.run_id}")
        .master("local[4]")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.numRecentProgressUpdates", "500")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # Pre-load non-terminal v_ff cells as broadcast lookup
    print(f"[S7.2b] Loading non-terminal v_ff baselines for run_id={args.run_id}...")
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
    print(f"[S7.2b] Loaded {ff_count:,} non-terminal v_ff cells. Connecting to Kafka {args.bootstrap}/{args.topic}...")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    # All non-dwell pings: ignition=True, door_up=False, 0 <= speed <= max_valid_speed_kmh (INCLUDING speed=0)
    parsed = (
        raw_stream.select(F.from_json(F.col("value").cast("string"), PING_SCHEMA).alias("p"))
        .select("p.*")
        .filter(
            F.col("vehicle").isNotNull()
            & F.col("datetime").isNotNull()
            & F.col("lat").between(float(sp_cfg["lat_min"]), float(sp_cfg["lat_max"]))
            & F.col("lng").between(float(sp_cfg["lng_min"]), float(sp_cfg["lng_max"]))
            & (F.col("speed") >= F.lit(0.0))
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
            F.avg(F.when(F.col("speed") > F.lit(0.0), F.col("speed"))).alias("stream_v_kmh_pos"),
            F.approx_count_distinct("vehicle").alias("n_buses"),
            F.count("*").alias("n_pings"),
            F.max("replay_produced_ts_ms").alias("max_produced_ts_ms"),
        )
    )

    batch_stats: List[Dict[str, Any]] = []
    all_post_commit_latencies_ms: List[float] = []
    observed_ws_epochs: List[int] = []

    free_min = float(th_cfg["free_flow_min"])
    mod_min = float(th_cfg["moderate_min"])
    cong_min = float(th_cfg["congested_min"])
    hi_buses = int(th_cfg["confidence_high_min_buses"])
    med_buses = int(th_cfg["confidence_medium_min_buses"])

    def _level_expr(r_col):
        return (
            F.when(r_col.isNull(), F.lit(None).cast(StringType()))
            .when(r_col >= F.lit(free_min), F.lit("free_flow"))
            .when(r_col >= F.lit(mod_min), F.lit("moderate"))
            .when(r_col >= F.lit(cong_min), F.lit("congested"))
            .otherwise(F.lit("severe"))
        )

    def write_to_postgres(batch_df: DataFrame, batch_id: int) -> None:
        t_b0 = time.time()
        joined = (
            batch_df.join(F.broadcast(ff_nt), on="cell_id", how="inner")
            .withColumn("r_stream", F.col("stream_v_kmh") / F.col("v_ff_kmh"))
            .withColumn("congestion_level", _level_expr(F.col("r_stream")))
            .withColumn(
                "r_stream_pos",
                F.when(F.col("stream_v_kmh_pos").isNotNull(), F.col("stream_v_kmh_pos") / F.col("v_ff_kmh")),
            )
            .withColumn("congestion_level_pos", _level_expr(F.col("r_stream_pos")))
            .withColumn(
                "confidence",
                F.when(F.col("n_buses") >= F.lit(hi_buses), F.lit("high"))
                .when(F.col("n_buses") >= F.lit(med_buses), F.lit("medium"))
                .otherwise(F.lit("low")),
            )
            .select(
                "cell_id",
                F.unix_timestamp(F.col("w.start")).alias("ws_epoch"),
                F.unix_timestamp(F.col("w.end")).alias("we_epoch"),
                "stream_v_kmh",
                "v_ff_kmh",
                "r_stream",
                "congestion_level",
                "stream_v_kmh_pos",
                "r_stream_pos",
                "congestion_level_pos",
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

        latest_by_cell: Dict[str, Any] = {}
        hist_tuples = []
        max_prod_ms_list: List[int] = []
        for r in joined:
            cid = str(r["cell_id"])
            ws_ep = int(r["ws_epoch"])
            we_ep = int(r["we_epoch"])
            observed_ws_epochs.append(ws_ep)
            ws = datetime.fromtimestamp(ws_ep, tz=timezone.utc)
            we = datetime.fromtimestamp(we_ep, tz=timezone.utc)
            mp_ms = int(r["max_produced_ts_ms"])
            max_prod_ms_list.append(mp_ms)
            pre_lat_ms = max(0.0, float(now_ms - mp_ms))
            sv_pos = float(r["stream_v_kmh_pos"]) if r["stream_v_kmh_pos"] is not None else None
            r_pos = float(r["r_stream_pos"]) if r["r_stream_pos"] is not None else None
            lvl_pos = str(r["congestion_level_pos"]) if r["congestion_level_pos"] is not None else None

            hist_tuples.append((
                args.run_id, args.replay_day, cid, args.replay_day, ws, we,
                float(r["stream_v_kmh"]), float(r["v_ff_kmh"]), float(r["r_stream"]),
                str(r["congestion_level"]), sv_pos, r_pos, lvl_pos,
                int(r["n_buses"]), int(r["n_pings"]),
                str(r["confidence"]), now_utc, pre_lat_ms,
            ))
            if cid not in latest_by_cell or we >= latest_by_cell[cid][3]:
                latest_by_cell[cid] = (
                    cid, args.replay_day, ws, we,
                    float(r["stream_v_kmh"]), float(r["v_ff_kmh"]), float(r["r_stream"]),
                    str(r["congestion_level"]), sv_pos, r_pos, lvl_pos,
                    int(r["n_buses"]), int(r["n_pings"]),
                    str(r["confidence"]), now_utc, pre_lat_ms,
                )

        conn = _pg_conn(args.pg_db, args.pg_user, args.pg_host, args.pg_port)
        try:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO live_cell_state
                    (cell_id, date_vn, window_start, window_end, stream_v_kmh, v_ff_kmh, r_stream,
                     congestion_level, stream_v_kmh_pos, r_stream_pos, congestion_level_pos,
                     n_buses, n_pings, confidence, ingested_at, e2e_latency_ms)
                    VALUES %s
                    ON CONFLICT (cell_id) DO UPDATE SET
                        date_vn = EXCLUDED.date_vn,
                        window_start = EXCLUDED.window_start,
                        window_end = EXCLUDED.window_end,
                        stream_v_kmh = EXCLUDED.stream_v_kmh,
                        v_ff_kmh = EXCLUDED.v_ff_kmh,
                        r_stream = EXCLUDED.r_stream,
                        congestion_level = EXCLUDED.congestion_level,
                        stream_v_kmh_pos = EXCLUDED.stream_v_kmh_pos,
                        r_stream_pos = EXCLUDED.r_stream_pos,
                        congestion_level_pos = EXCLUDED.congestion_level_pos,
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
                     r_stream, congestion_level, stream_v_kmh_pos, r_stream_pos, congestion_level_pos,
                     n_buses, n_pings, confidence, ingested_at, e2e_latency_ms)
                    VALUES %s
                    """,
                    hist_tuples,
                )
            conn.commit()
            # Measure ingest -> serving latency STRICTLY AFTER Postgres commit (REVIEW #6 / Lesson 47)
            commit_done_ms = int(time.time() * 1000)
        finally:
            conn.close()

        post_lats = sorted(max(0.0, float(commit_done_ms - mp)) for mp in max_prod_ms_list)
        all_post_commit_latencies_ms.extend(post_lats)

        batch_stats.append({
            "batch_id": batch_id,
            "rows_written_history": len(hist_tuples),
            "cells_upserted_live": len(latest_by_cell),
            "pg_write_ms": round((time.time() - t_b0) * 1000.0, 2),
            "ingest_to_serving_p50_ms": _pct(post_lats, 0.50),
            "ingest_to_serving_p95_ms": _pct(post_lats, 0.95),
            "ingest_to_serving_max_ms": round(post_lats[-1], 2) if post_lats else None,
        })

    query = (
        agg_stream.writeStream.outputMode("update")
        .foreachBatch(write_to_postgres)
        .option("checkpointLocation", str(ckpt_dir))
        .trigger(processingTime="3 seconds")
        .start()
    )
    print(f"[S7.2b] StreamingQuery started (id={query.id}). Waiting for Kafka messages...")

    t_run0 = time.time()
    saw_data = False
    last_data_wall = time.time()
    progress_records: List[Dict[str, Any]] = []
    seen_batch_ids = set()

    def _drain_recent_progress() -> None:
        nonlocal saw_data, last_data_wall
        recent = query.recentProgress or []
        for lp in recent:
            if not lp:
                continue
            bid = int(lp.get("batchId", -1))
            if bid in seen_batch_ids or bid < 0:
                continue
            seen_batch_ids.add(bid)
            n_in = int(lp.get("numInputRows", 0))
            if n_in > 0:
                saw_data = True
                last_data_wall = time.time()
                state_ops = lp.get("stateOperators") or []
                state_mem = sum(int(op.get("memoryUsedBytes", 0) or 0) for op in state_ops)
                state_rows = sum(int(op.get("numRowsTotal", 0) or 0) for op in state_ops)
                rec = {
                    "batch_id": bid,
                    "wall_elapsed_s": round(time.time() - t_run0, 2),
                    "num_input_rows": n_in,
                    "input_rows_per_sec": round(float(lp.get("inputRowsPerSecond", 0.0) or 0.0), 2),
                    "processed_rows_per_sec": round(float(lp.get("processedRowsPerSecond", 0.0) or 0.0), 2),
                    "trigger_execution_ms": int((lp.get("durationMs") or {}).get("triggerExecution", 0) or 0),
                    "state_memory_bytes": state_mem,
                    "state_rows_total": state_rows,
                }
                progress_records.append(rec)
                if len(progress_records) % 10 == 1:
                    print(
                        f"  [S7.2b] t={rec['wall_elapsed_s']:.0f}s batch={bid} in={n_in:,} | "
                        f"proc={rec['processed_rows_per_sec']:,.0f} rows/s | trig={rec['trigger_execution_ms']} ms | "
                        f"state_mem={state_mem / (1024 * 1024):.1f} MB ({state_rows:,} rows)"
                    )

    while query.isActive:
        time.sleep(0.5)
        _drain_recent_progress()
        if saw_data and (time.time() - last_data_wall) >= args.idle_stop_sec:
            print(f"[S7.2b] No new rows for {args.idle_stop_sec}s after receiving data -> stopping gracefully.")
            query.stop()
            break
        if (time.time() - t_run0) >= args.max_wall_sec:
            print(f"[S7.2b] Reached max_wall_sec={args.max_wall_sec}s -> stopping.")
            query.stop()
            break

    # Final drain after stop so no trailing micro-batch is missed
    _drain_recent_progress()
    progress_records.sort(key=lambda x: x["batch_id"])
    wall_runtime_s = round(time.time() - t_run0, 2)

    # Assert ICT window bounds (REVIEW #6 / Lesson 44)
    min_ws_ict_str = None
    max_ws_ict_str = None
    if observed_ws_epochs:
        min_ws_ict = datetime.fromtimestamp(min(observed_ws_epochs), tz=ICT)
        max_ws_ict = datetime.fromtimestamp(max(observed_ws_epochs), tz=ICT)
        min_ws_ict_str = min_ws_ict.isoformat()
        max_ws_ict_str = max_ws_ict.isoformat()
        day_base = datetime.strptime(args.replay_day, "%Y-%m-%d").replace(tzinfo=ICT)
        lo_bound = day_base + timedelta(hours=args.start_hour) - timedelta(minutes=15)
        hi_bound = day_base + timedelta(hours=args.end_hour)
        print(f"[S7.2b] Window ICT range: {min_ws_ict_str} .. {max_ws_ict_str} (expected [{lo_bound.isoformat()}, {hi_bound.isoformat()}])")
        assert lo_bound <= min_ws_ict, f"min_ws_ict {min_ws_ict_str} < lower bound {lo_bound.isoformat()}"
        assert max_ws_ict <= hi_bound, f"max_ws_ict {max_ws_ict_str} > upper bound {hi_bound.isoformat()}"

    total_in = sum(p["num_input_rows"] for p in progress_records)
    if args.expected_rows is not None:
        assert total_in == args.expected_rows, (
            f"Captured numInputRows ({total_in}) != expected_rows ({args.expected_rows})"
        )

    trig_list = [p["trigger_execution_ms"] for p in progress_records if p["trigger_execution_ms"] > 0]
    proc_list = [p["processed_rows_per_sec"] for p in progress_records if p["processed_rows_per_sec"] > 0]
    mem_list = [p["state_memory_bytes"] for p in progress_records]
    srows_list = [p["state_rows_total"] for p in progress_records]
    all_post_commit_latencies_ms.sort()

    state_summary = {}
    if mem_list:
        mid_i = len(mem_list) // 2
        state_summary = {
            "memory_bytes_start": mem_list[0],
            "memory_bytes_mid": mem_list[mid_i],
            "memory_bytes_end": mem_list[-1],
            "memory_bytes_max": max(mem_list),
            "memory_mb_start": round(mem_list[0] / (1024 * 1024), 2),
            "memory_mb_mid": round(mem_list[mid_i] / (1024 * 1024), 2),
            "memory_mb_end": round(mem_list[-1] / (1024 * 1024), 2),
            "memory_mb_max": round(max(mem_list) / (1024 * 1024), 2),
            "state_rows_start": srows_list[0],
            "state_rows_mid": srows_list[mid_i],
            "state_rows_end": srows_list[-1],
            "state_rows_max": max(srows_list),
        }

    out_payload = {
        "run_id": args.run_id,
        "replay_day": args.replay_day,
        "start_hour_ict": args.start_hour,
        "end_hour_ict": args.end_hour,
        "window_start_ict_min": min_ws_ict_str,
        "window_start_ict_max": max_ws_ict_str,
        "wall_runtime_s": wall_runtime_s,
        "n_non_empty_microbatches": len(progress_records),
        "total_input_rows": total_in,
        "avg_processed_rows_per_sec": round(sum(proc_list) / len(proc_list), 2) if proc_list else 0.0,
        "max_processed_rows_per_sec": round(max(proc_list), 2) if proc_list else 0.0,
        "avg_trigger_execution_ms": round(sum(trig_list) / len(trig_list), 2) if trig_list else 0.0,
        "max_trigger_execution_ms": max(trig_list) if trig_list else 0,
        "total_history_rows_written": sum(b["rows_written_history"] for b in batch_stats),
        "n_pg_write_batches": len(batch_stats),
        "avg_pg_write_ms": round(sum(b["pg_write_ms"] for b in batch_stats) / len(batch_stats), 2) if batch_stats else 0.0,
        "ingest_to_serving_latency_post_commit_ms": {
            "n_windows": len(all_post_commit_latencies_ms),
            "p50_ms": _pct(all_post_commit_latencies_ms, 0.50),
            "p95_ms": _pct(all_post_commit_latencies_ms, 0.95),
            "max_ms": round(all_post_commit_latencies_ms[-1], 2) if all_post_commit_latencies_ms else None,
        },
        "state_store_telemetry": state_summary,
        "microbatches": progress_records,
        "pg_write_batches": batch_stats,
    }
    out_p = Path(args.progress_out)
    out_p.parent.mkdir(parents=True, exist_ok=True)
    out_p.write_text(json.dumps(out_payload, indent=2), encoding="utf-8")
    print(
        f"[S7.2b] DONE run_id={args.run_id}: wall={wall_runtime_s}s, total_in={total_in:,}, "
        f"batches={len(progress_records)}, history_rows={out_payload['total_history_rows_written']:,}, "
        f"post_commit_p50={out_payload['ingest_to_serving_latency_post_commit_ms']['p50_ms']}ms"
    )
    ff_nt.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
