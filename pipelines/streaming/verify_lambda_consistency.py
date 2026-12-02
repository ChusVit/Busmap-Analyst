"""
S7.3 — Lambda Architecture Batch-Stream Consistency & Streaming Metrics (`pipelines/streaming/verify_lambda_consistency.py`).

Implements all REVIEW #5b requirements:
  - Compares PostgreSQL `cell_state_history` (latest update per cell & window) against
    Batch `data/lake/cell_slot/` ONLY on stream windows aligned with batch 15-min slot boundaries
    (window_start minute in {0, 15, 30, 45} ICT), on the exact same non-terminal `v_ff` cells.
  - Reports BOTH batch `total_dist_m >= 150 m` (main RQ1 scope) AND unfiltered (`>= 0 m`).
  - Reports MAE, signed bias (`stream - batch`) on both `r` and `km/h`, 4-class level agreement %,
    and binary congested (`r < 0.6`) agreement %.
  - Cites S2.2 speed validation numbers directly from `results/02_speed_validation.json`
    to explain the signed bias (reported-speed mean vs space-mean `sum(dist)/sum(dt)`).
  - Summarizes real producer throughput, Spark `StreamingQueryProgress`, and Postgres E2E latency
    into `results/07_streaming_metrics.json`.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

import psycopg2
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import _git_sha, write_result

ICT = timezone(timedelta(hours=7))


def _cong_level(r: float, free_min: float, mod_min: float, cong_min: float) -> str:
    if r >= free_min:
        return "free_flow"
    if r >= mod_min:
        return "moderate"
    if r >= cong_min:
        return "congested"
    return "severe"


def _eval_day(
    day: str,
    run_id: str,
    pg_db: str,
    pg_user: str,
    pg_host: str,
    pg_port: int,
    cfg: Dict[str, Any],
    ff_map: Dict[str, float],
) -> Dict[str, Any]:
    th = cfg["thresholds"]
    free_min, mod_min, cong_min = float(th["free_flow_min"]), float(th["moderate_min"]), float(th["congested_min"])
    min_dist_m = float(th["min_cell_slot_dist_m"])

    # 1. Load latest stream state per (cell_id, window_start) from Postgres cell_state_history
    conn = psycopg2.connect(dbname=pg_db, user=pg_user, host=pg_host, port=pg_port)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (cell_id, window_start)
                    cell_id, window_start, window_end, stream_v_kmh, v_ff_kmh, r_stream,
                    congestion_level, n_buses, n_pings, e2e_latency_ms
                FROM cell_state_history
                WHERE run_id = %s AND replay_day = %s
                ORDER BY cell_id, window_start, id DESC
                """,
                (run_id, day),
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    # Keep only 15-min slot-aligned windows (ICT minute in {0, 15, 30, 45})
    stream_aligned: Dict[Tuple[str, int], Tuple[float, float, str]] = {}
    latencies: List[float] = []
    for cid, ws, we, sv, vff, rs, lvl, nb, npings, lat_ms in rows:
        if lat_ms is not None:
            latencies.append(float(lat_ms))
        ws_ict = ws.astimezone(ICT)
        if ws_ict.strftime("%Y-%m-%d") == day and ws_ict.minute in (0, 15, 30, 45) and ws_ict.second == 0:
            slot_15m = ws_ict.hour * 4 + ws_ict.minute // 15
            stream_aligned[(str(cid), slot_15m)] = (float(sv), float(rs), str(lvl))

    # 2. Load batch cell_slot for the same day
    cs_day_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"] / f"date_vn={day}"
    tbl = pq.read_table(str(cs_day_dir), columns=["cell_id", "slot_15m", "v_sm_kmh", "total_dist_m", "is_outage_slot"])
    c_col = tbl["cell_id"].to_pylist()
    s_col = tbl["slot_15m"].to_pylist()
    v_col = tbl["v_sm_kmh"].to_pylist()
    d_col = tbl["total_dist_m"].to_pylist()
    o_col = tbl["is_outage_slot"].to_pylist()

    def _compare(min_d: float) -> Dict[str, Any]:
        errs_r, signed_r = [], []
        errs_v, signed_v = [], []
        agree_4, agree_bin = 0, 0
        for i in range(len(c_col)):
            if bool(o_col[i]) or float(d_col[i]) < min_d:
                continue
            cid = str(c_col[i])
            if cid not in ff_map:
                continue
            key = (cid, int(s_col[i]))
            if key not in stream_aligned:
                continue
            sv, rs, slvl = stream_aligned[key]
            bv = float(v_col[i])
            br = bv / ff_map[cid]
            blvl = _cong_level(br, free_min, mod_min, cong_min)
            dr = rs - br
            dv = sv - bv
            errs_r.append(abs(dr))
            signed_r.append(dr)
            errs_v.append(abs(dv))
            signed_v.append(dv)
            if slvl == blvl:
                agree_4 += 1
            if (rs < mod_min) == (br < mod_min):
                agree_bin += 1
        n = len(errs_r)
        if n == 0:
            return {"n_matched": 0}
        return {
            "n_matched_cell_windows": n,
            "mae_r": round(sum(errs_r) / n, 4),
            "bias_r_stream_minus_batch": round(sum(signed_r) / n, 4),
            "mae_kmh": round(sum(errs_v) / n, 4),
            "bias_kmh_stream_minus_batch": round(sum(signed_v) / n, 4),
            "level_agreement_4class_pct": round(100.0 * agree_4 / n, 2),
            "binary_congested_r_lt_0_6_agreement_pct": round(100.0 * agree_bin / n, 2),
        }

    latencies.sort()
    lat_summary = (
        {
            "n_windows": len(latencies),
            "p50_ms": round(latencies[len(latencies) // 2], 2),
            "p95_ms": round(latencies[int(0.95 * (len(latencies) - 1))], 2),
            "max_ms": round(latencies[-1], 2),
        }
        if latencies
        else {}
    )

    return {
        "day": day,
        "run_id": run_id,
        "total_distinct_stream_cell_windows": len(rows),
        "slot_aligned_15m_stream_cell_windows": len(stream_aligned),
        "e2e_latency_pg_write_minus_replay_window_end": lat_summary,
        "lambda_consistency_batch_dist_ge_150m": _compare(min_dist_m),
        "lambda_consistency_batch_dist_ge_0m": _compare(0.0),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", required=True, help="Comma-separated day:run_id:prod_json:spark_json entries")
    parser.add_argument("--pg-db", default="hcmc_traffic")
    parser.add_argument("--pg-user", default=os.environ.get("USER", "huynhxuanquocviet"))
    parser.add_argument("--pg-host", default="localhost")
    parser.add_argument("--pg-port", type=int, default=5432)
    args = parser.parse_args()

    t0 = time.time()
    run_git_sha = _git_sha()
    cfg = load_config()

    # Load non-terminal v_ff cells from baselines + congestion_by_cell (or segments)
    ff_tbl = pq.read_table(str(REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"), columns=["cell_id", "v_ff_kmh"])
    ff_all = {str(c): float(v) for c, v in zip(ff_tbl["cell_id"].to_pylist(), ff_tbl["v_ff_kmh"].to_pylist()) if v is not None}

    # Exclude terminal cells using RQ1 sensitivity_threshold/congestion_by_cell (single source of truth)
    import csv
    term_cells = set()
    with (REPO_ROOT / cfg["paths"]["results_dir"] / "rq1" / "congestion_by_cell.csv").open("r", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r.get("is_terminal_cell", "").lower() == "true":
                term_cells.add(r["cell_id"])
    ff_nt_map = {c: v for c, v in ff_all.items() if c not in term_cells}

    # Load S2.2 speed validation numbers from JSON (for signed-bias explanation per REVIEW #5b)
    s22 = json.loads((REPO_ROOT / cfg["paths"]["results_dir"] / "02_speed_validation.json").read_text(encoding="utf-8"))["data"]
    sv = s22["speed_validation_moving_segments"]

    days_out = []
    min_event_span_min = float("inf")
    for spec in args.runs.split(","):
        day, run_id, prod_p, spark_p = spec.split(":")
        prod_stats = json.loads(Path(prod_p).read_text(encoding="utf-8"))
        spark_stats = json.loads(Path(spark_p).read_text(encoding="utf-8"))
        min_event_span_min = min(min_event_span_min, float(prod_stats["event_span_minutes"]))
        cons = _eval_day(day, run_id, args.pg_db, args.pg_user, args.pg_host, args.pg_port, cfg, ff_nt_map)
        trigs = [int(b.get("trigger_execution_ms", 0)) for b in spark_stats.get("microbatches", []) if b.get("trigger_execution_ms")]
        pg_ms = [float(b.get("pg_write_ms", 0.0)) for b in spark_stats.get("pg_write_batches", []) if b.get("pg_write_ms")]
        spark_clean = {k: v for k, v in spark_stats.items() if k not in ("microbatches", "pg_write_batches", "avg_microbatch_duration_ms", "max_microbatch_duration_ms")}
        spark_clean["avg_trigger_execution_ms"] = round(sum(trigs) / len(trigs), 2) if trigs else None
        spark_clean["max_trigger_execution_ms"] = max(trigs) if trigs else None
        spark_clean["avg_pg_write_ms"] = round(sum(pg_ms) / len(pg_ms), 2) if pg_ms else None
        spark_clean["n_pg_write_batches"] = len(pg_ms)
        days_out.append({
            "day": day,
            "producer": prod_stats,
            "spark_streaming": spark_clean,
            "consistency_and_latency": cons,
        })

    gate_pass = (min_event_span_min >= 30.0) and all(
        d["spark_streaming"]["total_input_rows"] > 0 and d["consistency_and_latency"]["lambda_consistency_batch_dist_ge_150m"].get("n_matched_cell_windows", 0) > 0
        for d in days_out
    )

    write_result(
        "07_streaming_metrics.json",
        {
            "architecture_note": (
                "Replayed from data/lake/pings (post-R1/R2 stateful cleaning in Batch ETL) on non-aux days "
                "(2025-04-01 normal weekday, 2025-04-27 verified parade closure). Speed layer runs real "
                "Kafka 4.4 + Spark 3.5 Structured Streaming (15m window, 5m slide, 5m watermark, "
                "dropDuplicatesWithinWatermark) -> PostgreSQL 16 (live_cell_state + cell_state_history)."
            ),
            "s22_speed_bias_reference": {
                "source_file": "results/02_speed_validation.json",
                "r_all_moving": sv["v_seg_vs_reported_avg_all_moving"]["pearson_r"],
                "r_positive_reported_speed": sv["v_seg_vs_reported_avg_positive_reported_speed"]["pearson_r"],
                "bias_vseg_minus_reported_kmh": sv["v_seg_vs_reported_avg_all_moving"]["bias_vseg_minus_reported_kmh"],
                "explanation": (
                    "Stream computes arithmetic mean of reported GPS speed on moving pings (speed > 0), "
                    "whereas Batch computes space-mean speed sum(dist)/sum(dt) over moving segments. "
                    "Per S2.2, v_seg vs reported speed has r=0.9298 (speed>0) and bias=+0.8492 km/h, "
                    "plus arithmetic mean weights fast pings equally rather than by travel time."
                ),
            },
            "replay_runs": days_out,
            "gate_replay_ge_30min_no_crash_real_metrics": {
                "min_replayed_event_minutes": min_event_span_min,
                "threshold_min_minutes": 30.0,
                "pass": gate_pass,
            },
        },
        script="pipelines/streaming/verify_lambda_consistency.py",
        input_ref="Kafka bus-gps-raw -> Spark Structured Streaming -> PostgreSQL cell_state_history vs data/lake/cell_slot",
        date_range=["2025-04-01", "2025-04-27"],
        filters="slot-aligned 15m windows (:00,:15,:30,:45 ICT), non-terminal v_ff cells, batch >=150m and >=0m",
        rows_in=sum(d["spark_streaming"]["total_input_rows"] for d in days_out),
        runtime_s=round(time.time() - t0, 2),
        git_sha=run_git_sha,
    )
    print(f"[S7.3] DONE | gate_pass={gate_pass} -> results/07_streaming_metrics.json")
    for d in days_out:
        c150 = d["consistency_and_latency"]["lambda_consistency_batch_dist_ge_150m"]
        lat = d["consistency_and_latency"]["e2e_latency_pg_write_minus_replay_window_end"]
        print(
            f"  {d['day']}: in={d['spark_streaming']['total_input_rows']:,}, matched(>=150m)={c150['n_matched_cell_windows']:,}, "
            f"MAE_r={c150['mae_r']}, bias_r={c150['bias_r_stream_minus_batch']}, bias_kmh={c150['bias_kmh_stream_minus_batch']}, "
            f"4class={c150['level_agreement_4class_pct']}%, bin={c150['binary_congested_r_lt_0_6_agreement_pct']}%, lat_p50={lat.get('p50_ms')}ms"
        )


if __name__ == "__main__":
    main()
