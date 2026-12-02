"""
S7.3b — Lambda Consistency Verification & Streaming Metrics Report
(`pipelines/streaming/verify_lambda_consistency.py`).

Compares real Spark Structured Streaming output (PostgreSQL `cell_state_history`)
against Batch Layer output (`data/lake/cell_slot` + `data/lake/baselines/free_flow`)
on aligned 15-minute slot boundaries (:00, :15, :30, :45), non-terminal v_ff cells,
for both:
  1) `all_non_dwell` (primary: avg(speed) on all non-dwell pings including speed=0)
  2) `speed_gt_0_sensitivity` (avg(speed) on non-dwell pings with speed > 0)

Reports:
  - MAE(r), MAE(v), signed bias (stream - batch), Pearson r
  - 4-class agreement & Cohen's kappa
  - Binary congested (r < 0.6) agreement, batch & stream base rates,
    trivial "never congested" agreement, Cohen's kappa, precision/recall/F1
  - Exact input-row accounting (`spark.total_input_rows == producer.pings_sent`)
  - Post-commit ingest-to-serving latency (p50 / p95 / max)
  - State-store memory trajectory & wall-clock stability gate (>= 1800s)

Writes `results/07_streaming_metrics.json`.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import psycopg2
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import write_result

ICT = timezone(timedelta(hours=7))


def _r(val: Optional[float], nd: int = 4) -> Optional[float]:
    if val is None or (isinstance(val, float) and (math.isnan(val) or math.isinf(val))):
        return None
    return round(float(val), nd)


def _pearson(xs: List[float], ys: List[float]) -> Optional[float]:
    n = len(xs)
    if n < 2:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    dx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    dy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if dx == 0.0 or dy == 0.0:
        return None
    return round(num / (dx * dy), 4)


def _cohens_kappa(y_true: List[Any], y_pred: List[Any]) -> Optional[float]:
    n = len(y_true)
    if n == 0:
        return None
    labels = sorted(set(y_true) | set(y_pred))
    po = sum(1 for a, b in zip(y_true, y_pred) if a == b) / n
    pe = 0.0
    for lbl in labels:
        p_t = sum(1 for a in y_true if a == lbl) / n
        p_p = sum(1 for b in y_pred if b == lbl) / n
        pe += p_t * p_p
    if abs(1.0 - pe) < 1e-12:
        return 1.0 if abs(1.0 - po) < 1e-12 else 0.0
    return round((po - pe) / (1.0 - pe), 4)


def _load_batch_aligned(day: str, cfg: Dict[str, Any]) -> Dict[Tuple[str, int], Dict[str, Any]]:
    cs_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"] / f"date_vn={day}"
    ff_dir = REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"
    cbc_csv = REPO_ROOT / "results" / "rq1" / "congestion_by_cell.csv"
    free_min = float(cfg["thresholds"]["free_flow_min"])
    mod_min = float(cfg["thresholds"]["moderate_min"])
    cong_min = float(cfg["thresholds"]["congested_min"])

    terminal_cells = set()
    with cbc_csv.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if str(row.get("is_terminal_cell", "")).lower() == "true":
                terminal_cells.add(str(row["cell_id"]))

    ff_tbl = pq.read_table(str(ff_dir), columns=["cell_id", "v_ff_kmh"])
    ff_map: Dict[str, float] = {}
    for cid, vff in zip(ff_tbl["cell_id"].to_pylist(), ff_tbl["v_ff_kmh"].to_pylist()):
        if vff is not None and str(cid) not in terminal_cells:
            ff_map[str(cid)] = float(vff)

    min_dist_m = float(cfg["thresholds"]["min_cell_slot_dist_m"])
    cs_tbl = pq.read_table(
        str(cs_dir),
        columns=["cell_id", "slot_15m", "v_sm_kmh", "total_dist_m", "n_buses", "is_outage_slot"],
    )
    out: Dict[Tuple[str, int], Dict[str, Any]] = {}
    for cid, slot_id, v_sm, sum_dist, n_b, is_out in zip(
        cs_tbl["cell_id"].to_pylist(),
        cs_tbl["slot_15m"].to_pylist(),
        cs_tbl["v_sm_kmh"].to_pylist(),
        cs_tbl["total_dist_m"].to_pylist(),
        cs_tbl["n_buses"].to_pylist(),
        cs_tbl["is_outage_slot"].to_pylist(),
    ):
        if is_out or v_sm is None or sum_dist is None:
            continue
        cid_s = str(cid)
        v_ff = ff_map.get(cid_s)
        if v_ff is None or v_ff <= 0:
            continue
        r_b = float(v_sm) / v_ff
        lvl = (
            "free_flow" if r_b >= free_min
            else "moderate" if r_b >= mod_min
            else "congested" if r_b >= cong_min
            else "severe"
        )
        out[(cid_s, int(slot_id))] = {
            "v_sm_kmh": float(v_sm),
            "sum_dist_m": float(sum_dist),
            "n_buses": int(n_b),
            "is_reliable": float(sum_dist) >= min_dist_m,
            "v_ff_kmh": float(v_ff),
            "r_batch": float(r_b),
            "level_batch": lvl,
            "is_congested_batch": r_b < mod_min,
        }
    return out


def _load_stream_aligned(
    run_id: str, day: str, dbname: str, user: str, host: str, port: int
) -> Tuple[Dict[Tuple[str, int], Dict[str, Any]], Dict[str, Any]]:
    conn = psycopg2.connect(dbname=dbname, user=user, host=host, port=port)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (cell_id, window_start)
                    cell_id, window_start, window_end,
                    stream_v_kmh, v_ff_kmh, r_stream, congestion_level,
                    stream_v_kmh_pos, r_stream_pos, congestion_level_pos,
                    n_buses, n_pings, confidence
                FROM cell_state_history
                WHERE run_id = %s AND replay_day = %s
                ORDER BY cell_id, window_start, id DESC
                """,
                (run_id, day),
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    aligned: Dict[Tuple[str, int], Dict[str, Any]] = {}
    total_unique_windows = len(rows)
    aligned_windows = 0
    ws_ict_list: List[datetime] = []

    for (
        cid, ws, we, sv, vff, rs, lvl,
        sv_pos, rs_pos, lvl_pos,
        nb, npings, conf,
    ) in rows:
        ws_ict = ws.astimezone(ICT)
        ws_ict_list.append(ws_ict)
        if ws_ict.strftime("%Y-%m-%d") != day:
            continue
        if ws_ict.minute % 15 != 0 or ws_ict.second != 0:
            continue
        slot_id = ws_ict.hour * 4 + (ws_ict.minute // 15)
        aligned_windows += 1
        aligned[(str(cid), slot_id)] = {
            "stream_v_kmh": float(sv),
            "v_ff_kmh": float(vff),
            "r_stream": float(rs),
            "level_stream": str(lvl),
            "is_congested_stream": float(rs) < 0.6,
            "stream_v_kmh_pos": float(sv_pos) if sv_pos is not None else None,
            "r_stream_pos": float(rs_pos) if rs_pos is not None else None,
            "level_stream_pos": str(lvl_pos) if lvl_pos is not None else None,
            "is_congested_stream_pos": (float(rs_pos) < 0.6) if rs_pos is not None else None,
            "n_buses": int(nb),
            "n_pings": int(npings),
            "confidence": str(conf),
        }

    meta_stats = {
        "pg_unique_cell_windows_all_slides": total_unique_windows,
        "pg_aligned_15m_windows": aligned_windows,
        "pg_window_start_ict_min": min(ws_ict_list).isoformat() if ws_ict_list else None,
        "pg_window_start_ict_max": max(ws_ict_list).isoformat() if ws_ict_list else None,
    }
    return aligned, meta_stats


def _compare(
    batch: Dict[Tuple[str, int], Dict[str, Any]],
    stream: Dict[Tuple[str, int], Dict[str, Any]],
    require_reliable: bool,
    use_pos_variant: bool,
) -> Dict[str, Any]:
    abs_r: List[float] = []
    err_r: List[float] = []
    abs_v: List[float] = []
    err_v: List[float] = []
    vb_list: List[float] = []
    vs_list: List[float] = []
    rb_list: List[float] = []
    rs_list: List[float] = []
    lvl_b_list: List[str] = []
    lvl_s_list: List[str] = []
    bin_b_list: List[bool] = []
    bin_s_list: List[bool] = []

    tp = fp = fn = tn = 0
    for k, s in stream.items():
        b = batch.get(k)
        if b is None:
            continue
        if require_reliable and not b["is_reliable"]:
            continue

        if use_pos_variant:
            if s["stream_v_kmh_pos"] is None or s["r_stream_pos"] is None:
                continue
            sv = s["stream_v_kmh_pos"]
            rs = s["r_stream_pos"]
            ls = s["level_stream_pos"]
            cs = bool(s["is_congested_stream_pos"])
        else:
            sv = s["stream_v_kmh"]
            rs = s["r_stream"]
            ls = s["level_stream"]
            cs = bool(s["is_congested_stream"])

        vb = b["v_sm_kmh"]
        rb = b["r_batch"]
        lb = b["level_batch"]
        cb = bool(b["is_congested_batch"])

        dr = rs - rb
        dv = sv - vb
        abs_r.append(abs(dr))
        err_r.append(dr)
        abs_v.append(abs(dv))
        err_v.append(dv)
        vb_list.append(vb)
        vs_list.append(sv)
        rb_list.append(rb)
        rs_list.append(rs)
        lvl_b_list.append(lb)
        lvl_s_list.append(ls)
        bin_b_list.append(cb)
        bin_s_list.append(cs)

        if cb and cs:
            tp += 1
        elif (not cb) and cs:
            fp += 1
        elif cb and (not cs):
            fn += 1
        else:
            tn += 1

    n = len(abs_r)
    if n == 0:
        return {"n_matched_pairs": 0}

    lvl_match = sum(1 for a, b in zip(lvl_b_list, lvl_s_list) if a == b)
    bin_match = tp + tn
    batch_pos = tp + fn
    stream_pos = tp + fp
    prec = tp / stream_pos if stream_pos else 0.0
    rec = tp / batch_pos if batch_pos else 0.0
    f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else 0.0

    return {
        "n_matched_pairs": n,
        "mae_r": _r(sum(abs_r) / n),
        "bias_r_stream_minus_batch": _r(sum(err_r) / n),
        "mae_v_kmh": _r(sum(abs_v) / n),
        "bias_v_kmh_stream_minus_batch": _r(sum(err_v) / n),
        "pearson_r_v": _pearson(vb_list, vs_list),
        "pearson_r_r": _pearson(rb_list, rs_list),
        "level_agreement_4class_pct": _r(100.0 * lvl_match / n, 2),
        "cohens_kappa_4class": _cohens_kappa(lvl_b_list, lvl_s_list),
        "binary_congested_agreement_pct": _r(100.0 * bin_match / n, 2),
        "batch_congested_base_rate_pct": _r(100.0 * batch_pos / n, 2),
        "stream_congested_base_rate_pct": _r(100.0 * stream_pos / n, 2),
        "trivial_never_congested_agreement_pct": _r(100.0 * (n - batch_pos) / n, 2),
        "cohens_kappa_binary": _cohens_kappa(bin_b_list, bin_s_list),
        "binary_tp": tp,
        "binary_fp": fp,
        "binary_fn": fn,
        "binary_tn": tn,
        "binary_precision": _r(prec),
        "binary_recall": _r(rec),
        "binary_f1": _r(f1),
    }


def main() -> None:
    t0 = time.time()
    parser = argparse.ArgumentParser(description="Verify Lambda batch vs stream consistency (S7.3b)")
    parser.add_argument(
        "--run",
        action="append",
        required=True,
        help="Spec: label:run_id:day:producer_stats_json:spark_progress_json",
    )
    parser.add_argument("--pg-db", default="hcmc_traffic")
    parser.add_argument("--pg-user", default=os.environ.get("USER", "huynhxuanquocviet"))
    parser.add_argument("--pg-host", default="localhost")
    parser.add_argument("--pg-port", type=int, default=5432)
    parser.add_argument("--out", default=None)
    args = parser.parse_args()

    cfg = load_config()
    s22_path = REPO_ROOT / "results" / "02_speed_validation.json"
    s22_raw = json.loads(s22_path.read_text(encoding="utf-8"))
    s22 = s22_raw.get("data", s22_raw)
    s22_moving = s22.get("moving_speed_gt_0", s22)

    runs_out: Dict[str, Any] = {}
    all_rows_match = True
    max_wall_runtime_s = 0.0

    for spec in args.run:
        label, run_id, day, prod_path, spark_path = spec.split(":")
        prod = json.loads(Path(prod_path).read_text(encoding="utf-8"))
        sp = json.loads(Path(spark_path).read_text(encoding="utf-8"))

        rows_match = int(sp["total_input_rows"]) == int(prod["pings_sent"])
        if not rows_match:
            all_rows_match = False

        wall_s = float(sp["wall_runtime_s"])
        if wall_s > max_wall_runtime_s:
            max_wall_runtime_s = wall_s

        batch = _load_batch_aligned(day, cfg)
        stream, pg_meta = _load_stream_aligned(
            run_id, day, args.pg_db, args.pg_user, args.pg_host, args.pg_port
        )

        # Strip verbose per-batch arrays when embedding summary in results JSON
        sp_summary = {
            k: v for k, v in sp.items() if k not in ("microbatches", "pg_write_batches")
        }

        runs_out[label] = {
            "run_id": run_id,
            "replay_day": day,
            "producer": prod,
            "spark_streaming": sp_summary,
            "input_row_accounting": {
                "producer_pings_sent": int(prod["pings_sent"]),
                "spark_total_input_rows": int(sp["total_input_rows"]),
                "exact_match": rows_match,
            },
            "postgres_serving": pg_meta,
            "batch_vs_stream_all_non_dwell": {
                "filtered_ge_150m": _compare(batch, stream, require_reliable=True, use_pos_variant=False),
                "unfiltered_all_slots": _compare(batch, stream, require_reliable=False, use_pos_variant=False),
            },
            "batch_vs_stream_speed_gt_0_sensitivity": {
                "filtered_ge_150m": _compare(batch, stream, require_reliable=True, use_pos_variant=True),
                "unfiltered_all_slots": _compare(batch, stream, require_reliable=False, use_pos_variant=True),
            },
        }
        m_all = runs_out[label]["batch_vs_stream_all_non_dwell"]["filtered_ge_150m"]
        m_pos = runs_out[label]["batch_vs_stream_speed_gt_0_sensitivity"]["filtered_ge_150m"]
        print(
            f"[S7.3b] {label} ({day}, wall={wall_s:.1f}s, rows_match={rows_match}):\n"
            f"  [all_non_dwell >=150m] n={m_all.get('n_matched_pairs')}, MAE_r={m_all.get('mae_r')}, "
            f"bias_v={m_all.get('bias_v_kmh_stream_minus_batch')} km/h, "
            f"bin_agree={m_all.get('binary_congested_agreement_pct')}% "
            f"(trivial={m_all.get('trivial_never_congested_agreement_pct')}%, kappa={m_all.get('cohens_kappa_binary')})\n"
            f"  [speed>0 sens  >=150m] n={m_pos.get('n_matched_pairs')}, MAE_r={m_pos.get('mae_r')}, "
            f"bias_v={m_pos.get('bias_v_kmh_stream_minus_batch')} km/h, "
            f"bin_agree={m_pos.get('binary_congested_agreement_pct')}% (kappa={m_pos.get('cohens_kappa_binary')})"
        )

    wall_clock_30m_pass = max_wall_runtime_s >= 1800.0
    payload = {
        "architecture_notes": {
            "kafka_broker": "Apache Kafka 4.4.0 (native Homebrew KRaft)",
            "postgres": "PostgreSQL 16.16 (native Homebrew)",
            "spark_streaming": "PySpark 3.5.3 Structured Streaming (spark-sql-kafka-0-10_2.12:3.5.3)",
            "replay_source": "data/lake/pings (post R1/R2 stateful deduplication; stateful cleaning resides in batch layer)",
            "speed_definition_primary": "avg(speed) across all non-dwell pings (ignition=true, door_up=false, 0 <= speed <= 85 km/h), including speed=0",
            "speed_definition_sensitivity": "avg(speed) across non-dwell pings with speed > 0",
            "timestamp_transport": "unix_timestamp integer epoch -> UTC TIMESTAMPTZ (no local-TZ naive shift)",
            "latency_definition": "ingest_to_serving_latency_post_commit_ms = wall_clock_after_pg_commit - producer_emit_ts_ms",
            "comparison_alignment": "15-minute slot boundaries (:00, :15, :30, :45 ICT), non-terminal v_ff cells",
        },
        "s22_speed_validation_reference": {
            "source_file": "results/02_speed_validation.json",
            "s22_moving_pearson_r": s22_moving.get("pearson_r"),
            "s22_moving_bias_reported_minus_segment_kmh": s22_moving.get("bias_reported_minus_seg_kmh"),
            "s22_moving_mae_kmh": s22_moving.get("mae_kmh"),
            "note": (
                "S2.2 measured reported speed vs segment Σdist/Σdt on moving pings with speed > 0 "
                "(bias +0.85 km/h, r = 0.93). Including speed = 0 non-dwell pings in the primary stream "
                "estimator captures stopped-in-traffic time (at ~10s uniform ping intervals) and avoids "
                "upward bias from dropping speed = 0 pings."
            ),
        },
        "gates": {
            "all_runs_input_rows_equal_producer_sent": all_rows_match,
            "max_wall_runtime_s": round(max_wall_runtime_s, 2),
            "wall_clock_30min_stability_pass": wall_clock_30m_pass,
            "overall_pass": all_rows_match and wall_clock_30m_pass,
        },
        "runs": runs_out,
    }

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    else:
        days_sorted = sorted({r["replay_day"] for r in runs_out.values()})
        out_path = write_result(
            "07_streaming_metrics.json",
            payload,
            script="pipelines/streaming/verify_lambda_consistency.py",
            input_ref="postgres://localhost:5432/hcmc_traffic/cell_state_history + data/lake/cell_slot + data/lake/baselines/free_flow",
            date_range=[days_sorted[0], days_sorted[-1]] if days_sorted else None,
            filters="aligned 15-min slots (:00,:15,:30,:45 ICT), non-terminal v_ff cells, primary >=150m & unfiltered",
            rows_in=sum(r["input_row_accounting"]["spark_total_input_rows"] for r in runs_out.values()),
            runtime_s=round(time.time() - t0, 2),
        )
    print(f"[S7.3b] Wrote {out_path} (overall_pass={payload['gates']['overall_pass']})")


if __name__ == "__main__":
    main()
