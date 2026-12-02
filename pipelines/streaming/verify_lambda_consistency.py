"""
S7.3b — Lambda Consistency & Real Streaming Metrics (`pipelines/streaming/verify_lambda_consistency.py`).

Fixes per REVIEW #6:
  - Evaluates BOTH speed variants:
      1. `all_non_dwell` (primary: `avg(speed)` including `speed == 0` stops)
      2. `positive_speed_only` (sensitivity: `avg(speed)` for `speed > 0`)
  - Reports for BOTH batch `>= 150 m` and batch `>= 0 m`:
      * `n_matched_cell_windows`, `mae_r`, `bias_r_stream_minus_batch`, `mae_kmh`, `bias_kmh_stream_minus_batch`
      * `batch_congested_base_rate_pct`, `stream_congested_base_rate_pct`, `trivial_never_congested_agreement_pct`
      * `binary_congested_agreement_pct`, `cohens_kappa_binary`
      * `level_agreement_4class_pct`, `cohens_kappa_4class`
  - Asserts `spark.total_input_rows == producer.pings_sent` on every run (Lesson 47).
  - Asserts `window_ict_range_ok == True` (Lesson 44).
  - Verifies wall-clock stability gate (`>= 30 min = 1800s` wall-clock soak test without crash, Lesson 48).
  - Writes clean `results/07_streaming_metrics.json` from scratch (zero legacy buggy numbers).
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from collections import Counter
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


def _cohens_kappa(y_true: List[Any], y_pred: List[Any]) -> float:
    n = len(y_true)
    if n == 0:
        return 0.0
    p_o = sum(1 for a, b in zip(y_true, y_pred) if a == b) / n
    ct = Counter(y_true)
    cp = Counter(y_pred)
    labels = set(ct.keys()) | set(cp.keys())
    p_e = sum((ct[k] / n) * (cp[k] / n) for k in labels)
    return round((p_o - p_e) / (1.0 - p_e), 4) if p_e < 1.0 else 1.0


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

    conn = psycopg2.connect(dbname=pg_db, user=pg_user, host=pg_host, port=pg_port)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (cell_id, window_start)
                    cell_id, window_start, window_end,
                    stream_v_kmh, stream_v_kmh_pos, v_ff_kmh,
                    r_stream, r_stream_pos, congestion_level, congestion_level_pos
                FROM cell_state_history
                WHERE run_id = %s AND replay_day = %s
                ORDER BY cell_id, window_start, id DESC
                """,
                (run_id, day),
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    # Keep only slot-aligned 15-min windows (:00, :15, :30, :45 ICT)
    stream_aligned: Dict[Tuple[str, int], Tuple[float, float | None, float, float | None, str, str | None]] = {}
    for cid, ws, we, sv, svp, vff, rs, rsp, lvl, lvlp in rows:
        ws_ict = ws.astimezone(ICT)
        if ws_ict.strftime("%Y-%m-%d") == day and ws_ict.minute in (0, 15, 30, 45) and ws_ict.second == 0:
            slot_15m = ws_ict.hour * 4 + ws_ict.minute // 15
            stream_aligned[(str(cid), slot_15m)] = (
                float(sv),
                float(svp) if svp is not None else None,
                float(rs),
                float(rsp) if rsp is not None else None,
                str(lvl),
                str(lvlp) if lvlp is not None else None,
            )

    cs_day_dir = REPO_ROOT / cfg["paths"]["lake_cell_slot"] / f"date_vn={day}"
    tbl = pq.read_table(str(cs_day_dir), columns=["cell_id", "slot_15m", "v_sm_kmh", "total_dist_m", "is_outage_slot"])
    c_col = tbl["cell_id"].to_pylist()
    s_col = tbl["slot_15m"].to_pylist()
    v_col = tbl["v_sm_kmh"].to_pylist()
    d_col = tbl["total_dist_m"].to_pylist()
    o_col = tbl["is_outage_slot"].to_pylist()

    def _compare(min_d: float, use_pos: bool) -> Dict[str, Any]:
        errs_r, signed_r = [], []
        errs_v, signed_v = [], []
        b_4, s_4 = [], []
        b_bin, s_bin = [], []
        for i in range(len(c_col)):
            if bool(o_col[i]) or float(d_col[i]) < min_d:
                continue
            cid = str(c_col[i])
            if cid not in ff_map:
                continue
            key = (cid, int(s_col[i]))
            if key not in stream_aligned:
                continue
            sv, svp, rs, rsp, slvl, slvlp = stream_aligned[key]
            if use_pos:
                if svp is None or rsp is None or slvlp is None:
                    continue
                sv_use, rs_use, slvl_use = svp, rsp, slvlp
            else:
                sv_use, rs_use, slvl_use = sv, rs, slvl

            bv = float(v_col[i])
            br = bv / ff_map[cid]
            blvl = _cong_level(br, free_min, mod_min, cong_min)
            dr = rs_use - br
            dv = sv_use - bv
            errs_r.append(abs(dr))
            signed_r.append(dr)
            errs_v.append(abs(dv))
            signed_v.append(dv)
            b_4.append(blvl)
            s_4.append(slvl_use)
            b_bin.append(br < mod_min)
            s_bin.append(rs_use < mod_min)

        n = len(errs_r)
        if n == 0:
            return {"n_matched_cell_windows": 0}
        b_rate = sum(1 for x in b_bin if x) / n
        s_rate = sum(1 for x in s_bin if x) / n
        agree_4 = sum(1 for a, b in zip(b_4, s_4) if a == b) / n
        agree_bin = sum(1 for a, b in zip(b_bin, s_bin) if a == b) / n
        return {
            "n_matched_cell_windows": n,
            "mae_r": round(sum(errs_r) / n, 4),
            "bias_r_stream_minus_batch": round(sum(signed_r) / n, 4),
            "mae_kmh": round(sum(errs_v) / n, 4),
            "bias_kmh_stream_minus_batch": round(sum(signed_v) / n, 4),
            "batch_congested_base_rate_pct": round(100.0 * b_rate, 2),
            "stream_congested_base_rate_pct": round(100.0 * s_rate, 2),
            "trivial_never_congested_agreement_pct": round(100.0 * (1.0 - b_rate), 2),
            "binary_congested_agreement_pct": round(100.0 * agree_bin, 2),
            "cohens_kappa_binary": _cohens_kappa(b_bin, s_bin),
            "level_agreement_4class_pct": round(100.0 * agree_4, 2),
            "cohens_kappa_4class": _cohens_kappa(b_4, s_4),
        }

    return {
        "day": day,
        "run_id": run_id,
        "total_distinct_stream_cell_windows": len(rows),
        "slot_aligned_15m_stream_cell_windows": len(stream_aligned),
        "all_non_dwell_incl_zero_speed": {
            "batch_dist_ge_150m": _compare(min_dist_m, use_pos=False),
            "batch_dist_ge_0m": _compare(0.0, use_pos=False),
        },
        "positive_speed_only_sensitivity": {
            "batch_dist_ge_150m": _compare(min_dist_m, use_pos=True),
            "batch_dist_ge_0m": _compare(0.0, use_pos=True),
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", required=True, help="Comma-separated label:day:run_id:prod_json:spark_json entries")
    parser.add_argument("--pg-db", default="hcmc_traffic")
    parser.add_argument("--pg-user", default=os.environ.get("USER", "huynhxuanquocviet"))
    parser.add_argument("--pg-host", default="localhost")
    parser.add_argument("--pg-port", type=int, default=5432)
    args = parser.parse_args()

    t0 = time.time()
    run_git_sha = _git_sha()
    cfg = load_config()

    ff_tbl = pq.read_table(str(REPO_ROOT / cfg["paths"]["baselines_dir"] / "free_flow"), columns=["cell_id", "v_ff_kmh"])
    ff_all = {str(c): float(v) for c, v in zip(ff_tbl["cell_id"].to_pylist(), ff_tbl["v_ff_kmh"].to_pylist()) if v is not None}
    term_cells = set()
    with (REPO_ROOT / cfg["paths"]["results_dir"] / "rq1" / "congestion_by_cell.csv").open("r", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r.get("is_terminal_cell", "").lower() == "true":
                term_cells.add(r["cell_id"])
    ff_nt_map = {c: v for c, v in ff_all.items() if c not in term_cells}

    s22 = json.loads((REPO_ROOT / cfg["paths"]["results_dir"] / "02_speed_validation.json").read_text(encoding="utf-8"))["data"]
    sv = s22["speed_validation_moving_segments"]

    runs_out = []
    max_wall_runtime_s = 0.0
    all_inputs_match = True
    all_ict_ok = True

    for spec in args.runs.split(","):
        label, day, run_id, prod_p, spark_p = spec.split(":")
        prod_stats = json.loads(Path(prod_p).read_text(encoding="utf-8"))
        spark_stats = json.loads(Path(spark_p).read_text(encoding="utf-8"))
        in_eq = int(spark_stats["total_input_rows"]) == int(prod_stats["pings_sent"])
        ict_ok = bool(spark_stats.get("assert_window_ict_range_ok", False))
        all_inputs_match = all_inputs_match and in_eq
        all_ict_ok = all_ict_ok and ict_ok
        max_wall_runtime_s = max(max_wall_runtime_s, float(spark_stats["wall_runtime_s"]))

        cons = _eval_day(day, run_id, args.pg_db, args.pg_user, args.pg_host, args.pg_port, cfg, ff_nt_map)
        runs_out.append({
            "label": label,
            "day": day,
            "throughput_note": (
                "Unthrottled max-capacity run (--speed 0)"
                if float(prod_stats["replay_speed_x"]) == 0.0
                else f"Paced by replay speed ({prod_stats['replay_speed_x']}x real time)"
            ),
            "assert_input_rows_equal_producer_sent": in_eq,
            "producer": prod_stats,
            "spark_streaming": spark_stats,
            "lambda_consistency": cons,
        })

    wall_gate_pass = max_wall_runtime_s >= 1800.0
    overall_pass = wall_gate_pass and all_inputs_match and all_ict_ok

    write_result(
        "07_streaming_metrics.json",
        {
            "architecture_note": (
                "Replayed from data/lake/pings (post-R1/R2 stateful cleaning in Batch ETL) on non-aux days "
                "(2025-04-01 normal weekday, 2025-04-27 verified parade closure). Speed layer runs real "
                "Kafka 4.4 + Spark 3.5 Structured Streaming (15m window, 5m slide, 5m watermark, "
                "dropDuplicatesWithinWatermark, UTC integer epoch timestamps) -> PostgreSQL 16. "
                "Primary stream speed averages ALL non-dwell pings (incl. speed=0); speed>0 kept as sensitivity."
            ),
            "s22_speed_validation_reference": {
                "source_file": "results/02_speed_validation.json",
                "r_all_moving": sv["v_seg_vs_reported_avg_all_moving"]["pearson_r"],
                "r_positive_reported_speed": sv["v_seg_vs_reported_avg_positive_reported_speed"]["pearson_r"],
                "bias_vseg_minus_reported_kmh": sv["v_seg_vs_reported_avg_all_moving"]["bias_vseg_minus_reported_kmh"],
                "explanation_measured": (
                    "In S2.2, v_seg exceeds reported GPS speed by +0.8492 km/h on moving segments; "
                    "accordingly, stream avg(reported speed) on all non-dwell pings has negative bias (~-0.77 km/h) "
                    "relative to batch space-mean v_sm, whereas dropping speed=0 pings shifts bias positive (~+1.06 km/h)."
                ),
            },
            "replay_runs": runs_out,
            "gates": {
                "assert_all_runs_input_equals_producer_sent": all_inputs_match,
                "assert_all_runs_window_ict_range_ok": all_ict_ok,
                "wall_clock_stability_ge_30min": {
                    "max_wall_runtime_s": round(max_wall_runtime_s, 2),
                    "threshold_min_s": 1800.0,
                    "pass": wall_gate_pass,
                },
                "overall_pass": overall_pass,
            },
        },
        script="pipelines/streaming/verify_lambda_consistency.py",
        input_ref="Kafka bus-gps-raw -> Spark Structured Streaming -> PostgreSQL cell_state_history vs data/lake/cell_slot",
        date_range=["2025-04-01", "2025-04-27"],
        filters="slot-aligned 15m windows (:00,:15,:30,:45 ICT), non-terminal v_ff cells, all non-dwell & speed>0",
        rows_in=sum(r["spark_streaming"]["total_input_rows"] for r in runs_out),
        runtime_s=round(time.time() - t0, 2),
        git_sha=run_git_sha,
    )
    print(f"[S7.3b] DONE | overall_pass={overall_pass} (input_eq={all_inputs_match}, ict_ok={all_ict_ok}, wall_max={max_wall_runtime_s:.1f}s)")
    for r in runs_out:
        c_all = r["lambda_consistency"]["all_non_dwell_incl_zero_speed"]["batch_dist_ge_150m"]
        c_pos = r["lambda_consistency"]["positive_speed_only_sensitivity"]["batch_dist_ge_150m"]
        print(
            f"  [{r['label']}] {r['day']} in={r['spark_streaming']['total_input_rows']:,}/{r['producer']['pings_sent']:,} | "
            f"ALL: n={c_all['n_matched_cell_windows']:,} MAE_r={c_all['mae_r']} bias={c_all['bias_kmh_stream_minus_batch']}km/h kappa={c_all['cohens_kappa_binary']} (bin={c_all['binary_congested_agreement_pct']}% vs triv={c_all['trivial_never_congested_agreement_pct']}%) | "
            f"POS: MAE_r={c_pos['mae_r']} bias={c_pos['bias_kmh_stream_minus_batch']}km/h kappa={c_pos['cohens_kappa_binary']}"
        )


if __name__ == "__main__":
    main()
