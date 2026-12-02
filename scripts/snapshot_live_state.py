"""
S9.2c / S10.1 — Capture verified PostgreSQL `live_cell_state` snapshot into
`results/08_live_snapshot.json` with full `_meta` provenance so Phase 8/9 reports
and slides cite live replay metrics strictly from `results/`.
"""
from __future__ import annotations

import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict

import psycopg2

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import write_result

ICT = timezone(timedelta(hours=7))


def _ensure_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def main() -> None:
    t0 = time.time()
    cfg = load_config()
    stale_min = int(cfg["serving"]["live_staleness_minutes"])

    pg_user = os.environ.get("PGUSER") or os.environ.get("USER") or "postgres"
    conn = psycopg2.connect(dbname="hcmc_traffic", user=pg_user, host="localhost", port=5432)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT cell_id, date_vn, window_start, window_end,
                       stream_v_kmh, v_ff_kmh, r_stream, congestion_level,
                       n_buses, n_pings, confidence
                FROM live_cell_state
                """
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    if not rows:
        raise RuntimeError("live_cell_state is empty; run `make replay DAY=2025-04-27` first.")

    max_we = max(_ensure_utc(r[3]) for r in rows)
    latest_row = max(rows, key=lambda r: _ensure_utc(r[3]))
    latest_date = str(latest_row[1])
    cutoff = max_we - timedelta(minutes=stale_min)

    by_date: Dict[str, int] = {}
    age_buckets: Dict[str, Dict[str, Any]] = {
        "fresh_le_staleness": {"n_cells": 0, "sum_pings": 0, "weighted_v_num": 0.0},
        "stale_15_to_60m": {"n_cells": 0, "sum_pings": 0, "weighted_v_num": 0.0},
        "stale_gt_60m": {"n_cells": 0, "sum_pings": 0, "weighted_v_num": 0.0},
        "other_date": {"n_cells": 0, "sum_pings": 0, "weighted_v_num": 0.0},
    }
    by_level: Dict[str, int] = {}
    by_conf: Dict[str, int] = {}
    latest_ws = None

    for cid, dvn, ws, we, sv, vff, rs, lvl, nb, npings, conf in rows:
        dvn_s = str(dvn)
        by_date[dvn_s] = by_date.get(dvn_s, 0) + 1
        ws_u = _ensure_utc(ws)
        we_u = _ensure_utc(we)
        age_m = (max_we - we_u).total_seconds() / 60.0
        sv_f = float(sv)
        np_i = int(npings)

        if dvn_s != latest_date:
            bkey = "other_date"
        elif we_u >= cutoff:
            bkey = "fresh_le_staleness"
            by_level[str(lvl)] = by_level.get(str(lvl), 0) + 1
            by_conf[str(conf)] = by_conf.get(str(conf), 0) + 1
            if latest_ws is None or ws_u > latest_ws:
                latest_ws = ws_u
        elif age_m <= 60.0:
            bkey = "stale_15_to_60m"
        else:
            bkey = "stale_gt_60m"

        age_buckets[bkey]["n_cells"] += 1
        age_buckets[bkey]["sum_pings"] += np_i
        age_buckets[bkey]["weighted_v_num"] += sv_f * np_i

    buckets_out = {}
    for k, v in age_buckets.items():
        sp = v["sum_pings"]
        buckets_out[k] = {
            "n_cells": v["n_cells"],
            "sum_pings": sp,
            "ping_weighted_v_kmh": round(v["weighted_v_num"] / sp, 2) if sp > 0 else None,
        }

    fresh = buckets_out["fresh_le_staleness"]
    n_fresh = fresh["n_cells"]
    n_excluded = len(rows) - n_fresh
    n_congested_severe = by_level.get("congested", 0) + by_level.get("severe", 0)

    payload = {
        "replay_date_vn": latest_date,
        "live_staleness_minutes": stale_min,
        "screenshot_ref": "results/figures/08_dashboard_live_replay_20250427.png",
        "total_rows_in_table": len(rows),
        "by_date_vn": by_date,
        "by_age_bucket": buckets_out,
        "fresh_summary": {
            "n_cells_fresh": n_fresh,
            "n_cells_excluded_stale": n_excluded,
            "n_cells_other_date": buckets_out["other_date"]["n_cells"],
            "ping_weighted_speed_kmh": fresh["ping_weighted_v_kmh"],
            "total_pings_fresh": fresh["sum_pings"],
            "n_congested_or_severe": n_congested_severe,
            "by_level": by_level,
            "by_confidence": by_conf,
            "latest_window_start_ict": latest_ws.astimezone(ICT).isoformat() if latest_ws else None,
            "latest_window_end_ict": max_we.astimezone(ICT).isoformat(),
        },
    }

    out = write_result(
        "08_live_snapshot.json",
        payload,
        script="scripts/snapshot_live_state.py",
        input_ref="postgres://localhost:5432/hcmc_traffic/live_cell_state",
        date_range=[latest_date, latest_date],
        filters=f"date_vn == latest_date AND window_end >= max(window_end) - {stale_min} min",
        rows_in=len(rows),
        runtime_s=round(time.time() - t0, 3),
    )
    print(f"[S9.2c] Wrote {out}: fresh={n_fresh}, stale={n_excluded}, other_date={buckets_out['other_date']['n_cells']}, v={fresh['ping_weighted_v_kmh']} km/h")


if __name__ == "__main__":
    main()
