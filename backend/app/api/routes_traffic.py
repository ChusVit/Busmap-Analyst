"""
Live Traffic Serving Routes (S8.1b).
Reads live cell states from PostgreSQL `live_cell_state` populated by
Spark Structured Streaming (`pipelines/streaming/speed_layer.py`).

Freshness filter (REVIEW #7 / Lesson 51):
- Keeps ONLY cells with `date_vn == latest_date_vn` AND
  `window_end >= max(window_end) - serving.live_staleness_minutes`.
- Reports `n_cells_fresh` and `n_cells_excluded_stale`.
- Speed KPI is ping-weighted on fresh cells only:
  `sum(stream_v_kmh * n_pings) / sum(n_pings)` (Lesson 52).
- All timestamps are returned as ISO-8601 with explicit +07:00 offset plus integer Unix epoch.
- Returns HTTP 503 when PostgreSQL is unavailable or `live_cell_state` has no rows.
"""
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.database import get_db
from app.services.analytics_service import (
    get_cell_names_map,
    get_project_config,
    make_source_meta,
)

router = APIRouter(prefix="/api/v1/traffic", tags=["Traffic Live"])

ICT = timezone(timedelta(hours=7))


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _to_ict_iso(dt: datetime) -> str:
    return _ensure_utc(dt).astimezone(ICT).isoformat()


def _to_epoch(dt: datetime) -> int:
    return int(_ensure_utc(dt).timestamp())


@router.get("/live")
def get_live_traffic(db: Session = Depends(get_db)) -> Dict[str, Any]:
    cfg = get_project_config()
    staleness_min = int(cfg["serving"]["live_staleness_minutes"])

    try:
        rows = db.execute(
            text(
                """
                SELECT
                    cell_id,
                    date_vn,
                    window_start,
                    window_end,
                    stream_v_kmh,
                    v_ff_kmh,
                    r_stream,
                    congestion_level,
                    n_buses,
                    n_pings,
                    confidence,
                    ingested_at,
                    e2e_latency_ms
                FROM live_cell_state
                ORDER BY cell_id
                """
            )
        ).mappings().all()
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"PostgreSQL live_cell_state unavailable: {exc.__class__.__name__}",
        ) from exc

    if not rows:
        raise HTTPException(
            status_code=503,
            detail="results not generated yet: live_cell_state table is empty (run make replay)",
        )

    latest_row = max(rows, key=lambda r: _ensure_utc(r["window_end"]))
    max_window_end_utc = _ensure_utc(latest_row["window_end"])
    latest_date_vn = str(latest_row["date_vn"])
    cutoff_utc = max_window_end_utc - timedelta(minutes=staleness_min)

    fresh_rows = [
        r
        for r in rows
        if str(r["date_vn"]) == latest_date_vn and _ensure_utc(r["window_end"]) >= cutoff_utc
    ]
    n_excluded_stale = len(rows) - len(fresh_rows)

    names = get_cell_names_map()
    cells: List[Dict[str, Any]] = []
    level_counts: Dict[str, int] = {}
    conf_counts: Dict[str, int] = {}
    weighted_speed_num = 0.0
    total_pings_fresh = 0
    bus_sum = 0
    latest_ws: datetime | None = None
    latest_we: datetime | None = None
    latest_ing: datetime | None = None

    for row in fresh_rows:
        cid = str(row["cell_id"])
        ws = _ensure_utc(row["window_start"])
        we = _ensure_utc(row["window_end"])
        ing = _ensure_utc(row["ingested_at"])
        lvl = str(row["congestion_level"])
        conf = str(row["confidence"])
        sv = float(row["stream_v_kmh"])
        nb = int(row["n_buses"])
        npings = int(row["n_pings"])

        level_counts[lvl] = level_counts.get(lvl, 0) + 1
        conf_counts[conf] = conf_counts.get(conf, 0) + 1
        weighted_speed_num += sv * npings
        total_pings_fresh += npings
        bus_sum += nb

        if latest_ws is None or ws > latest_ws:
            latest_ws = ws
        if latest_we is None or we > latest_we:
            latest_we = we
        if latest_ing is None or ing > latest_ing:
            latest_ing = ing

        info = names.get(cid)
        label = ""
        if info:
            parts = [p for p in (info.get("road"), info.get("ward"), info.get("district")) if p]
            label = ", ".join(parts) if parts else str(info.get("display_name") or "")

        cells.append(
            {
                "cell_id": cid,
                "cell_label": label,
                "date_vn": str(row["date_vn"]),
                "window_start": _to_ict_iso(ws),
                "window_end": _to_ict_iso(we),
                "window_start_epoch": _to_epoch(ws),
                "window_end_epoch": _to_epoch(we),
                "stream_v_kmh": sv,
                "v_ff_kmh": float(row["v_ff_kmh"]),
                "r_stream": float(row["r_stream"]),
                "congestion_level": lvl,
                "n_buses": nb,
                "n_pings": npings,
                "confidence": conf,
                "ingested_at": _to_ict_iso(ing),
                "e2e_latency_ms": float(row["e2e_latency_ms"]) if row["e2e_latency_ms"] is not None else None,
            }
        )

    n_fresh = len(cells)
    avg_speed_weighted = round(weighted_speed_num / total_pings_fresh, 2) if total_pings_fresh > 0 else 0.0

    return {
        "_meta": {
            "source": make_source_meta("postgres://hcmc_traffic/live_cell_state"),
            "row_count": n_fresh,
        },
        "summary": {
            "n_cells": n_fresh,
            "n_cells_fresh": n_fresh,
            "n_cells_excluded_stale": n_excluded_stale,
            "live_staleness_minutes": staleness_min,
            "avg_speed_kmh": avg_speed_weighted,
            "speed_weighting": "ping_weighted_fresh_only",
            "total_pings_fresh": total_pings_fresh,
            "sum_cell_buses": bus_sum,
            "by_level": level_counts,
            "by_confidence": conf_counts,
            "latest_window_start": _to_ict_iso(latest_ws) if latest_ws else None,
            "latest_window_start_epoch": _to_epoch(latest_ws) if latest_ws else None,
            "latest_window_end": _to_ict_iso(latest_we) if latest_we else None,
            "latest_window_end_epoch": _to_epoch(latest_we) if latest_we else None,
            "latest_ingested_at": _to_ict_iso(latest_ing) if latest_ing else None,
            "replay_date_vn": latest_date_vn,
        },
        "cells": cells,
    }
