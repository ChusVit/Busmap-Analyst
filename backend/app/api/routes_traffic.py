"""
Live Traffic Serving Routes (S8.1).
Reads live cell states directly from PostgreSQL `live_cell_state` populated by
Spark Structured Streaming (`pipelines/streaming/speed_layer.py`).
All timestamps are returned as ISO-8601 with explicit +07:00 offset plus integer Unix epoch.
Returns HTTP 503 when PostgreSQL is unavailable or `live_cell_state` has no rows.
"""
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.database import get_db
from app.services.analytics_service import get_cell_names_map, make_source_meta

router = APIRouter(prefix="/api/v1/traffic", tags=["Traffic Live"])

ICT = timezone(timedelta(hours=7))


def _to_ict_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(ICT).isoformat()


def _to_epoch(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


@router.get("/live")
def get_live_traffic(db: Session = Depends(get_db)) -> Dict[str, Any]:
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

    names = get_cell_names_map()
    cells: List[Dict[str, Any]] = []
    level_counts: Dict[str, int] = {}
    conf_counts: Dict[str, int] = {}
    speed_sum = 0.0
    bus_sum = 0
    latest_ws: datetime | None = None
    latest_ing: datetime | None = None

    for row in rows:
        cid = str(row["cell_id"])
        ws: datetime = row["window_start"]
        we: datetime = row["window_end"]
        ing: datetime = row["ingested_at"]
        lvl = str(row["congestion_level"])
        conf = str(row["confidence"])
        sv = float(row["stream_v_kmh"])
        nb = int(row["n_buses"])

        level_counts[lvl] = level_counts.get(lvl, 0) + 1
        conf_counts[conf] = conf_counts.get(conf, 0) + 1
        speed_sum += sv
        bus_sum += nb

        if latest_ws is None or ws > latest_ws:
            latest_ws = ws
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
                "n_pings": int(row["n_pings"]),
                "confidence": conf,
                "ingested_at": _to_ict_iso(ing),
                "e2e_latency_ms": float(row["e2e_latency_ms"]) if row["e2e_latency_ms"] is not None else None,
            }
        )

    n_cells = len(cells)
    return {
        "_meta": {
            "source": make_source_meta("postgres://hcmc_traffic/live_cell_state"),
            "row_count": n_cells,
        },
        "summary": {
            "n_cells": n_cells,
            "avg_speed_kmh": round(speed_sum / n_cells, 2),
            "sum_cell_buses": bus_sum,
            "by_level": level_counts,
            "by_confidence": conf_counts,
            "latest_window_start": _to_ict_iso(latest_ws) if latest_ws else None,
            "latest_window_start_epoch": _to_epoch(latest_ws) if latest_ws else None,
            "latest_ingested_at": _to_ict_iso(latest_ing) if latest_ing else None,
            "replay_date_vn": cells[0]["date_vn"],
        },
        "cells": cells,
    }
