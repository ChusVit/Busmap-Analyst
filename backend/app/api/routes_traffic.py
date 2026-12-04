"""
Live & Historical Traffic Serving Routes (S8.1b + S11.2).
- `GET /api/v1/traffic/live` reads PostgreSQL `live_cell_state` with freshness filter.
- `GET /api/v1/traffic/history/runs` lists available replay runs in `cell_state_history`.
- `GET /api/v1/traffic/history?run_id=&window_start=` returns the exact cell snapshot for
  that window using the EXACT same KPI calculation rule (ping-weighted avg speed) as `/live`.
"""
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.database import get_db
from app.services.analytics_service import (
    get_cell_names_map,
    get_project_config,
    make_source_meta,
)

router = APIRouter(prefix="/api/v1/traffic", tags=["Traffic Live & History"])

ICT = timezone(timedelta(hours=7))


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _to_ict_iso(dt: datetime) -> str:
    return _ensure_utc(dt).astimezone(ICT).isoformat()


def _to_epoch(dt: datetime) -> int:
    return int(_ensure_utc(dt).timestamp())


def _parse_window_start(raw: str) -> datetime:
    s = str(raw).strip()
    if s.isdigit():
        return datetime.fromtimestamp(int(s), tz=timezone.utc)
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ICT)
        return dt.astimezone(timezone.utc)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid window_start format '{raw}' (use ISO-8601 or Unix epoch seconds)",
        ) from exc


def _build_traffic_payload(
    rows: List[Any],
    *,
    source_uri: str,
    staleness_min: int,
    n_excluded_stale: int,
    replay_date_vn: str,
    mode: str,
    run_id: Optional[str] = None,
) -> Dict[str, Any]:
    names = get_cell_names_map()
    cells: List[Dict[str, Any]] = []
    level_counts: Dict[str, int] = {}
    conf_counts: Dict[str, int] = {}
    weighted_speed_num = 0.0
    total_pings_fresh = 0
    bus_sum = 0
    latest_ws: Optional[datetime] = None
    latest_we: Optional[datetime] = None
    latest_ing: Optional[datetime] = None

    for row in rows:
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

    summary: Dict[str, Any] = {
        "mode": mode,
        "run_id": run_id,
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
        "replay_date_vn": replay_date_vn,
    }

    return {
        "_meta": {
            "source": make_source_meta(source_uri),
            "row_count": n_fresh,
        },
        "summary": summary,
        "cells": cells,
    }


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

    return _build_traffic_payload(
        fresh_rows,
        source_uri="postgres://hcmc_traffic/live_cell_state",
        staleness_min=staleness_min,
        n_excluded_stale=n_excluded_stale,
        replay_date_vn=latest_date_vn,
        mode="live",
        run_id=None,
    )


@router.get("/history/runs")
def get_history_runs(db: Session = Depends(get_db)) -> Dict[str, Any]:
    try:
        rows = db.execute(
            text(
                """
                SELECT
                    run_id,
                    date_vn,
                    window_start
                FROM cell_state_history
                GROUP BY run_id, date_vn, window_start
                ORDER BY run_id, date_vn, window_start
                """
            )
        ).mappings().all()
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"PostgreSQL cell_state_history unavailable: {exc.__class__.__name__}",
        ) from exc

    grouped: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        rid = str(r["run_id"])
        dvn = str(r["date_vn"])
        ws = _ensure_utc(r["window_start"])
        key = f"{rid}|{dvn}"
        if key not in grouped:
            grouped[key] = {
                "run_id": rid,
                "date_vn": dvn,
                "windows": [],
            }
        grouped[key]["windows"].append(
            {
                "window_start": _to_ict_iso(ws),
                "window_start_epoch": _to_epoch(ws),
            }
        )

    runs: List[Dict[str, Any]] = []
    for item in grouped.values():
        wins = item["windows"]
        runs.append(
            {
                "run_id": item["run_id"],
                "date_vn": item["date_vn"],
                "first_window_start": wins[0]["window_start"],
                "last_window_start": wins[-1]["window_start"],
                "first_window_start_epoch": wins[0]["window_start_epoch"],
                "last_window_start_epoch": wins[-1]["window_start_epoch"],
                "n_windows": len(wins),
                "windows": wins,
            }
        )

    # Sort with longest / primary demo runs first (s7b_soak_0401, live_demo_2025-04-27, ...)
    runs.sort(key=lambda x: (-x["n_windows"], x["run_id"]))

    return {
        "_meta": {
            "source": make_source_meta("postgres://hcmc_traffic/cell_state_history"),
            "row_count": len(runs),
        },
        "runs": runs,
    }


@router.get("/history")
def get_history_window(
    run_id: str = Query(..., description="Run ID from /api/v1/traffic/history/runs"),
    window_start: str = Query(..., description="Window start ISO-8601 (+07:00) or Unix epoch seconds"),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    cfg = get_project_config()
    staleness_min = int(cfg["serving"]["live_staleness_minutes"])
    ws_utc = _parse_window_start(window_start)

    try:
        raw_rows = db.execute(
            text(
                """
                SELECT
                    id,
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
                FROM cell_state_history
                WHERE run_id = :run_id AND window_start = :ws
                ORDER BY cell_id, ingested_at DESC, id DESC
                """
            ),
            {"run_id": run_id, "ws": ws_utc},
        ).mappings().all()
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"PostgreSQL cell_state_history unavailable: {exc.__class__.__name__}",
        ) from exc

    if not raw_rows:
        raise HTTPException(
            status_code=404,
            detail=f"No cell_state_history rows found for run_id={run_id} window_start={window_start}",
        )

    # Deduplicate per cell_id keeping the latest ingested_at (rows already ordered DESC)
    dedup_rows: List[Any] = []
    seen_cells = set()
    for r in raw_rows:
        cid = str(r["cell_id"])
        if cid in seen_cells:
            continue
        seen_cells.add(cid)
        dedup_rows.append(r)

    date_vn = str(dedup_rows[0]["date_vn"])
    return _build_traffic_payload(
        dedup_rows,
        source_uri=f"postgres://hcmc_traffic/cell_state_history?run_id={run_id}",
        staleness_min=staleness_min,
        n_excluded_stale=0,
        replay_date_vn=date_vn,
        mode="history",
        run_id=run_id,
    )
