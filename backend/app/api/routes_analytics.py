"""
Serving Layer Analytics Routes (S8.1).
Strictly reads from `results/` JSON and CSV artifacts produced by Batch & Streaming pipelines.
Every response includes `_meta.source` (file + git_sha + config_hash).
Returns HTTP 503 when an artifact has not been generated yet.
"""
from typing import Any, Dict, Optional

from fastapi import APIRouter, HTTPException, Query

from app.services.analytics_service import (
    ResultNotGeneratedError,
    load_result_csv,
    load_result_json,
)

router = APIRouter(prefix="/api/v1/analytics", tags=["Analytics & Insights"])


def _read_json_or_503(relative_path: str) -> Dict[str, Any]:
    try:
        return load_result_json(relative_path)
    except ResultNotGeneratedError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


def _read_csv_or_503(
    relative_path: str,
    limit: Optional[int] = None,
    enrich_names: bool = True,
    enrich_ff_source: bool = False,
) -> Dict[str, Any]:
    try:
        return load_result_csv(
            relative_path,
            limit=limit,
            enrich_names=enrich_names,
            enrich_ff_source=enrich_ff_source,
        )
    except ResultNotGeneratedError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/data-profile")
def data_profile() -> Dict[str, Any]:
    return _read_json_or_503("01_data_profile.json")


@router.get("/etl-funnel")
def etl_funnel() -> Dict[str, Any]:
    return _read_json_or_503("02_etl_funnel.json")


@router.get("/speed-validation")
def speed_validation() -> Dict[str, Any]:
    return _read_json_or_503("02_speed_validation.json")


@router.get("/coverage")
def coverage() -> Dict[str, Any]:
    return _read_json_or_503("03_coverage.json")


@router.get("/rq1/time-of-day")
def rq1_time_of_day() -> Dict[str, Any]:
    return _read_json_or_503("rq1/time_of_day_profile.json")


@router.get("/rq1/sensitivity")
def rq1_sensitivity() -> Dict[str, Any]:
    return _read_json_or_503("rq1/sensitivity_threshold.json")


@router.get("/rq1/top-cells")
def rq1_top_cells(limit: Optional[int] = Query(default=None, ge=1)) -> Dict[str, Any]:
    return _read_csv_or_503("rq1/top20_congested_cells.csv", limit=limit, enrich_names=True)


@router.get("/rq1/cells-map")
def rq1_cells_map() -> Dict[str, Any]:
    payload = _read_csv_or_503("rq1/congestion_by_cell.csv", enrich_names=True)
    payload["rows"] = [r for r in payload["rows"] if not r.get("is_terminal_cell")]
    payload["_meta"]["row_count"] = len(payload["rows"])
    return payload


@router.get("/rq2/metrics")
def rq2_metrics() -> Dict[str, Any]:
    return _read_json_or_503("rq2/metrics.json")


@router.get("/rq2/feature-importance")
def rq2_feature_importance() -> Dict[str, Any]:
    return _read_json_or_503("rq2/feature_importance.json")


@router.get("/rq3/hotspots")
def rq3_hotspots(top_n: Optional[int] = Query(default=None, ge=1)) -> Dict[str, Any]:
    summary = _read_json_or_503("rq3/rq3_summary.json")
    top_total = _read_csv_or_503(
        "rq3/top50_by_total_delay.csv",
        limit=top_n,
        enrich_names=True,
        enrich_ff_source=True,
    )
    top_per_pass = _read_csv_or_503(
        "rq3/top50_by_delay_per_pass.csv",
        limit=top_n,
        enrich_names=True,
        enrich_ff_source=True,
    )
    return {
        "_meta": summary["_meta"],
        "data": summary.get("data", summary),
        "top_by_total_delay": top_total["rows"],
        "top_by_delay_per_pass": top_per_pass["rows"],
        "csv_sources": [
            top_total["_meta"]["source"],
            top_per_pass["_meta"]["source"],
        ],
    }


@router.get("/rq4/events")
def rq4_events() -> Dict[str, Any]:
    summary = _read_json_or_503("rq4/rq4_summary.json")
    regime = _read_csv_or_503("rq4/polygon_diversion_regime.csv", enrich_names=False)
    lost = _read_csv_or_503("rq4/detour_lost_cells.csv", enrich_names=True)
    surge = _read_csv_or_503("rq4/detour_surge_cells.csv", enrich_names=True)
    return {
        "_meta": summary["_meta"],
        "data": summary.get("data", summary),
        "diversion_regime_series": regime["rows"],
        "detour_lost_cells": lost["rows"],
        "detour_surge_cells": surge["rows"],
        "csv_sources": [
            regime["_meta"]["source"],
            lost["_meta"]["source"],
            surge["_meta"]["source"],
        ],
    }


@router.get("/streaming-metrics")
def streaming_metrics() -> Dict[str, Any]:
    return _read_json_or_503("07_streaming_metrics.json")
