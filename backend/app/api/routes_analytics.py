"""
Serving Layer Analytics Routes.
Strictly reads from `results/` JSON artifacts produced by Batch Spark jobs.
Returns HTTP 503 when results have not been generated yet (Phase 1-6).
"""
from typing import Any, Dict
from fastapi import APIRouter, HTTPException

from app.services.analytics_service import ResultNotGeneratedError, load_result_json

router = APIRouter(prefix="/api/v1/analytics", tags=["Analytics & Insights"])


def _read_or_503(relative_path: str) -> Dict[str, Any]:
    try:
        return load_result_json(relative_path)
    except ResultNotGeneratedError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/data-profile")
def data_profile() -> Dict[str, Any]:
    return _read_or_503("01_data_profile.json")


@router.get("/etl-funnel")
def etl_funnel() -> Dict[str, Any]:
    return _read_or_503("02_etl_funnel.json")


@router.get("/coverage")
def coverage() -> Dict[str, Any]:
    return _read_or_503("03_coverage.json")


@router.get("/rq1/time-of-day")
def rq1_time_of_day() -> Dict[str, Any]:
    return _read_or_503("rq1/time_of_day_profile.json")


@router.get("/rq2/metrics")
def rq2_metrics() -> Dict[str, Any]:
    return _read_or_503("rq2/metrics.json")


@router.get("/rq3/hotspots")
def rq3_hotspots() -> Dict[str, Any]:
    return _read_or_503("rq3/hotspots.json")


@router.get("/rq4/events")
def rq4_events() -> Dict[str, Any]:
    return _read_or_503("rq4/events.json")


@router.get("/streaming-metrics")
def streaming_metrics() -> Dict[str, Any]:
    return _read_or_503("07_streaming_metrics.json")
