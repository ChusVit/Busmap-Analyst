from typing import Any, Dict
from fastapi import APIRouter

from app.services.analytics_service import (
    get_analytics_overview,
    get_model_benchmark,
    get_parade_case_study,
    get_pipeline_story,
)

router = APIRouter(prefix="/api/v1/analytics", tags=["Analytics & Insights"])


@router.get("/overview")
def analytics_overview() -> Dict[str, Any]:
    return get_analytics_overview()


@router.get("/parade-case-study")
def parade_case_study() -> Dict[str, Any]:
    return get_parade_case_study()


@router.get("/model-benchmark")
def model_benchmark() -> Dict[str, Any]:
    return get_model_benchmark()


@router.get("/pipeline-story")
def pipeline_story() -> Dict[str, Any]:
    return get_pipeline_story()
