"""
Live Traffic Serving Routes (Phase 7/8).
Reads live cell states written to PostgreSQL by Spark Structured Streaming.
Returns HTTP 503 when no live streaming state exists yet (zero simulation fallback).
"""
from typing import Any, Dict
from fastapi import APIRouter, HTTPException

router = APIRouter(prefix="/api/v1/traffic", tags=["Traffic Live"])


@router.get("/live")
def get_live_traffic() -> Dict[str, Any]:
    raise HTTPException(
        status_code=503,
        detail="results not generated yet: live streaming layer (Phase 7) not populated",
    )
