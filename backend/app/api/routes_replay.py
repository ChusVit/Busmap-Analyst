"""
Stream Replay Control Routes (Phase 7).
Placeholder returning HTTP 503 until real Kafka replay producer is connected.
"""
from typing import Any, Dict
from fastapi import APIRouter, HTTPException

router = APIRouter(prefix="/api/v1/replay", tags=["Stream Replay"])


@router.get("/status")
def get_replay_status() -> Dict[str, Any]:
    raise HTTPException(
        status_code=503,
        detail="results not generated yet: real Kafka replay (Phase 7) not started",
    )
