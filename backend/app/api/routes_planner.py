from typing import Any, Dict, List
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.schemas.traffic import ScenarioType
from app.services.replay_manager import replay_manager
from app.services.trip_planner import HCMC_PLACES, plan_bus_trip

router = APIRouter(prefix="/api/v1/planner", tags=["Smart Bus Trip Planner"])


class TripPlanRequest(BaseModel):
    origin_id: str = Field(..., description="Origin landmark/hub ID")
    destination_id: str = Field(..., description="Destination landmark/hub ID")
    arrive_by: str = Field(default="08:30", pattern=r"^\d{1,2}:\d{2}$", description="Desired arrival time HH:MM (ICT)")
    early_buffer_min: int = Field(default=10, ge=0, le=30, description="Arrive early safety buffer in minutes")
    scenario: ScenarioType = Field(default="weekday_rush")


@router.get("/places")
def list_places() -> Dict[str, List[Dict[str, Any]]]:
    """Returns popular HCMC bus hubs, universities, and landmarks for the Trip Planner."""
    return {"places": HCMC_PLACES}


@router.post("/plan")
def create_trip_plan(req: TripPlanRequest) -> Dict[str, Any]:
    """
    Calculates recommended bus routes and exact departure time from home
    factoring in real-time & forecasted HCMC congestion, dwell time, and safety buffer.
    """
    try:
        return plan_bus_trip(
            origin_id=req.origin_id,
            destination_id=req.destination_id,
            arrive_by=req.arrive_by,
            early_buffer_min=req.early_buffer_min,
            scenario=req.scenario,
            bus_routes_geo=replay_manager._bus_routes_geo,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
