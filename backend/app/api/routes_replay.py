from fastapi import APIRouter

from app.schemas.traffic import ReplayControlRequest, ReplayStatusDTO
from app.services.replay_manager import replay_manager

router = APIRouter(prefix="/api/v1/replay", tags=["Stream Replay Control"])


@router.get("/status", response_model=ReplayStatusDTO)
def get_replay_status() -> ReplayStatusDTO:
    return replay_manager.get_status()


@router.post("/control", response_model=ReplayStatusDTO)
async def control_replay(req: ReplayControlRequest) -> ReplayStatusDTO:
    status = replay_manager.configure(
        action=req.action,
        speed_multiplier=req.speed_multiplier,
        scenario=req.scenario,
        sim_hour=req.sim_hour,
    )
    await replay_manager.broadcast_current_state()
    return status
