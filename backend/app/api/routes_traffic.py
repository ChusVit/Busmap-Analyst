from typing import Any, Dict, List, Optional
from fastapi import APIRouter, HTTPException, Query

from app.schemas.traffic import BusProbeDTO, CorridorDetailResponse
from app.services.hcmc_network import CORRIDOR_MAP
from app.services.replay_manager import replay_manager

router = APIRouter(prefix="/api/v1/traffic", tags=["Traffic Real-Time"])


@router.get("/live")
def get_live_traffic(
    route: Optional[str] = Query(default=None, description="Filter corridors by bus route number (e.g. 152, 93)"),
) -> Dict[str, Any]:
    """Returns live HCMC corridor congestion & +15m/+30m forecasts as GeoJSON FeatureCollection."""
    return {
        "replay": replay_manager.get_status().model_dump(),
        "geojson": replay_manager.build_geojson(route_filter=route),
    }


@router.get("/buses", response_model=List[BusProbeDTO])
def get_live_buses(
    route: Optional[str] = Query(default=None, description="Filter bus probes by route number"),
) -> List[BusProbeDTO]:
    """Returns live animated bus probe GPS positions with dwell-time status."""
    buses = replay_manager.latest_buses
    if route:
        return [b for b in buses if b.route_no == route]
    return buses


@router.get("/routes")
def list_bus_routes() -> Dict[str, List[str]]:
    """Lists all active bus route numbers served across the monitored corridors."""
    routes = sorted(
        {r for spec in CORRIDOR_MAP.values() for r in spec.bus_routes},
        key=lambda x: (int("".join(ch for ch in x if ch.isdigit()) or "999"), x),
    )
    return {"routes": routes}


@router.get("/corridors/{corridor_id}", response_model=CorridorDetailResponse)
def get_corridor_detail(corridor_id: str) -> CorridorDetailResponse:
    """Returns detailed speed trend (2h lookback + 30m forecast) and less-congested nearby alternatives."""
    spec = CORRIDOR_MAP.get(corridor_id)
    if spec is None:
        raise HTTPException(status_code=404, detail=f"Corridor '{corridor_id}' not found")

    metric = next((m for m in replay_manager.latest_metrics if m.corridor_id == corridor_id), None)
    if metric is None:
        raise HTTPException(status_code=503, detail="Live metrics not initialized yet")

    trend = replay_manager.engine.build_trend_series(
        spec=spec,
        current_metric=metric,
        sim_hour=replay_manager.sim_hour,
        scenario=replay_manager.scenario,
    )

    alternatives = []
    for n_id in spec.neighbors:
        n_metric = next((m for m in replay_manager.latest_metrics if m.corridor_id == n_id), None)
        if n_metric:
            alternatives.append(
                {
                    "corridor_id": n_metric.corridor_id,
                    "name": n_metric.name,
                    "current_speed_kmh": n_metric.current_speed_kmh,
                    "congestion_level": n_metric.congestion_level,
                    "speed_ratio": n_metric.speed_ratio,
                }
            )
    alternatives.sort(key=lambda x: x["speed_ratio"], reverse=True)

    return CorridorDetailResponse(
        corridor=metric,
        trend=trend,
        nearby_alternatives=alternatives,
    )
