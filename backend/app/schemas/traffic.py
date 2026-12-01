from typing import Any, Dict, List, Literal, Optional
from pydantic import BaseModel, Field

CongestionLevel = Literal["free_flow", "moderate", "congested", "severe"]
HorizonType = Literal["now", "15m", "30m"]
ScenarioType = Literal["weekday_rush", "parade_apr27", "heavy_rain"]


class BusProbeDTO(BaseModel):
    vehicle_id: str
    route_no: str
    corridor_id: str
    lat: float
    lng: float
    speed_kmh: float
    heading: float
    is_dwell: bool


class CorridorMetricDTO(BaseModel):
    corridor_id: str
    name: str
    district: str
    bus_routes: List[str]
    free_flow_speed: float
    length_km: float
    center_lat: float
    center_lng: float
    is_parade_zone: bool
    is_metro_feeder: bool
    current_speed_kmh: float
    speed_ratio: float
    congestion_level: CongestionLevel
    active_bus_count: int
    confidence: Literal["high", "medium", "low"]
    forecast_15m_speed: float
    forecast_15m_level: CongestionLevel
    forecast_30m_speed: float
    forecast_30m_level: CongestionLevel
    dwell_filtered_cnt: int
    advisory: str


class TrendPointDTO(BaseModel):
    time_label: str
    actual_speed: Optional[float] = None
    historical_baseline: float
    forecast_speed: Optional[float] = None


class CorridorDetailResponse(BaseModel):
    corridor: CorridorMetricDTO
    trend: List[TrendPointDTO]
    nearby_alternatives: List[Dict[str, Any]]


class ReplayStatusDTO(BaseModel):
    is_playing: bool
    speed_multiplier: int
    scenario: ScenarioType
    sim_time_vn: str
    sim_hour: float
    records_processed: int
    throughput_rps: int
    dwell_filtered_total: int
    swapped_coords_fixed: int
    active_buses_total: int
    congested_corridors: int
    severe_corridors: int
    avg_city_speed_kmh: float


class ReplayControlRequest(BaseModel):
    action: Literal["play", "pause", "reset", "configure"] = "configure"
    speed_multiplier: Optional[int] = Field(default=None, ge=1, le=120)
    scenario: Optional[ScenarioType] = None
    sim_hour: Optional[float] = Field(default=None, ge=5.0, le=22.0)


class LiveFramePayload(BaseModel):
    type: str = "traffic_update"
    replay: ReplayStatusDTO
    geojson: Dict[str, Any]
    buses: List[BusProbeDTO]
