export type CongestionLevel = 'free_flow' | 'moderate' | 'congested' | 'severe';
export type HorizonType = 'now' | '15m' | '30m';
export type ScenarioType = 'weekday_rush' | 'parade_apr27' | 'heavy_rain';

export interface BusProbe {
  vehicle_id: string;
  route_no: string;
  corridor_id: string;
  lat: number;
  lng: number;
  speed_kmh: number;
  heading: number;
  is_dwell: boolean;
}

export interface CorridorMetric {
  corridor_id: string;
  name: string;
  district: string;
  bus_routes: string[];
  free_flow_speed: number;
  length_km: number;
  center_lat: number;
  center_lng: number;
  is_parade_zone: boolean;
  is_metro_feeder: boolean;
  current_speed_kmh: number;
  speed_ratio: number;
  congestion_level: CongestionLevel;
  active_bus_count: number;
  confidence: 'high' | 'medium' | 'low';
  forecast_15m_speed: number;
  forecast_15m_level: CongestionLevel;
  forecast_30m_speed: number;
  forecast_30m_level: CongestionLevel;
  dwell_filtered_cnt: number;
  advisory: string;
}

export interface CorridorGeoJSON {
  type: 'FeatureCollection';
  features: Array<{
    type: 'Feature';
    id: string;
    geometry: {
      type: 'LineString';
      coordinates: number[][];
    };
    properties: CorridorMetric;
  }>;
}

export interface ReplayStatus {
  is_playing: boolean;
  speed_multiplier: number;
  scenario: ScenarioType;
  sim_time_vn: string;
  sim_hour: number;
  records_processed: number;
  throughput_rps: number;
  dwell_filtered_total: number;
  swapped_coords_fixed: number;
  active_buses_total: number;
  congested_corridors: number;
  severe_corridors: number;
  avg_city_speed_kmh: number;
}

export interface TrendPoint {
  time_label: string;
  actual_speed: number | null;
  historical_baseline: number;
  forecast_speed: number | null;
}

export interface CorridorDetail {
  corridor: CorridorMetric;
  trend: TrendPoint[];
  nearby_alternatives: Array<{
    corridor_id: string;
    name: string;
    current_speed_kmh: number;
    congestion_level: CongestionLevel;
    speed_ratio: number;
  }>;
}

export interface LiveFramePayload {
  type: string;
  replay: ReplayStatus;
  geojson: CorridorGeoJSON;
  buses: BusProbe[];
}

export interface ActiveTripOverlay {
  route_no: string;
  route_name: string;
  congestion_level: CongestionLevel;
  origin: { name: string; lat: number; lng: number };
  destination: { name: string; lat: number; lng: number };
  path_coordinates: number[][];
  walk_origin_coords: number[][];
  walk_dest_coords: number[][];
}

export const CONGESTION_COLORS: Record<CongestionLevel, string> = {
  free_flow: '#10b981', // Emerald Green
  moderate: '#f59e0b',  // Amber Yellow
  congested: '#f97316', // Orange (< 0.6x)
  severe: '#ef4444',    // Red (< 0.4x)
};

export const CONGESTION_LABELS: Record<CongestionLevel, string> = {
  free_flow: 'Thông thoáng',
  moderate: 'Di chuyển chậm',
  congested: 'Ùn ứ / Kẹt xe',
  severe: 'Kẹt nghiêm trọng',
};
