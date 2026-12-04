export type CongestionLevel = 'free_flow' | 'moderate' | 'congested' | 'severe';
export type RoutePieceLevel = CongestionLevel | 'no_data';
export type ConfidenceLevel = 'high' | 'medium' | 'low';
export type DisplayMode = 'routes' | 'cells';

export interface SourceMeta {
  file: string;
  git_sha: string;
  config_hash: string;
}

export interface ApiMeta {
  source: SourceMeta;
  row_count?: number;
  generated_at?: string;
}

export interface ThresholdsConfig {
  free_flow_min: number;
  moderate_min: number;
  congested_min: number;
  confidence_high_min_buses: number;
  confidence_medium_min_buses: number;
  min_cell_slot_dist_m?: number;
  terminal_cell_dwell_share?: number;
  min_rank_peak_slots?: number;
  min_rank_peak_bus_km?: number;
}

export interface GridConfig {
  lat_min: number;
  lat_max: number;
  lng_min: number;
  lng_max: number;
  grid_deg_step: number;
  parade_polygon?: Array<[number, number]>;
  parade_ring_buffer_m?: number;
}

export interface LiveCell {
  cell_id: string;
  cell_label: string;
  date_vn: string;
  window_start: string;
  window_end: string;
  window_start_epoch: number;
  window_end_epoch: number;
  stream_v_kmh: number;
  v_ff_kmh: number;
  r_stream: number;
  congestion_level: CongestionLevel;
  n_buses: number;
  n_pings: number;
  confidence: ConfidenceLevel;
  ingested_at: string;
  e2e_latency_ms: number | null;
}

export interface LiveTrafficSummary {
  mode?: 'live' | 'history';
  run_id?: string | null;
  n_cells: number;
  n_cells_fresh: number;
  n_cells_excluded_stale: number;
  live_staleness_minutes: number;
  avg_speed_kmh: number;
  speed_weighting?: string;
  total_pings_fresh?: number;
  sum_cell_buses: number;
  by_level: Record<string, number>;
  by_confidence: Record<string, number>;
  latest_window_start: string | null;
  latest_window_start_epoch: number | null;
  latest_window_end?: string | null;
  latest_window_end_epoch?: number | null;
  latest_ingested_at: string | null;
  replay_date_vn: string;
}

export interface LiveTrafficResponse {
  _meta: ApiMeta;
  summary: LiveTrafficSummary;
  cells: LiveCell[];
}

export interface GridCellFeatureProperties {
  cell_id: string;
  label: string;
  display_color: string;
  display_opacity: number;
  sort_key: number;
  level: CongestionLevel;
  confidence: ConfidenceLevel;
  speed_kmh: number;
  v_ff_kmh: number;
  r_value: number;
  n_buses: number;
  n_pings: number;
  window_start: string;
  extra_metric?: string;
}

export interface GridGeoJSON {
  type: 'FeatureCollection';
  features: Array<{
    type: 'Feature';
    id: string;
    geometry: {
      type: 'Polygon';
      coordinates: number[][][];
    };
    properties: GridCellFeatureProperties;
  }>;
}

export const CONGESTION_COLORS: Record<CongestionLevel, string> = {
  free_flow: '#22c55e',
  moderate: '#facc15',
  congested: '#f97316',
  severe: '#b91c1c',
};

export const CONGESTION_OPACITY: Record<CongestionLevel, number> = {
  free_flow: 0.25,
  moderate: 0.55,
  congested: 0.7,
  severe: 0.9,
};

export const CONGESTION_SORT_KEY: Record<CongestionLevel, number> = {
  free_flow: 1,
  moderate: 2,
  congested: 3,
  severe: 4,
};

export function classifyCongestionLevel(
  rValue: number,
  thresholds?: ThresholdsConfig | null,
  fallback: CongestionLevel = 'moderate',
): CongestionLevel {
  if (!thresholds || !Number.isFinite(rValue)) return fallback;
  if (rValue >= thresholds.free_flow_min) return 'free_flow';
  if (rValue >= thresholds.moderate_min) return 'moderate';
  if (rValue >= thresholds.congested_min) return 'congested';
  return 'severe';
}

export const CONGESTION_LABELS: Record<CongestionLevel, string> = {
  free_flow: 'Thông thoáng',
  moderate: 'Di chuyển chậm',
  congested: 'Ùn tắc',
  severe: 'Kẹt nghiêm trọng',
};

export const CONFIDENCE_BADGE_CLASSES: Record<ConfidenceLevel, string> = {
  high: 'bg-emerald-100 text-emerald-800 border-emerald-200',
  medium: 'bg-amber-100 text-amber-800 border-amber-200',
  low: 'bg-slate-100 text-slate-700 border-slate-200',
};

export interface HistoryWindowEntry {
  window_start: string;
  window_start_epoch: number;
}

export interface HistoryRun {
  run_id: string;
  date_vn: string;
  first_window_start: string;
  last_window_start: string;
  first_window_start_epoch: number;
  last_window_start_epoch: number;
  n_windows: number;
  windows: HistoryWindowEntry[];
}

export interface HistoryRunsResponse {
  _meta: ApiMeta;
  runs: HistoryRun[];
}

export interface RouteSummary {
  route_no: string;
  n_vehicles: number;
  n_single_route_vehicles: number;
  n_assigned_multi_vehicles: number;
  n_weekday_vehicles: number;
  n_normal_weekdays: number;
  network_length_km: number;
  n_pieces: number;
  overall_v_kmh: number | null;
  total_weekday_bus_km: number;
  bbox: [number, number, number, number] | null;
  median_jaccard: number | null;
}

export interface RoutesListResponse {
  _meta: ApiMeta;
  overview: Record<string, any>;
  network_summary: Record<string, any>;
  routes: RouteSummary[];
}

export interface RouteHourlyPoint {
  hour_vn: number;
  v_kmh: number;
  bus_km: number;
  n_segments: number;
  n_days: number;
}

export interface RouteDetailResponse {
  _meta: ApiMeta;
  route: RouteSummary;
  assignment: Record<string, any> | null;
  speed_definition: string;
  hourly_speed: RouteHourlyPoint[];
}

export interface RouteVehiclePoint {
  vehicle: string;
  vehicle_short: string;
  lat: number;
  lng: number;
  datetime: number;
  datetime_ict: string;
  speed_kmh: number | null;
  cell_id: string | null;
  assignment_method: string | null;
  assignment_jaccard: number | null;
}

export interface RouteVehiclesResponse {
  _meta: ApiMeta;
  route_no: string;
  date_vn: string;
  window_start_epoch: number;
  window_end_epoch: number;
  vehicles: RouteVehiclePoint[];
}

export interface RawRoutePieceFeature {
  type: 'Feature';
  properties: {
    piece_id: string;
    routes: string[];
    cell_id: string;
    n_obs: number;
    length_m: number;
    dir?: 'fwd' | 'rev' | 'both';
    bearing?: number;
  };
  geometry: {
    type: 'LineString';
    coordinates: [[number, number], [number, number]];
  };
}

export interface RawRouteNetworkGeoJSON {
  type: 'FeatureCollection';
  _meta?: Record<string, any>;
  features: RawRoutePieceFeature[];
}

export interface StyledRoutePieceProperties {
  piece_id: string;
  routes_label: string;
  cell_id: string;
  cell_label: string;
  n_obs: number;
  length_m: number;
  level: RoutePieceLevel;
  display_color: string;
  display_opacity: number;
  sort_key: number;
  is_selected: number;
  speed_kmh: number | null;
  v_ff_kmh: number | null;
  r_value: number | null;
  n_buses: number;
  n_pings: number;
}

export interface StyledRouteNetworkGeoJSON {
  type: 'FeatureCollection';
  features: Array<{
    type: 'Feature';
    id: string;
    geometry: {
      type: 'LineString';
      coordinates: [[number, number], [number, number]];
    };
    properties: StyledRoutePieceProperties;
  }>;
}

export interface SlowestSegmentInfo {
  piece_id: string;
  cell_id: string;
  cell_label: string;
  speed_kmh: number;
  v_ff_kmh: number;
  r_value: number;
  level: CongestionLevel;
  center: [number, number];
}
