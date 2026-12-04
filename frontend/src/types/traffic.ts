export type CongestionLevel = 'free_flow' | 'moderate' | 'congested' | 'severe';
export type ConfidenceLevel = 'high' | 'medium' | 'low';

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
  free_flow: '#60a5fa',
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
