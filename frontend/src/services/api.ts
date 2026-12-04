import {
  ApiMeta,
  classifyCongestionLevel,
  CONGESTION_COLORS,
  CONGESTION_OPACITY,
  CONGESTION_SORT_KEY,
  ConfidenceLevel,
  CongestionLevel,
  GridConfig,
  GridGeoJSON,
  LiveCell,
  LiveTrafficResponse,
  ThresholdsConfig,
} from '../types/traffic';

const API_BASE = ((import.meta as any).env?.VITE_API_BASE_URL as string | undefined) || '';

async function fetchJson<T>(path: string): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`);
  if (!res.ok) {
    let detail = `HTTP ${res.status}`;
    try {
      const body = await res.json();
      if (body?.detail) detail = String(body.detail);
    } catch {
      // ignore non-json error body
    }
    throw new Error(detail);
  }
  return res.json() as Promise<T>;
}

export function fetchThresholds(): Promise<{ _meta: ApiMeta; data: ThresholdsConfig }> {
  return fetchJson('/api/meta/thresholds');
}

export function fetchGridConfig(): Promise<{ _meta: ApiMeta; data: GridConfig }> {
  return fetchJson('/api/meta/grid');
}

export function fetchLiveTraffic(): Promise<LiveTrafficResponse> {
  return fetchJson('/api/v1/traffic/live');
}

export function fetchAnalytics<T = any>(subpath: string): Promise<T> {
  return fetchJson(`/api/v1/analytics/${subpath}`);
}

export function cellIdToPolygonCoords(cellId: string, grid: GridConfig): number[][][] | null {
  const parts = cellId.split('_');
  if (parts.length < 3) return null;
  const row = Number(parts[parts.length - 2]);
  const col = Number(parts[parts.length - 1]);
  if (!Number.isFinite(row) || !Number.isFinite(col)) return null;

  const step = grid.grid_deg_step;
  const lat0 = grid.lat_min + row * step;
  const lat1 = lat0 + step;
  const lng0 = grid.lng_min + col * step;
  const lng1 = lng0 + step;

  return [
    [
      [lng0, lat0],
      [lng1, lat0],
      [lng1, lat1],
      [lng0, lat1],
      [lng0, lat0],
    ],
  ];
}

export function buildLiveCellsGeoJSON(
  cells: LiveCell[],
  grid: GridConfig,
  thresholds?: ThresholdsConfig | null,
  hideFreeFlow = false,
): GridGeoJSON {
  const features: GridGeoJSON['features'] = [];
  for (const c of cells) {
    const coords = cellIdToPolygonCoords(c.cell_id, grid);
    if (!coords) continue;
    const lvl = classifyCongestionLevel(
      c.r_stream,
      thresholds,
      c.congestion_level as CongestionLevel,
    );
    if (hideFreeFlow && lvl === 'free_flow') continue;
    const conf = c.confidence as ConfidenceLevel;
    features.push({
      type: 'Feature',
      id: c.cell_id,
      geometry: { type: 'Polygon', coordinates: coords },
      properties: {
        cell_id: c.cell_id,
        label: c.cell_label || c.cell_id,
        display_color: CONGESTION_COLORS[lvl] || CONGESTION_COLORS.moderate,
        display_opacity: CONGESTION_OPACITY[lvl] ?? CONGESTION_OPACITY.moderate,
        sort_key: CONGESTION_SORT_KEY[lvl] ?? CONGESTION_SORT_KEY.moderate,
        level: lvl,
        confidence: conf,
        speed_kmh: c.stream_v_kmh,
        v_ff_kmh: c.v_ff_kmh,
        r_value: c.r_stream,
        n_buses: c.n_buses,
        n_pings: c.n_pings,
        window_start: c.window_start,
      },
    });
  }
  features.sort((a, b) => a.properties.sort_key - b.properties.sort_key);
  return { type: 'FeatureCollection', features };
}

export function buildHotspotCellsGeoJSON(
  rows: Array<Record<string, any>>,
  grid: GridConfig,
): GridGeoJSON {
  const features: GridGeoJSON['features'] = [];
  for (const r of rows) {
    const cid = String(r.cell_id || '');
    const coords = cellIdToPolygonCoords(cid, grid);
    if (!coords) continue;
    const delayH = Number(r.total_delay_bus_h ?? 0);
    const delaySec = Number(r.delay_per_pass_sec ?? 0);
    const passes = Number(r.n_passes ?? 0);
    features.push({
      type: 'Feature',
      id: cid,
      geometry: { type: 'Polygon', coordinates: coords },
      properties: {
        cell_id: cid,
        label: String(r.cell_label || cid),
        display_color: CONGESTION_COLORS.severe,
        display_opacity: CONGESTION_OPACITY.severe,
        sort_key: CONGESTION_SORT_KEY.severe,
        level: 'severe',
        confidence: 'high',
        speed_kmh: Number(r.mean_v_sm_kmh ?? r.peak_v_sm_kmh ?? 0),
        v_ff_kmh: Number(r.v_ff_kmh ?? 0),
        r_value: Number(r.median_r ?? 0),
        n_buses: passes,
        n_pings: passes,
        window_start: String(r.ff_source || ''),
        extra_metric: `${delayH.toFixed(1)} bus-h · ${delaySec.toFixed(1)} s/lượt`,
      },
    });
  }
  return { type: 'FeatureCollection', features };
}
