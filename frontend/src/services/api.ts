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
  HistoryRunsResponse,
  LiveCell,
  LiveTrafficResponse,
  RawRouteNetworkGeoJSON,
  RouteDetailResponse,
  RoutePieceLevel,
  RoutesListResponse,
  RouteVehiclePoint,
  RouteVehiclesResponse,
  SlowestSegmentInfo,
  StyledRouteNetworkGeoJSON,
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

export function fetchHistoryRuns(): Promise<HistoryRunsResponse> {
  return fetchJson('/api/v1/traffic/history/runs');
}

export function fetchHistoryWindow(
  runId: string,
  windowStart: string,
): Promise<LiveTrafficResponse> {
  const qs = new URLSearchParams({ run_id: runId, window_start: windowStart });
  return fetchJson(`/api/v1/traffic/history?${qs.toString()}`);
}

export function fetchRoutes(): Promise<RoutesListResponse> {
  return fetchJson('/api/v1/routes');
}

export function fetchRouteNetwork(): Promise<RawRouteNetworkGeoJSON> {
  return fetchJson('/api/v1/routes/network');
}

export function fetchRouteDetail(routeNo: string): Promise<RouteDetailResponse> {
  return fetchJson(`/api/v1/routes/${encodeURIComponent(routeNo)}`);
}

export function fetchRouteVehicles(
  routeNo: string,
  dateVn: string,
  windowStart: string,
): Promise<RouteVehiclesResponse> {
  const qs = new URLSearchParams({ date: dateVn, window_start: windowStart });
  return fetchJson(`/api/v1/routes/${encodeURIComponent(routeNo)}/vehicles?${qs.toString()}`);
}

export function fetchAnalytics<T = any>(subpath: string): Promise<T> {
  return fetchJson(`/api/v1/analytics/${subpath}`);
}

export function fetchActionHotspots(): Promise<any> {
  return fetchJson('/api/v1/action/hotspots');
}

export function fetchActionEvent3004(eventDate = '2025-04-30'): Promise<any> {
  const qs = new URLSearchParams({ event_date: eventDate });
  return fetchJson(`/api/v1/action/event-30-04?${qs.toString()}`);
}

export function fetchActionAnomalies(runId?: string, windowStart?: string): Promise<any> {
  if (runId && windowStart) {
    const qs = new URLSearchParams({ run_id: runId, window_start: windowStart });
    return fetchJson(`/api/v1/action/anomalies?${qs.toString()}`);
  }
  return fetchJson('/api/v1/action/anomalies');
}

export function fetchActionForecast(date = '2025-04-27', slot?: string): Promise<any> {
  const qs = new URLSearchParams({ date });
  if (slot) qs.set('slot', slot);
  return fetchJson(`/api/v1/action/forecast?${qs.toString()}`);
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

const NO_DATA_COLOR = '#94a3b8';

export interface RouteWindowStats {
  totalLengthKm: number;
  observedLengthKm: number;
  severeLengthPct: number;
  avgSpeedKmh: number | null;
  nObservedPieces: number;
  nTotalPieces: number;
  slowestSegments: SlowestSegmentInfo[];
}

export interface RouteArrowGeoJSON {
  type: 'FeatureCollection';
  features: Array<{
    type: 'Feature';
    id: string;
    geometry: {
      type: 'Point';
      coordinates: [number, number];
    };
    properties: {
      bearing: number;
      dir: string;
    };
  }>;
}

export function buildStyledRouteNetwork(
  network: RawRouteNetworkGeoJSON,
  cells: LiveCell[],
  thresholds: ThresholdsConfig | null,
  selectedRoute: string | null,
  hideFreeFlow: boolean,
): {
  geojson: StyledRouteNetworkGeoJSON;
  arrowsGeoJSON: RouteArrowGeoJSON;
  routeStats: RouteWindowStats | null;
} {
  const cellMap = new Map<string, LiveCell>();
  for (const c of cells) {
    cellMap.set(c.cell_id, c);
  }

  const features: StyledRouteNetworkGeoJSON['features'] = [];
  const arrowCandidates: Array<{ lng: number; lat: number; bearing: number; dir: string; n_obs: number }> = [];
  let selTotalLenM = 0;
  let selObsLenM = 0;
  let selSevereLenM = 0;
  let selSpeedWeightedNum = 0;
  let selSpeedWeightedDen = 0;
  let selObsPieces = 0;
  let selTotalPieces = 0;
  const slowestByCell = new Map<string, SlowestSegmentInfo>();

  for (const f of network.features) {
    const p = f.properties;
    const isSel = selectedRoute ? p.routes.includes(selectedRoute) : false;
    // When a specific route is selected, hide all other routes completely so there is zero visual clutter
    if (selectedRoute && !isSel) continue;
    const cell = cellMap.get(p.cell_id);

    let level: RoutePieceLevel = 'no_data';
    let color = NO_DATA_COLOR;
    let baseOpacity = 0.25;
    let sortKey = 0;

    if (cell) {
      const lvl = classifyCongestionLevel(
        cell.r_stream,
        thresholds,
        cell.congestion_level as CongestionLevel,
      );
      level = lvl;
      color = CONGESTION_COLORS[lvl];
      if (lvl === 'free_flow') {
        baseOpacity = hideFreeFlow && !isSel ? 0.16 : 0.55;
      } else {
        baseOpacity = CONGESTION_OPACITY[lvl];
      }
      sortKey = CONGESTION_SORT_KEY[lvl];
    }

    let opacity = baseOpacity;
    if (selectedRoute) {
      if (isSel) {
        sortKey += 10;
        opacity = level === 'no_data' ? 0.65 : level === 'free_flow' ? 0.85 : 0.95;
      } else {
        opacity = 0.06;
      }
    }

    if (isSel) {
      selTotalPieces += 1;
      selTotalLenM += p.length_m;

      // Collect directional arrow candidates only for clear one-way / dominant-direction pieces
      if ((p.dir === 'fwd' || p.dir === 'rev') && typeof p.bearing === 'number') {
        const [[lng0, lat0], [lng1, lat1]] = f.geometry.coordinates;
        arrowCandidates.push({
          lng: (lng0 + lng1) / 2,
          lat: (lat0 + lat1) / 2,
          bearing: p.bearing,
          dir: p.dir,
          n_obs: p.n_obs,
        });
      }

      if (cell) {
        selObsPieces += 1;
        selObsLenM += p.length_m;
        if (level === 'severe') selSevereLenM += p.length_m;
        selSpeedWeightedNum += cell.stream_v_kmh * p.length_m;
        selSpeedWeightedDen += p.length_m;

        const existing = slowestByCell.get(p.cell_id);
        if (!existing || cell.r_stream < existing.r_value) {
          const [[lng0, lat0], [lng1, lat1]] = f.geometry.coordinates;
          slowestByCell.set(p.cell_id, {
            piece_id: p.piece_id,
            cell_id: p.cell_id,
            cell_label: cell.cell_label || p.cell_id,
            speed_kmh: cell.stream_v_kmh,
            v_ff_kmh: cell.v_ff_kmh,
            r_value: cell.r_stream,
            level: level as CongestionLevel,
            center: [(lng0 + lng1) / 2, (lat0 + lat1) / 2],
          });
        }
      }
    }

    features.push({
      type: 'Feature',
      id: p.piece_id,
      geometry: f.geometry,
      properties: {
        piece_id: p.piece_id,
        routes_label: p.routes.join(', '),
        cell_id: p.cell_id,
        cell_label: cell?.cell_label || p.cell_id,
        n_obs: p.n_obs,
        length_m: p.length_m,
        level,
        display_color: color,
        display_opacity: opacity,
        sort_key: sortKey,
        is_selected: isSel ? 1 : 0,
        speed_kmh: cell ? cell.stream_v_kmh : null,
        v_ff_kmh: cell ? cell.v_ff_kmh : null,
        r_value: cell ? cell.r_stream : null,
        n_buses: cell ? cell.n_buses : 0,
        n_pings: cell ? cell.n_pings : 0,
      },
    });
  }

  features.sort((a, b) => a.properties.sort_key - b.properties.sort_key);

  // Spatially thin direction arrows: minimum ~850m (0.008 deg) apart so arrows are airy & readable
  const MIN_ARROW_DIST_DEG_SQ = 0.008 * 0.008;
  arrowCandidates.sort((a, b) => b.n_obs - a.n_obs);
  const keptArrows: Array<{ lng: number; lat: number; bearing: number; dir: string }> = [];
  for (const cand of arrowCandidates) {
    let tooClose = false;
    for (const k of keptArrows) {
      const dlng = cand.lng - k.lng;
      const dlat = cand.lat - k.lat;
      if (dlng * dlng + dlat * dlat < MIN_ARROW_DIST_DEG_SQ) {
        tooClose = true;
        break;
      }
    }
    if (!tooClose) {
      keptArrows.push(cand);
    }
  }

  const arrowsGeoJSON: RouteArrowGeoJSON = {
    type: 'FeatureCollection',
    features: keptArrows.map((a, idx) => ({
      type: 'Feature',
      id: `arr_${idx}`,
      geometry: { type: 'Point', coordinates: [a.lng, a.lat] },
      properties: { bearing: a.bearing, dir: a.dir },
    })),
  };

  let routeStats: RouteWindowStats | null = null;
  if (selectedRoute) {
    const slowest = Array.from(slowestByCell.values())
      .sort((a, b) => a.r_value - b.r_value || a.speed_kmh - b.speed_kmh)
      .slice(0, 3);
    routeStats = {
      totalLengthKm: Number((selTotalLenM / 1000).toFixed(2)),
      observedLengthKm: Number((selObsLenM / 1000).toFixed(2)),
      severeLengthPct: selObsLenM > 0 ? Number(((selSevereLenM / selObsLenM) * 100).toFixed(1)) : 0,
      avgSpeedKmh:
        selSpeedWeightedDen > 0
          ? Number((selSpeedWeightedNum / selSpeedWeightedDen).toFixed(2))
          : null,
      nObservedPieces: selObsPieces,
      nTotalPieces: selTotalPieces,
      slowestSegments: slowest,
    };
  }

  return {
    geojson: { type: 'FeatureCollection', features },
    arrowsGeoJSON,
    routeStats,
  };
}

export function buildRouteVehiclesGeoJSON(vehicles: RouteVehiclePoint[]) {
  return {
    type: 'FeatureCollection' as const,
    features: vehicles.map((v) => ({
      type: 'Feature' as const,
      id: v.vehicle,
      geometry: {
        type: 'Point' as const,
        coordinates: [v.lng, v.lat],
      },
      properties: {
        vehicle: v.vehicle,
        vehicle_short: v.vehicle_short,
        speed_kmh: v.speed_kmh ?? 0,
        datetime_ict: v.datetime_ict,
        cell_id: v.cell_id ?? '',
        assignment_method: v.assignment_method ?? '',
      },
    })),
  };
}
