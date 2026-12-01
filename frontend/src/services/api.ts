import { CorridorDetail, LiveFramePayload, ReplayStatus, ScenarioType } from '../types/traffic';

const API_BASE = '';

export async function fetchLiveTraffic(route?: string): Promise<{ replay: ReplayStatus; geojson: LiveFramePayload['geojson'] }> {
  const qs = route ? `?route=${encodeURIComponent(route)}` : '';
  const res = await fetch(`${API_BASE}/api/v1/traffic/live${qs}`);
  if (!res.ok) throw new Error('Failed to fetch live traffic');
  return res.json();
}

export async function fetchCorridorDetail(corridorId: string): Promise<CorridorDetail> {
  const res = await fetch(`${API_BASE}/api/v1/traffic/corridors/${corridorId}`);
  if (!res.ok) throw new Error('Failed to fetch corridor detail');
  return res.json();
}

export async function fetchRoutes(): Promise<string[]> {
  const res = await fetch(`${API_BASE}/api/v1/traffic/routes`);
  if (!res.ok) return [];
  const data = await res.json();
  return data.routes || [];
}

export async function controlReplay(payload: {
  action?: 'play' | 'pause' | 'reset' | 'configure';
  speed_multiplier?: number;
  scenario?: ScenarioType;
  sim_hour?: number;
}): Promise<ReplayStatus> {
  const res = await fetch(`${API_BASE}/api/v1/replay/control`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error('Failed to control replay');
  return res.json();
}

export async function fetchPlannerPlaces(): Promise<
  Array<{ id: string; name: string; lat: number; lng: number; district: string }>
> {
  const res = await fetch(`${API_BASE}/api/v1/planner/places`);
  if (!res.ok) return [];
  const data = await res.json();
  return data.places || [];
}

export async function planBusTrip(payload: {
  origin_id: string;
  destination_id: string;
  arrive_by: string;
  early_buffer_min: number;
  scenario: ScenarioType;
}): Promise<any> {
  const res = await fetch(`${API_BASE}/api/v1/planner/plan`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: 'Không thể tính toán lộ trình' }));
    throw new Error(err.detail || 'Không thể tính toán lộ trình');
  }
  return res.json();
}

export async function fetchAnalyticsBundle(): Promise<{
  overview: any;
  parade: any;
  benchmark: any;
  pipeline: any;
}> {
  const [overview, parade, benchmark, pipeline] = await Promise.all([
    fetch(`${API_BASE}/api/v1/analytics/overview`).then((r) => r.json()),
    fetch(`${API_BASE}/api/v1/analytics/parade-case-study`).then((r) => r.json()),
    fetch(`${API_BASE}/api/v1/analytics/model-benchmark`).then((r) => r.json()),
    fetch(`${API_BASE}/api/v1/analytics/pipeline-story`).then((r) => r.json()),
  ]);
  return { overview, parade, benchmark, pipeline };
}

export function connectTrafficWebSocket(
  onMessage: (payload: LiveFramePayload) => void,
  onStatusChange?: (connected: boolean) => void
): () => void {
  let ws: WebSocket | null = null;
  let closed = false;
  let retryTimer: number | null = null;

  const connect = () => {
    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${proto}//${window.location.host}/ws/traffic`;
    ws = new WebSocket(wsUrl);

    ws.onopen = () => onStatusChange?.(true);
    ws.onmessage = (evt) => {
      try {
        const data = JSON.parse(evt.data) as LiveFramePayload;
        if (data.type === 'traffic_update') {
          onMessage(data);
        }
      } catch {
        // ignore malformed frames
      }
    };
    ws.onclose = () => {
      onStatusChange?.(false);
      if (!closed) {
        retryTimer = window.setTimeout(connect, 2500);
      }
    };
    ws.onerror = () => ws?.close();
  };

  connect();
  return () => {
    closed = true;
    if (retryTimer) window.clearTimeout(retryTimer);
    ws?.close();
  };
}
