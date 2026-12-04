import React, { useEffect, useMemo, useState } from 'react';
import {
  AlertTriangle,
  Calendar,
  Clock,
  Flame,
  Navigation,
  Sparkles,
  TrendingDown,
} from 'lucide-react';
import { TrafficMap } from './TrafficMap';
import {
  fetchActionAnomalies,
  fetchActionEvent3004,
  fetchActionForecast,
  fetchActionHotspots,
} from '../services/api';
import {
  classifyCongestionLevel,
  CONGESTION_COLORS,
  CONGESTION_OPACITY,
  CONGESTION_SORT_KEY,
  GridConfig,
  ThresholdsConfig,
} from '../types/traffic';

type ActionSubTab = 'hotspots' | 'event3004' | 'anomalies' | 'forecast';

interface ActionViewProps {
  grid: GridConfig | null;
  thresholds: ThresholdsConfig | null;
  activeRunId: string;
  activeWindowStart: string | null;
}

export const ActionView: React.FC<ActionViewProps> = ({
  grid,
  thresholds,
  activeRunId,
  activeWindowStart,
}) => {
  const [subTab, setSubTab] = useState<ActionSubTab>('hotspots');
  const [hotspotsSort, setHotspotsSort] = useState<'delay' | 'routes'>('delay');
  const [eventDate, setEventDate] = useState<string>('2025-04-30');
  const [forecastSlot, setForecastSlot] = useState<string>('08:00');
  const [forecastHorizon, setForecastHorizon] = useState<'h1' | 'h2'>('h1');

  const [hotspotsData, setHotspotsData] = useState<any>(null);
  const [eventData, setEventData] = useState<any>(null);
  const [anomaliesData, setAnomaliesData] = useState<any>(null);
  const [forecastData, setForecastData] = useState<any>(null);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  const [highlightedCellId, setHighlightedCellId] = useState<string | null>(null);
  const [selectedPopup, setSelectedPopup] = useState<Record<string, any> | null>(null);
  const [flyToTarget, setFlyToTarget] = useState<{
    center: [number, number];
    zoom?: number;
    ts: number;
  } | null>(null);

  // Load (a) Hotspots
  useEffect(() => {
    fetchActionHotspots()
      .then((res) => setHotspotsData(res))
      .catch((e) => setErrorMsg(String(e.message || e)));
  }, []);

  // Load (b) Event 30/04
  useEffect(() => {
    fetchActionEvent3004(eventDate)
      .then((res) => setEventData(res))
      .catch((e) => setErrorMsg(String(e.message || e)));
  }, [eventDate]);

  // Load (c) Anomalies (follows active live or history window)
  useEffect(() => {
    const runArg = activeRunId !== 'live' ? activeRunId : undefined;
    const wsArg = activeRunId !== 'live' && activeWindowStart ? activeWindowStart : undefined;
    fetchActionAnomalies(runArg, wsArg)
      .then((res) => setAnomaliesData(res))
      .catch((e) => setErrorMsg(String(e.message || e)));
  }, [activeRunId, activeWindowStart]);

  // Load (d) P1 Forecast strictly for test-set 2025-04-27
  useEffect(() => {
    fetchActionForecast('2025-04-27', forecastSlot)
      .then((res) => setForecastData(res))
      .catch((e) => setErrorMsg(String(e.message || e)));
  }, [forecastSlot]);

  const sortedHotspots = useMemo(() => {
    const list: any[] = hotspotsData?.hotspots || [];
    if (hotspotsSort === 'routes') {
      return [...list].sort((a, b) => b.n_routes - a.n_routes || b.delay_per_pass_sec - a.delay_per_pass_sec);
    }
    return list;
  }, [hotspotsData, hotspotsSort]);

  // Build clean circular marker points for the active sub-tab (no blocky squares!)
  const actionPointsGeoJSON = useMemo(() => {
    const features: any[] = [];

    if (subTab === 'hotspots' && hotspotsData?.hotspots) {
      for (const h of hotspotsData.hotspots) {
        if (h.center_lng == null || h.center_lat == null) continue;
        const isTop10 = h.rank <= 10;
        const isSel = highlightedCellId === h.cell_id;
        features.push({
          type: 'Feature',
          id: h.cell_id,
          geometry: { type: 'Point', coordinates: [h.center_lng, h.center_lat] },
          properties: {
            cell_id: h.cell_id,
            label: `#${h.rank} ${h.label}`,
            display_color: isTop10 ? CONGESTION_COLORS.severe : CONGESTION_COLORS.congested,
            display_opacity: isSel ? 1.0 : isTop10 ? 0.92 : 0.78,
            radius: isTop10 ? 7.5 : 5.5,
            sort_key: isSel ? 20 : isTop10 ? 4 : 3,
            is_selected: isSel ? 1 : 0,
            window_start: h.peak_hour_label ? `Giờ hay kẹt: ${h.peak_hour_label}` : '',
            extra_metric: `${h.delay_per_pass_sec} s/lượt · ${h.total_delay_bus_hours} bus-h`,
          },
        });
      }
    } else if (subTab === 'event3004' && eventData) {
      for (const c of eventData.lost_cells || []) {
        if (c.center_lng == null || c.center_lat == null) continue;
        const isSel = highlightedCellId === c.cell_id;
        features.push({
          type: 'Feature',
          id: `lost_${c.cell_id}`,
          geometry: { type: 'Point', coordinates: [c.center_lng, c.center_lat] },
          properties: {
            cell_id: c.cell_id,
            label: c.label,
            display_color: '#7c3aed', // Violet: mất lượt
            display_opacity: isSel ? 1.0 : 0.88,
            radius: 5.5,
            sort_key: isSel ? 20 : 4,
            is_selected: isSel ? 1 : 0,
            window_start: `Ngày ${eventData.event_date} · ${c.zone}`,
            extra_metric: `Mất lượt: ${c.pct_change}% (${c.treat_avg_passes} vs ${c.ctrl_avg_passes} lượt)`,
          },
        });
      }
      for (const c of eventData.surge_cells || []) {
        if (c.center_lng == null || c.center_lat == null) continue;
        const isSel = highlightedCellId === c.cell_id;
        features.push({
          type: 'Feature',
          id: `surge_${c.cell_id}`,
          geometry: { type: 'Point', coordinates: [c.center_lng, c.center_lat] },
          properties: {
            cell_id: c.cell_id,
            label: c.label,
            display_color: '#0284c7', // Sky-700: tăng lượt phân luồng
            display_opacity: isSel ? 1.0 : 0.82,
            radius: 5.0,
            sort_key: isSel ? 20 : 3,
            is_selected: isSel ? 1 : 0,
            window_start: `Ngày ${eventData.event_date} · ${c.zone}`,
            extra_metric: `Tăng lượt phân luồng: +${c.pct_change}% (${c.treat_avg_passes} vs ${c.ctrl_avg_passes} lượt)`,
          },
        });
      }
    } else if (subTab === 'anomalies' && anomaliesData?.anomalies) {
      for (const a of anomaliesData.anomalies) {
        if (a.center_lng == null || a.center_lat == null) continue;
        const isSel = highlightedCellId === a.cell_id;
        features.push({
          type: 'Feature',
          id: a.cell_id,
          geometry: { type: 'Point', coordinates: [a.center_lng, a.center_lat] },
          properties: {
            cell_id: a.cell_id,
            label: a.label,
            display_color: CONGESTION_COLORS.severe,
            display_opacity: isSel ? 1.0 : 0.94,
            radius: 8.0,
            sort_key: isSel ? 20 : 4,
            is_selected: isSel ? 1 : 0,
            window_start: anomaliesData.window_start || '',
            extra_metric: `Bất thường: r=${a.r_stream} vs hist=${a.hist_r} (Δr=${a.delta_r})`,
          },
        });
      }
    } else if (subTab === 'forecast' && forecastData?.cells) {
      for (const c of forecastData.cells) {
        if (c.center_lng == null || c.center_lat == null) continue;
        const predR = forecastHorizon === 'h1' ? Number(c.pred_r_h1) : Number(c.pred_r_h2);
        const lvl = classifyCongestionLevel(predR, thresholds, 'moderate');
        const isSel = highlightedCellId === c.cell_id;
        features.push({
          type: 'Feature',
          id: c.cell_id,
          geometry: { type: 'Point', coordinates: [c.center_lng, c.center_lat] },
          properties: {
            cell_id: c.cell_id,
            label: c.label,
            display_color: CONGESTION_COLORS[lvl],
            display_opacity: isSel ? 1.0 : Math.max(CONGESTION_OPACITY[lvl], 0.55),
            radius: lvl === 'severe' ? 6.5 : lvl === 'congested' ? 5.2 : 4.0,
            sort_key: isSel ? 20 : CONGESTION_SORT_KEY[lvl],
            is_selected: isSel ? 1 : 0,
            window_start: `2025-04-27 ${forecastData.selected_slot} (${forecastHorizon === 'h1' ? '+15m' : '+30m'})`,
            extra_metric: `Dự báo ${forecastHorizon === 'h1' ? '+15m' : '+30m'}: r=${predR.toFixed(2)}`,
          },
        });
      }
    }

    features.sort((a, b) => a.properties.sort_key - b.properties.sort_key);
    return { type: 'FeatureCollection' as const, features };
  }, [subTab, hotspotsData, eventData, anomaliesData, forecastData, forecastHorizon, thresholds, highlightedCellId]);

  const handleFocusCell = (
    cellId: string,
    centerLng: number | null,
    centerLat: number | null,
    popupInfo: Record<string, any>,
  ) => {
    setHighlightedCellId(cellId);
    setSelectedPopup(popupInfo);
    if (centerLng != null && centerLat != null) {
      setFlyToTarget({ center: [centerLng, centerLat], zoom: 15.2, ts: Date.now() });
    }
  };

  const switchSubTab = (next: ActionSubTab) => {
    setSubTab(next);
    setSelectedPopup(null);
    setHighlightedCellId(null);
    setFlyToTarget({ center: [106.6952, 10.7828], zoom: 12.2, ts: Date.now() });
  };

  return (
    <div className="relative w-full h-full">
      <TrafficMap
        geojson={null}
        actionPointsGeoJSON={actionPointsGeoJSON}
        displayMode="cells"
        paradePolygon={eventData?.parade_polygon || grid?.parade_polygon}
        showParadePolygon={subTab === 'event3004' || subTab === 'forecast'}
        flyToTarget={flyToTarget}
      />

      {/* Left Action Panel */}
      <div className="fixed top-20 left-4 z-20 frosted-panel rounded-2xl p-3.5 w-[370px] max-h-[calc(100vh-110px)] flex flex-col gap-2.5 text-xs">
        <div className="grid grid-cols-4 gap-1 bg-slate-100/90 p-1 rounded-xl">
          <button
            onClick={() => switchSubTab('hotspots')}
            className={`py-1.5 px-1 rounded-lg text-[10px] font-bold flex flex-col items-center gap-0.5 transition ${
              subTab === 'hotspots'
                ? 'bg-teal-600 text-white shadow-sm'
                : 'text-slate-600 hover:text-slate-900'
            }`}
          >
            <Flame className="w-3.5 h-3.5" />
            <span>Điểm nóng</span>
          </button>
          <button
            onClick={() => switchSubTab('event3004')}
            className={`py-1.5 px-1 rounded-lg text-[10px] font-bold flex flex-col items-center gap-0.5 transition ${
              subTab === 'event3004'
                ? 'bg-teal-600 text-white shadow-sm'
                : 'text-slate-600 hover:text-slate-900'
            }`}
          >
            <Calendar className="w-3.5 h-3.5" />
            <span>Lễ 30/04</span>
          </button>
          <button
            onClick={() => switchSubTab('anomalies')}
            className={`py-1.5 px-1 rounded-lg text-[10px] font-bold flex flex-col items-center gap-0.5 transition ${
              subTab === 'anomalies'
                ? 'bg-teal-600 text-white shadow-sm'
                : 'text-slate-600 hover:text-slate-900'
            }`}
          >
            <AlertTriangle className="w-3.5 h-3.5" />
            <span>Bất thường</span>
          </button>
          <button
            onClick={() => switchSubTab('forecast')}
            className={`py-1.5 px-1 rounded-lg text-[10px] font-bold flex flex-col items-center gap-0.5 transition ${
              subTab === 'forecast'
                ? 'bg-teal-600 text-white shadow-sm'
                : 'text-slate-600 hover:text-slate-900'
            }`}
          >
            <Sparkles className="w-3.5 h-3.5" />
            <span>Dự báo 27/04</span>
          </button>
        </div>

        {errorMsg && (
          <div className="bg-amber-50 border border-amber-200 text-amber-800 rounded-xl px-2.5 py-1.5 text-[11px]">
            {errorMsg}
          </div>
        )}

        {/* (a) Hotspots */}
        {subTab === 'hotspots' && (
          <div className="flex flex-col gap-2 overflow-hidden flex-1">
            <div className="flex items-center justify-between gap-2">
              <div className="font-bold text-slate-800">
                Top 50 điểm nóng cần xử lý (RQ3)
              </div>
              <select
                value={hotspotsSort}
                onChange={(e) => setHotspotsSort(e.target.value as 'delay' | 'routes')}
                className="bg-white border border-slate-200 rounded-lg px-2 py-0.5 text-[10px] font-semibold text-slate-700"
              >
                <option value="delay">Xếp theo delay/lượt</option>
                <option value="routes">Xếp theo số tuyến đi qua</option>
              </select>
            </div>
            <div className="overflow-y-auto space-y-1.5 pr-1 flex-1">
              {sortedHotspots.map((h: any) => {
                const active = highlightedCellId === h.cell_id;
                return (
                  <button
                    key={h.cell_id}
                    onClick={() =>
                      handleFocusCell(h.cell_id, h.center_lng, h.center_lat, {
                        title: `#${h.rank} ${h.label}`,
                        subtitle: h.cell_id,
                        lines: [
                          `Delay/lượt: ${h.delay_per_pass_sec} s · Tổng: ${h.total_delay_bus_hours} bus-h`,
                          `Số lượt: ${h.n_passes.toLocaleString()} · v_ff: ${h.v_ff_kmh} km/h`,
                          h.peak_hour_label
                            ? `Giờ hay kẹt nhất: ${h.peak_hour_label} (${h.peak_hour_pct_congested}% kẹt)`
                            : 'Giờ hay kẹt: —',
                          `Tuyến đi qua (${h.n_routes}): ${h.routes.length ? h.routes.join(', ') : '—'}`,
                        ],
                      })
                    }
                    className={`w-full text-left rounded-xl p-2.5 border transition ${
                      active
                        ? 'bg-red-50/90 border-red-400 shadow-sm'
                        : 'bg-white/80 hover:bg-teal-50/70 border-slate-200/70'
                    }`}
                  >
                    <div className="flex items-start justify-between gap-2">
                      <div className="font-bold text-slate-900 leading-snug">
                        <span className="text-red-700 mr-1">#{h.rank}</span>
                        {h.label}
                      </div>
                      <Navigation className="w-3.5 h-3.5 text-teal-600 shrink-0 mt-0.5" />
                    </div>
                    <div className="mt-1 flex flex-wrap gap-2 text-[10px] text-slate-600">
                      <span>
                        <b className="text-red-700">{h.delay_per_pass_sec} s</b>/lượt
                      </span>
                      <span>
                        Tổng <b>{h.total_delay_bus_hours}</b> bus-h
                      </span>
                      <span>
                        <b>{h.n_passes.toLocaleString()}</b> lượt
                      </span>
                    </div>
                    {h.peak_hour_label && (
                      <div className="mt-0.5 text-[10px] text-amber-800 flex items-center gap-1">
                        <Clock className="w-3 h-3" />
                        <span>
                          Hay kẹt: <b>{h.peak_hour_label}</b> ({h.peak_hour_pct_congested}% slot kẹt)
                        </span>
                      </div>
                    )}
                    {h.routes.length > 0 && (
                      <div className="mt-1 flex flex-wrap gap-1">
                        {h.routes.slice(0, 6).map((rn: string) => (
                          <span
                            key={rn}
                            className="px-1.5 py-0.5 rounded-md bg-teal-50 border border-teal-200 text-teal-800 text-[9.5px] font-bold"
                          >
                            Tuyến {rn}
                          </span>
                        ))}
                        {h.routes.length > 6 && (
                          <span className="text-[9.5px] text-slate-500">
                            +{h.routes.length - 6} tuyến
                          </span>
                        )}
                      </div>
                    )}
                  </button>
                );
              })}
            </div>
          </div>
        )}

        {/* (b) Event 30/04 */}
        {subTab === 'event3004' && eventData && (
          <div className="flex flex-col gap-2 overflow-hidden flex-1">
            <div className="flex items-center justify-between gap-2">
              <div className="font-bold text-slate-800">Phân luồng lễ 30/04 (RQ4)</div>
              <select
                value={eventDate}
                onChange={(e) => setEventDate(e.target.value)}
                className="bg-white border border-slate-200 rounded-lg px-2 py-0.5 text-[10px] font-semibold text-slate-700"
              >
                {(eventData.available_dates || ['2025-04-30']).map((d: string) => (
                  <option key={d} value={d}>
                    Ngày {d}
                  </option>
                ))}
              </select>
            </div>

            <div className="bg-violet-50/90 border border-violet-200 rounded-xl p-2.5 text-[11px] text-slate-800 leading-relaxed">
              {eventData.conclusion}
            </div>

            <div className="grid grid-cols-2 gap-2 text-center">
              <div className="bg-white/85 rounded-xl p-2 border border-violet-200">
                <div className="text-[10px] text-violet-700 font-bold flex items-center justify-center gap-1">
                  <span className="w-2.5 h-2.5 rounded-sm bg-violet-600 inline-block" />
                  Ô mất lượt
                </div>
                <div className="text-sm font-extrabold text-slate-900">
                  {eventData.lost_cells?.length || 0}
                </div>
              </div>
              <div className="bg-white/85 rounded-xl p-2 border border-sky-200">
                <div className="text-[10px] text-sky-700 font-bold flex items-center justify-center gap-1">
                  <span className="w-2.5 h-2.5 rounded-sm bg-sky-600 inline-block" />
                  Ô tăng lượt detour
                </div>
                <div className="text-sm font-extrabold text-slate-900">
                  {eventData.surge_cells?.length || 0}
                </div>
              </div>
            </div>

            <div className="font-bold text-slate-700 text-[11px]">
              Tuyến bị ảnh hưởng phân luồng ({eventData.affected_routes?.length || 0} tuyến):
            </div>
            <div className="overflow-y-auto space-y-1 pr-1 flex-1">
              {(eventData.affected_routes || []).map((r: any) => (
                <div
                  key={r.route_no}
                  className="bg-white/80 rounded-xl px-2.5 py-1.5 border border-slate-200/70 flex items-center justify-between"
                >
                  <span className="font-bold text-slate-800">Tuyến {r.route_no}</span>
                  <span className="text-[10px] text-slate-600">
                    <b className="text-violet-700">{r.lost_cells}</b> ô mất ·{' '}
                    <b className="text-sky-700">{r.surge_cells}</b> ô tăng
                  </span>
                </div>
              ))}
            </div>
          </div>
        )}

        {/* (c) Rule-based Anomalies */}
        {subTab === 'anomalies' && (
          <div className="flex flex-col gap-2 overflow-hidden flex-1">
            <div className="font-bold text-slate-800 flex items-center gap-1.5">
              <TrendingDown className="w-4 h-4 text-red-700" />
              <span>
                Top {anomaliesData?.anomalies?.length || 0} cảnh báo bất thường
              </span>
            </div>
            <div className="bg-amber-50/95 border border-amber-200 rounded-xl p-2 text-[10.5px] text-amber-900">
              {anomaliesData?.rule_note ||
                'Cảnh báo theo luật (r < hist_r − ngưỡng, n_buses ≥ 2), chưa kiểm chứng ngoài.'}
            </div>
            {anomaliesData && (
              <div className="text-[10px] text-slate-500 font-mono">
                Cửa sổ: {anomaliesData.window_start || '—'} · Đánh giá:{' '}
                {anomaliesData.n_evaluated_cells} ô ({anomaliesData.n_total_anomalies} vượt ngưỡng)
              </div>
            )}
            <div className="overflow-y-auto space-y-1.5 pr-1 flex-1">
              {(anomaliesData?.anomalies || []).length === 0 ? (
                <div className="text-slate-500 italic py-4 text-center">
                  Không có ô nào vượt ngưỡng bất thường trong cửa sổ này.
                </div>
              ) : (
                (anomaliesData?.anomalies || []).map((a: any, idx: number) => (
                  <button
                    key={a.cell_id}
                    onClick={() =>
                      handleFocusCell(a.cell_id, a.center_lng, a.center_lat, {
                        title: `Cảnh báo #${idx + 1} · ${a.label}`,
                        subtitle: a.cell_id,
                        lines: [
                          `r hiện tại: ${a.r_stream} vs lịch sử cùng slot: ${a.hist_r} (Δr = ${a.delta_r})`,
                          `Tốc độ: ${a.stream_v_kmh} / v_ff ${a.v_ff_kmh} km/h · ${a.n_buses} xe`,
                          `Tuyến ảnh hưởng: ${a.routes?.length ? a.routes.join(', ') : '—'}`,
                        ],
                      })
                    }
                    className={`w-full text-left rounded-xl p-2.5 border transition ${
                      highlightedCellId === a.cell_id
                        ? 'bg-red-50 border-red-400'
                        : 'bg-white/80 hover:bg-red-50/50 border-slate-200/70'
                    }`}
                  >
                    <div className="flex items-start justify-between gap-2">
                      <div className="font-bold text-slate-900 leading-snug">
                        <span className="text-red-700 mr-1">#{idx + 1}</span>
                        {a.label}
                      </div>
                      <Navigation className="w-3.5 h-3.5 text-red-700 shrink-0 mt-0.5" />
                    </div>
                    <div className="mt-1 text-[10.5px] text-slate-700">
                      r = <b className="text-red-700">{a.r_stream}</b> vs hist{' '}
                      <b>{a.hist_r}</b> (<b className="text-red-700">Δr {a.delta_r}</b>) ·{' '}
                      {a.n_buses} xe
                    </div>
                    {a.routes?.length > 0 && (
                      <div className="mt-1 flex flex-wrap gap-1">
                        {a.routes.slice(0, 5).map((rn: string) => (
                          <span
                            key={rn}
                            className="px-1.5 py-0.5 rounded-md bg-red-50 border border-red-200 text-red-800 text-[9.5px] font-bold"
                          >
                            Tuyến {rn}
                          </span>
                        ))}
                      </div>
                    )}
                  </button>
                ))
              )}
            </div>
          </div>
        )}

        {/* (d, P1) Forecast +15/+30m strictly on Test Split 2025-04-27 */}
        {subTab === 'forecast' && (
          <div className="flex flex-col gap-2 overflow-hidden flex-1">
            <div className="flex items-center justify-between gap-2">
              <div className="font-bold text-slate-800">Dự báo GBT (27/04 — Tập TEST)</div>
              <div className="flex bg-slate-100 rounded-lg p-0.5 text-[10px] font-bold">
                <button
                  onClick={() => setForecastHorizon('h1')}
                  className={`px-2 py-0.5 rounded-md ${
                    forecastHorizon === 'h1' ? 'bg-teal-600 text-white' : 'text-slate-600'
                  }`}
                >
                  +15p
                </button>
                <button
                  onClick={() => setForecastHorizon('h2')}
                  className={`px-2 py-0.5 rounded-md ${
                    forecastHorizon === 'h2' ? 'bg-teal-600 text-white' : 'text-slate-600'
                  }`}
                >
                  +30p
                </button>
              </div>
            </div>

            <div className="bg-teal-50/90 border border-teal-200 rounded-xl p-2 text-[10.5px] text-teal-900">
              Chỉ chạy trên ngày <b>2025-04-27</b> (thuộc tập <b>TEST</b>, chống leakage — không
              dùng 01/04 tập train).
              {forecastData?.summary && (
                <div className="mt-0.5 font-mono text-[10px]">
                  MAE +15p: <b>{forecastData.summary.mae_h1_15m}</b> · MAE +30p:{' '}
                  <b>{forecastData.summary.mae_h2_30m}</b>
                </div>
              )}
            </div>

            {forecastData?.available_slots && (
              <div className="flex items-center gap-2">
                <span className="text-[11px] font-semibold text-slate-700">Khung giờ (ICT):</span>
                <select
                  value={forecastSlot}
                  onChange={(e) => setForecastSlot(e.target.value)}
                  className="flex-1 bg-white border border-slate-200 rounded-lg px-2 py-1 text-[11px] font-mono font-semibold"
                >
                  {forecastData.available_slots.map((sl: string) => (
                    <option key={sl} value={sl}>
                      2025-04-27 {sl} ICT
                    </option>
                  ))}
                </select>
              </div>
            )}

            <div className="overflow-y-auto space-y-1.5 pr-1 flex-1">
              {(forecastData?.cells || []).slice(0, 25).map((c: any, idx: number) => {
                const pred = forecastHorizon === 'h1' ? c.pred_r_h1 : c.pred_r_h2;
                const act = forecastHorizon === 'h1' ? c.actual_r_h1 : c.actual_r_h2;
                return (
                  <button
                    key={c.cell_id}
                    onClick={() =>
                      handleFocusCell(c.cell_id, c.center_lng, c.center_lat, {
                        title: `Dự báo #${idx + 1} · ${c.label}`,
                        subtitle: c.cell_id,
                        lines: [
                          `Dự báo ${forecastHorizon === 'h1' ? '+15 phút' : '+30 phút'}: r = ${pred}`,
                          act != null ? `Thực tế: r = ${act}` : 'Thực tế: chưa đủ xe kiểm chứng',
                          `r hiện tại: ${c.r_t ?? '—'} · Xe hiện tại: ${c.n_buses_t}`,
                          `Tuyến: ${c.routes?.length ? c.routes.join(', ') : '—'}`,
                        ],
                      })
                    }
                    className={`w-full text-left rounded-xl p-2 border transition ${
                      highlightedCellId === c.cell_id
                        ? 'bg-teal-50 border-teal-400'
                        : 'bg-white/80 hover:bg-teal-50/50 border-slate-200/70'
                    }`}
                  >
                    <div className="flex items-start justify-between gap-2">
                      <div className="font-bold text-slate-900 truncate">{c.label}</div>
                      <Navigation className="w-3.5 h-3.5 text-teal-600 shrink-0" />
                    </div>
                    <div className="mt-0.5 text-[10px] text-slate-600">
                      Dự báo: <b className="text-red-700">r={pred}</b>
                      {act != null && (
                        <span>
                          {' '}
                          · Thực tế: <b>r={act}</b>
                        </span>
                      )}
                    </div>
                  </button>
                );
              })}
            </div>
          </div>
        )}
      </div>

      {/* Selected Action Cell Popup Card */}
      {selectedPopup && (
        <div className="fixed top-20 right-4 z-20 frosted-panel rounded-2xl p-4 w-80 space-y-1.5 text-xs">
          <div className="flex items-start justify-between gap-2">
            <div>
              <div className="font-extrabold text-slate-900">{selectedPopup.title}</div>
              <div className="font-mono text-[10px] text-slate-500">{selectedPopup.subtitle}</div>
            </div>
            <button
              onClick={() => {
                setSelectedPopup(null);
                setHighlightedCellId(null);
              }}
              className="text-slate-400 hover:text-slate-700 font-bold px-1"
            >
              ✕
            </button>
          </div>
          <div className="space-y-1 pt-1 border-t border-slate-200/70 text-[11px] text-slate-700">
            {(selectedPopup.lines || []).map((ln: string, i: number) => (
              <div key={i}>{ln}</div>
            ))}
          </div>
        </div>
      )}
    </div>
  );
};
