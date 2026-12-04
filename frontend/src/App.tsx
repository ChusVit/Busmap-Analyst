import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { Activity, BarChart3, Clock, Map as MapIcon, RefreshCw, ShieldAlert } from 'lucide-react';
import { TrafficMap } from './components/TrafficMap';
import { TrafficLegend } from './components/TrafficLegend';
import { InsightsView } from './components/InsightsView';
import {
  buildLiveCellsGeoJSON,
  fetchGridConfig,
  fetchLiveTraffic,
  fetchThresholds,
} from './services/api';
import {
  CONFIDENCE_BADGE_CLASSES,
  CONGESTION_LABELS,
  GridCellFeatureProperties,
  GridConfig,
  LiveTrafficResponse,
  ThresholdsConfig,
} from './types/traffic';

const LIVE_POLL_INTERVAL_MS = 4000;

export default function App() {
  const [activeTab, setActiveTab] = useState<'map' | 'insights'>('map');
  const [thresholds, setThresholds] = useState<ThresholdsConfig | null>(null);
  const [grid, setGrid] = useState<GridConfig | null>(null);
  const [liveData, setLiveData] = useState<LiveTrafficResponse | null>(null);
  const [liveError, setLiveError] = useState<string | null>(null);
  const [selectedCell, setSelectedCell] = useState<GridCellFeatureProperties | null>(null);
  const [hideFreeFlow, setHideFreeFlow] = useState<boolean>(true);
  const [showParadeZone, setShowParadeZone] = useState<boolean>(true);
  const [lastRefreshedAt, setLastRefreshedAt] = useState<string>('');

  useEffect(() => {
    Promise.all([fetchThresholds(), fetchGridConfig()])
      .then(([thRes, gridRes]) => {
        setThresholds(thRes.data);
        setGrid(gridRes.data);
      })
      .catch((err) => setLiveError(String(err.message || err)));
  }, []);

  const loadLive = useCallback(() => {
    fetchLiveTraffic()
      .then((res) => {
        setLiveData(res);
        setLiveError(null);
        setLastRefreshedAt(new Date().toLocaleTimeString('vi-VN'));
      })
      .catch((err) => {
        setLiveError(String(err.message || err));
      });
  }, []);

  useEffect(() => {
    loadLive();
    if (activeTab !== 'map') return;
    const timer = window.setInterval(loadLive, LIVE_POLL_INTERVAL_MS);
    return () => window.clearInterval(timer);
  }, [activeTab, loadLive]);

  const liveGeoJSON = useMemo(() => {
    if (!liveData || !grid) return null;
    return buildLiveCellsGeoJSON(liveData.cells, grid, thresholds, hideFreeFlow);
  }, [liveData, grid, thresholds, hideFreeFlow]);

  const freeFlowCount = useMemo(() => {
    if (!liveData) return 0;
    return liveData.summary.by_level?.free_flow || 0;
  }, [liveData]);

  const congestedCount = useMemo(() => {
    if (!liveData) return 0;
    const by = liveData.summary.by_level || {};
    return (by.congested || 0) + (by.severe || 0);
  }, [liveData]);

  return (
    <div className="relative w-screen h-screen bg-[#F7F8FA] overflow-hidden">
      <header className="fixed top-4 left-4 right-4 z-20 flex flex-wrap items-center justify-between gap-3 pointer-events-none">
        <div className="frosted-panel flex items-center gap-2.5 rounded-2xl px-4 py-2.5 pointer-events-auto">
          <div className="w-8 h-8 rounded-xl bg-teal-600 flex items-center justify-center text-white font-bold text-xs">
            BK
          </div>
          <div>
            <div className="text-sm font-extrabold text-slate-900 leading-tight">
              HCMC Traffic Analytics (CO5135)
            </div>
            <div className="text-[11px] text-teal-700 font-semibold flex items-center gap-1.5">
              <Activity className="w-3 h-3" />
              <span>
                {liveData
                  ? `Live Postgres · Ngày ${liveData.summary.replay_date_vn} · ${liveData.summary.n_cells_fresh} ô mới (${liveData.summary.n_cells_excluded_stale} cũ bị loại)`
                  : 'Lambda Architecture · Batch + Spark Streaming'}
              </span>
            </div>
          </div>
        </div>

        <div className="frosted-panel flex items-center gap-1 rounded-2xl p-1 pointer-events-auto">
          <button
            onClick={() => setActiveTab('map')}
            className={`flex items-center gap-1.5 px-3.5 py-1.5 rounded-xl text-xs font-semibold transition ${
              activeTab === 'map'
                ? 'bg-teal-600 text-white shadow-sm'
                : 'text-slate-600 hover:text-slate-900 hover:bg-slate-100'
            }`}
          >
            <MapIcon className="w-3.5 h-3.5" />
            <span>Bản đồ Live</span>
          </button>
          <button
            onClick={() => setActiveTab('insights')}
            className={`flex items-center gap-1.5 px-3.5 py-1.5 rounded-xl text-xs font-semibold transition ${
              activeTab === 'insights'
                ? 'bg-teal-600 text-white shadow-sm'
                : 'text-slate-600 hover:text-slate-900 hover:bg-slate-100'
            }`}
          >
            <BarChart3 className="w-3.5 h-3.5" />
            <span>Kết quả Phân tích</span>
          </button>
        </div>
      </header>

      {activeTab === 'map' ? (
        <>
          <TrafficMap
            geojson={liveGeoJSON}
            paradePolygon={grid?.parade_polygon}
            showParadePolygon={showParadeZone}
            onSelectCell={setSelectedCell}
          />

          {liveData && (
            <div className="fixed top-20 left-4 z-20 frosted-panel rounded-2xl p-3.5 w-80 space-y-2.5 text-xs">
              <div className="flex items-center justify-between">
                <span className="font-bold text-slate-800 flex items-center gap-1.5">
                  <Clock className="w-3.5 h-3.5 text-teal-600" />
                  Cửa sổ mới nhất (ICT)
                </span>
                <button
                  onClick={loadLive}
                  className="text-slate-500 hover:text-teal-700 p-1 rounded-lg hover:bg-slate-100"
                  title="Làm mới"
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </button>
              </div>
              <div className="font-mono text-[11px] bg-slate-100 rounded-lg px-2.5 py-1 text-slate-700">
                {liveData.summary.latest_window_start || '—'}
              </div>

              <div className="grid grid-cols-3 gap-2 text-center">
                <div className="bg-white/80 rounded-xl p-2 border border-slate-100">
                  <div className="text-[10px] text-slate-500">Ô mới / Cũ loại</div>
                  <div className="text-sm font-extrabold text-slate-900">
                    {liveData.summary.n_cells_fresh}
                    <span className="text-[10px] font-semibold text-slate-400">
                      {' '}
                      / {liveData.summary.n_cells_excluded_stale}
                    </span>
                  </div>
                </div>
                <div className="bg-white/80 rounded-xl p-2 border border-slate-100">
                  <div className="text-[10px] text-slate-500">TB km/h</div>
                  <div className="text-sm font-extrabold text-teal-700">
                    {liveData.summary.avg_speed_kmh.toFixed(2)}
                  </div>
                </div>
                <div className="bg-white/80 rounded-xl p-2 border border-slate-100">
                  <div className="text-[10px] text-slate-500">Ùn/Nặng (mới)</div>
                  <div className="text-sm font-extrabold text-red-600">{congestedCount}</div>
                </div>
              </div>

              <div className="text-[10px] text-teal-800 bg-teal-50/80 rounded-lg px-2.5 py-1 border border-teal-100">
                Tốc độ: <b>TB theo ping, chỉ ô ≤ {liveData.summary.live_staleness_minutes} phút</b>
              </div>

              <div className="flex flex-wrap items-center justify-between gap-1 text-[10px] text-slate-600 pt-1 border-t border-slate-200/70">
                <span>
                  Tin cậy: Cao <b>{liveData.summary.by_confidence?.high || 0}</b> · TB{' '}
                  <b>{liveData.summary.by_confidence?.medium || 0}</b> · Thấp{' '}
                  <b>{liveData.summary.by_confidence?.low || 0}</b>
                </span>
              </div>

              <div className="space-y-1.5 pt-1">
                <label className="flex items-center gap-2 text-[11px] text-slate-700 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={hideFreeFlow}
                    onChange={(e) => setHideFreeFlow(e.target.checked)}
                    className="rounded text-blue-500"
                  />
                  <span>Ẩn ô thông thoáng ({freeFlowCount} ô)</span>
                </label>

                <label className="flex items-center gap-2 text-[11px] text-slate-700 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={showParadeZone}
                    onChange={(e) => setShowParadeZone(e.target.checked)}
                    className="rounded text-violet-600"
                  />
                  <span>Hiện vùng cấm đường lễ 30/04 (polygon)</span>
                </label>
              </div>

              <div className="text-[10px] text-slate-400">
                Nguồn: <code>{liveData._meta.source.file}</code> · Cập nhật {lastRefreshedAt}
              </div>
            </div>
          )}

          {selectedCell && (
            <div className="fixed top-20 right-4 z-20 frosted-panel rounded-2xl p-4 w-80 space-y-2 text-xs">
              <div className="flex items-start justify-between gap-2">
                <div>
                  <div className="font-bold text-slate-900">{selectedCell.label}</div>
                  <div className="font-mono text-[10px] text-slate-500">{selectedCell.cell_id}</div>
                </div>
                <button
                  onClick={() => setSelectedCell(null)}
                  className="text-slate-400 hover:text-slate-700 text-xs font-bold px-1.5"
                >
                  ✕
                </button>
              </div>
              <div className="flex items-center gap-2">
                <span
                  className={`px-2 py-0.5 rounded-full border text-[10px] font-semibold ${
                    CONFIDENCE_BADGE_CLASSES[selectedCell.confidence]
                  }`}
                >
                  Tin cậy: {selectedCell.confidence}
                </span>
                <span className="text-[11px] font-semibold text-slate-700">
                  {CONGESTION_LABELS[selectedCell.level]}
                </span>
              </div>
              <div className="grid grid-cols-2 gap-2 pt-1">
                <div className="bg-white/80 rounded-lg p-2">
                  <div className="text-[10px] text-slate-500">Tốc độ stream</div>
                  <div className="font-bold text-slate-900">
                    {Number(selectedCell.speed_kmh).toFixed(2)} km/h
                  </div>
                </div>
                <div className="bg-white/80 rounded-lg p-2">
                  <div className="text-[10px] text-slate-500">Free-flow v_ff</div>
                  <div className="font-bold text-slate-900">
                    {Number(selectedCell.v_ff_kmh).toFixed(2)} km/h
                  </div>
                </div>
                <div className="bg-white/80 rounded-lg p-2">
                  <div className="text-[10px] text-slate-500">Chỉ số r</div>
                  <div className="font-bold text-slate-900">
                    {Number(selectedCell.r_value).toFixed(3)}
                  </div>
                </div>
                <div className="bg-white/80 rounded-lg p-2">
                  <div className="text-[10px] text-slate-500">Xe / Pings</div>
                  <div className="font-bold text-slate-900">
                    {selectedCell.n_buses} / {selectedCell.n_pings}
                  </div>
                </div>
              </div>
              <div className="text-[10px] font-mono text-slate-500">
                Cửa sổ: {selectedCell.window_start}
              </div>
            </div>
          )}

          {liveError && !liveData && (
            <div className="fixed bottom-24 left-1/2 -translate-x-1/2 z-20 frosted-panel rounded-2xl px-5 py-3 flex items-center gap-3 text-xs text-amber-800">
              <ShieldAlert className="w-4 h-4 text-amber-600 shrink-0" />
              <span>{liveError}</span>
            </div>
          )}

          <TrafficLegend thresholds={thresholds} hideFreeFlow={hideFreeFlow} />
        </>
      ) : (
        <InsightsView grid={grid} />
      )}
    </div>
  );
}
