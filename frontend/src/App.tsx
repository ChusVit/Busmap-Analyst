import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  Activity,
  BarChart3,
  Bus,
  Clock,
  Grid3X3,
  History,
  Map as MapIcon,
  RefreshCw,
  Route as RouteIcon,
  Search,
  ShieldAlert,
  Zap,
} from 'lucide-react';
import { TrafficMap } from './components/TrafficMap';
import { TrafficLegend } from './components/TrafficLegend';
import { InsightsView } from './components/InsightsView';
import { ActionView } from './components/ActionView';
import { RoutePanel } from './components/RoutePanel';
import { ReplayBar } from './components/ReplayBar';
import {
  buildLiveCellsGeoJSON,
  buildStyledRouteNetwork,
  fetchGridConfig,
  fetchHistoryRuns,
  fetchHistoryWindow,
  fetchLiveTraffic,
  fetchRouteDetail,
  fetchRouteNetwork,
  fetchRoutes,
  fetchRouteVehicles,
  fetchThresholds,
} from './services/api';
import {
  CONFIDENCE_BADGE_CLASSES,
  CONGESTION_LABELS,
  DisplayMode,
  GridCellFeatureProperties,
  GridConfig,
  HistoryRun,
  LiveTrafficResponse,
  RawRouteNetworkGeoJSON,
  RouteDetailResponse,
  RouteSummary,
  RouteVehiclePoint,
  ThresholdsConfig,
} from './types/traffic';

const LIVE_POLL_INTERVAL_MS = 4000;

export default function App() {
  const [activeTab, setActiveTab] = useState<'map' | 'action' | 'insights'>('map');
  const [displayMode, setDisplayMode] = useState<DisplayMode>('routes');

  const [thresholds, setThresholds] = useState<ThresholdsConfig | null>(null);
  const [grid, setGrid] = useState<GridConfig | null>(null);

  // Live vs History Replay state
  const [historyRuns, setHistoryRuns] = useState<HistoryRun[]>([]);
  const [selectedRunId, setSelectedRunId] = useState<string>('live');
  const [windowIndex, setWindowIndex] = useState<number>(0);
  const [isPlaying, setIsPlaying] = useState<boolean>(false);
  const [playSpeed, setPlaySpeed] = useState<1 | 2 | 4>(1);

  const [trafficData, setTrafficData] = useState<LiveTrafficResponse | null>(null);
  const [trafficError, setTrafficError] = useState<string | null>(null);
  const [lastRefreshedAt, setLastRefreshedAt] = useState<string>('');

  // Route network & route selection state
  const [routesList, setRoutesList] = useState<RouteSummary[]>([]);
  const [rawNetwork, setRawNetwork] = useState<RawRouteNetworkGeoJSON | null>(null);
  const [routeSearch, setRouteSearch] = useState<string>('');
  const [selectedRouteNo, setSelectedRouteNo] = useState<string | null>(null);
  const [routeDetail, setRouteDetail] = useState<RouteDetailResponse | null>(null);
  const [routeVehicles, setRouteVehicles] = useState<RouteVehiclePoint[]>([]);
  const [fitBoundsTarget, setFitBoundsTarget] = useState<[number, number, number, number] | null>(
    null,
  );
  const [flyToTarget, setFlyToTarget] = useState<{
    center: [number, number];
    zoom?: number;
    ts: number;
  } | null>(null);

  const [selectedCell, setSelectedCell] = useState<GridCellFeatureProperties | null>(null);
  const [hideFreeFlow, setHideFreeFlow] = useState<boolean>(true);
  const [showParadeZone, setShowParadeZone] = useState<boolean>(true);

  // Initial static metadata & route network load
  useEffect(() => {
    Promise.all([
      fetchThresholds(),
      fetchGridConfig(),
      fetchHistoryRuns().catch(() => ({ runs: [] as HistoryRun[] })),
      fetchRoutes().catch(() => ({ routes: [] as RouteSummary[] })),
      fetchRouteNetwork().catch(() => null),
    ])
      .then(([thRes, gridRes, runsRes, routesRes, netRes]) => {
        setThresholds(thRes.data);
        setGrid(gridRes.data);
        setHistoryRuns(runsRes.runs || []);
        setRoutesList(routesRes.routes || []);
        if (netRes) setRawNetwork(netRes);
      })
      .catch((err) => setTrafficError(String(err.message || err)));
  }, []);

  const activeRun = useMemo(
    () => historyRuns.find((r) => r.run_id === selectedRunId) || null,
    [historyRuns, selectedRunId],
  );

  const activeHistoryWindow = useMemo(() => {
    if (!activeRun || activeRun.windows.length === 0) return null;
    const clamped = Math.max(0, Math.min(windowIndex, activeRun.windows.length - 1));
    return activeRun.windows[clamped];
  }, [activeRun, windowIndex]);

  const loadLive = useCallback(() => {
    fetchLiveTraffic()
      .then((res) => {
        setTrafficData(res);
        setTrafficError(null);
        setLastRefreshedAt(new Date().toLocaleTimeString('vi-VN'));
      })
      .catch((err) => {
        setTrafficError(String(err.message || err));
      });
  }, []);

  // Poll live traffic when in LIVE mode
  useEffect(() => {
    if (selectedRunId !== 'live') return;
    loadLive();
    if (activeTab !== 'map') return;
    const timer = window.setInterval(loadLive, LIVE_POLL_INTERVAL_MS);
    return () => window.clearInterval(timer);
  }, [activeTab, selectedRunId, loadLive]);

  // Fetch history window when in History Replay mode
  useEffect(() => {
    if (selectedRunId === 'live' || !activeHistoryWindow) return;
    let cancelled = false;
    fetchHistoryWindow(selectedRunId, activeHistoryWindow.window_start)
      .then((res) => {
        if (cancelled) return;
        setTrafficData(res);
        setTrafficError(null);
        setLastRefreshedAt(new Date().toLocaleTimeString('vi-VN'));
      })
      .catch((err) => {
        if (!cancelled) setTrafficError(String(err.message || err));
      });
    return () => {
      cancelled = true;
    };
  }, [selectedRunId, activeHistoryWindow]);

  // Auto-advance replay timer when playing
  useEffect(() => {
    if (!isPlaying || selectedRunId === 'live' || !activeRun) return;
    const maxIdx = Math.max(0, activeRun.windows.length - 1);
    const intervalMs = Math.round(1200 / playSpeed);
    const timer = window.setInterval(() => {
      setWindowIndex((prev) => {
        if (prev >= maxIdx) {
          setIsPlaying(false);
          return maxIdx;
        }
        return prev + 1;
      });
    }, intervalMs);
    return () => window.clearInterval(timer);
  }, [isPlaying, playSpeed, selectedRunId, activeRun]);

  // Handle switching between Live and History runs
  const handleSelectRun = useCallback((runId: string) => {
    setIsPlaying(false);
    setSelectedRunId(runId);
    setWindowIndex(0);
  }, []);

  // Fetch route detail & fitBounds when selecting a route
  useEffect(() => {
    if (!selectedRouteNo) {
      setRouteDetail(null);
      setRouteVehicles([]);
      return;
    }
    let cancelled = false;
    fetchRouteDetail(selectedRouteNo)
      .then((res) => {
        if (cancelled) return;
        setRouteDetail(res);
        if (res.route.bbox) {
          setFitBoundsTarget([...res.route.bbox] as [number, number, number, number]);
        }
      })
      .catch(() => {
        if (!cancelled) setRouteDetail(null);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedRouteNo]);

  // Fetch active vehicles on selected route for current window
  const currentDateVn = trafficData?.summary.replay_date_vn || null;
  const currentWindowStart = trafficData?.summary.latest_window_start || null;
  useEffect(() => {
    if (!selectedRouteNo || !currentDateVn || !currentWindowStart) {
      setRouteVehicles([]);
      return;
    }
    let cancelled = false;
    fetchRouteVehicles(selectedRouteNo, currentDateVn, currentWindowStart)
      .then((res) => {
        if (!cancelled) setRouteVehicles(res.vehicles || []);
      })
      .catch(() => {
        if (!cancelled) setRouteVehicles([]);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedRouteNo, currentDateVn, currentWindowStart]);

  const cellsGeoJSON = useMemo(() => {
    if (!trafficData || !grid) return null;
    return buildLiveCellsGeoJSON(trafficData.cells, grid, thresholds, hideFreeFlow);
  }, [trafficData, grid, thresholds, hideFreeFlow]);

  const styledRouteResult = useMemo(() => {
    if (!rawNetwork) return { geojson: null, arrowsGeoJSON: null, routeStats: null };
    return buildStyledRouteNetwork(
      rawNetwork,
      trafficData?.cells || [],
      thresholds,
      selectedRouteNo,
      hideFreeFlow,
    );
  }, [rawNetwork, trafficData, thresholds, selectedRouteNo, hideFreeFlow]);

  const filteredRoutes = useMemo(() => {
    const q = routeSearch.trim().toLowerCase();
    return routesList
      .filter((r) => r.n_pieces > 0)
      .filter((r) => !q || r.route_no.toLowerCase().includes(q));
  }, [routesList, routeSearch]);

  const freeFlowCount = useMemo(
    () => trafficData?.summary.by_level?.free_flow || 0,
    [trafficData],
  );

  const severeCount = useMemo(
    () => trafficData?.summary.by_level?.severe || 0,
    [trafficData],
  );

  const congestedCount = useMemo(() => {
    if (!trafficData) return 0;
    const by = trafficData.summary.by_level || {};
    return (by.congested || 0) + (by.severe || 0);
  }, [trafficData]);

  const isHistoryMode = selectedRunId !== 'live';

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
            <div className="text-[11px] font-semibold flex items-center gap-1.5">
              {isHistoryMode ? (
                <span className="text-amber-700 flex items-center gap-1">
                  <History className="w-3 h-3" />
                  PHÁT LẠI LỊCH SỬ (run {selectedRunId}) · Ngày{' '}
                  {trafficData?.summary.replay_date_vn || activeRun?.date_vn || '—'}
                </span>
              ) : (
                <span className="text-teal-700 flex items-center gap-1">
                  <Activity className="w-3 h-3" />
                  {trafficData
                    ? `LIVE (Postgres live_cell_state) · Ngày ${trafficData.summary.replay_date_vn} · ${trafficData.summary.n_cells_fresh} ô mới (${trafficData.summary.n_cells_excluded_stale} cũ loại)`
                    : 'LIVE (Postgres live_cell_state)'}
                </span>
              )}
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
            <span>Bản đồ & Tuyến</span>
          </button>
          <button
            onClick={() => setActiveTab('action')}
            className={`flex items-center gap-1.5 px-3.5 py-1.5 rounded-xl text-xs font-semibold transition ${
              activeTab === 'action'
                ? 'bg-teal-600 text-white shadow-sm'
                : 'text-slate-600 hover:text-slate-900 hover:bg-slate-100'
            }`}
          >
            <Zap className="w-3.5 h-3.5" />
            <span>Hành động</span>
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
            geojson={cellsGeoJSON}
            routeNetworkGeoJSON={styledRouteResult.geojson}
            routeArrowsGeoJSON={styledRouteResult.arrowsGeoJSON}
            displayMode={displayMode}
            paradePolygon={grid?.parade_polygon}
            showParadePolygon={showParadeZone}
            fitBoundsTarget={fitBoundsTarget}
            flyToTarget={flyToTarget}
            onSelectCell={setSelectedCell}
          />

          {/* Left Control Panel: Display Mode, KPI, Route Selector */}
          <div className="fixed top-20 left-4 z-20 frosted-panel rounded-2xl p-3.5 w-80 max-h-[calc(100vh-190px)] overflow-y-auto space-y-2.5 text-xs">
            {/* Display Mode Toggle */}
            <div className="grid grid-cols-2 gap-1 bg-slate-100/90 p-1 rounded-xl">
              <button
                onClick={() => setDisplayMode('routes')}
                className={`flex items-center justify-center gap-1.5 py-1.5 px-2 rounded-lg text-[11px] font-bold transition ${
                  displayMode === 'routes'
                    ? 'bg-teal-600 text-white shadow-sm'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                <RouteIcon className="w-3.5 h-3.5" />
                <span>Mạng tuyến (nét liền)</span>
              </button>
              <button
                onClick={() => setDisplayMode('cells')}
                className={`flex items-center justify-center gap-1.5 py-1.5 px-2 rounded-lg text-[11px] font-bold transition ${
                  displayMode === 'cells'
                    ? 'bg-teal-600 text-white shadow-sm'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                <Grid3X3 className="w-3.5 h-3.5" />
                <span>Ô 275 m</span>
              </button>
            </div>

            {trafficData && (
              <>
                <div className="flex items-center justify-between">
                  <span className="font-bold text-slate-800 flex items-center gap-1.5">
                    <Clock className="w-3.5 h-3.5 text-teal-600" />
                    {isHistoryMode ? 'Cửa sổ phát lại (ICT)' : 'Cửa sổ mới nhất (ICT)'}
                  </span>
                  {!isHistoryMode && (
                    <button
                      onClick={loadLive}
                      className="text-slate-500 hover:text-teal-700 p-1 rounded-lg hover:bg-slate-100"
                      title="Làm mới"
                    >
                      <RefreshCw className="w-3.5 h-3.5" />
                    </button>
                  )}
                </div>
                <div className="font-mono text-[11px] bg-slate-100 rounded-lg px-2.5 py-1 text-slate-700">
                  {trafficData.summary.latest_window_start || '—'}
                </div>

                <div className="grid grid-cols-3 gap-2 text-center">
                  <div className="bg-white/80 rounded-xl p-2 border border-slate-100">
                    <div className="text-[10px] text-slate-500">
                      {isHistoryMode ? 'Số ô' : 'Ô mới / Cũ'}
                    </div>
                    <div className="text-sm font-extrabold text-slate-900">
                      {trafficData.summary.n_cells_fresh}
                      {!isHistoryMode && (
                        <span className="text-[10px] font-semibold text-slate-400">
                          {' '}
                          / {trafficData.summary.n_cells_excluded_stale}
                        </span>
                      )}
                    </div>
                  </div>
                  <div className="bg-white/80 rounded-xl p-2 border border-slate-100">
                    <div className="text-[10px] text-slate-500">TB km/h</div>
                    <div className="text-sm font-extrabold text-teal-700">
                      {trafficData.summary.avg_speed_kmh.toFixed(2)}
                    </div>
                  </div>
                  <div className="bg-white/80 rounded-xl p-2 border border-slate-100">
                    <div className="text-[10px] text-slate-500">Kẹt nặng / Ùn</div>
                    <div className="text-sm font-extrabold text-red-700">
                      {severeCount}
                      <span className="text-[10px] font-semibold text-orange-600">
                        {' '}
                        / {congestedCount}
                      </span>
                    </div>
                  </div>
                </div>

                <div className="text-[10px] text-teal-800 bg-teal-50/80 rounded-lg px-2.5 py-1 border border-teal-100">
                  KPI: <b>TB theo ping</b>
                  {isHistoryMode
                    ? ' (đúng cửa sổ lịch sử)'
                    : `, chỉ ô ≤ ${trafficData.summary.live_staleness_minutes} phút`}
                </div>
              </>
            )}

            {/* Layer checkboxes */}
            <div className="space-y-1.5 pt-1 border-t border-slate-200/70">
              <label className="flex items-center gap-2 text-[11px] text-slate-700 cursor-pointer">
                <input
                  type="checkbox"
                  checked={hideFreeFlow}
                  onChange={(e) => setHideFreeFlow(e.target.checked)}
                  className="rounded text-emerald-600"
                />
                <span>
                  {displayMode === 'routes'
                    ? `Làm mờ đoạn thông thoáng (${freeFlowCount} ô)`
                    : `Ẩn ô thông thoáng (${freeFlowCount} ô)`}
                </span>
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

            {/* Route selector */}
            <div className="space-y-1.5 pt-2 border-t border-slate-200/70">
              <div className="flex items-center justify-between">
                <span className="font-bold text-slate-800 flex items-center gap-1.5">
                  <Bus className="w-3.5 h-3.5 text-teal-600" />
                  Chọn tuyến xe buýt ({filteredRoutes.length})
                </span>
                {selectedRouteNo && (
                  <button
                    onClick={() => setSelectedRouteNo(null)}
                    className="text-[10px] font-semibold text-teal-700 hover:underline"
                  >
                    Xem toàn mạng
                  </button>
                )}
              </div>

              <div className="relative">
                <Search className="w-3.5 h-3.5 text-slate-400 absolute left-2.5 top-1/2 -translate-y-1/2" />
                <input
                  type="text"
                  value={routeSearch}
                  onChange={(e) => setRouteSearch(e.target.value)}
                  placeholder="Tìm số tuyến (vd: 1, 32, 55, 150)…"
                  className="w-full pl-8 pr-2.5 py-1.5 bg-white/90 border border-slate-200 rounded-xl text-[11px] focus:outline-none focus:ring-2 focus:ring-teal-500"
                />
              </div>

              <div className="max-h-40 overflow-y-auto space-y-1 pr-0.5">
                {filteredRoutes.map((r) => {
                  const active = selectedRouteNo === r.route_no;
                  return (
                    <button
                      key={r.route_no}
                      onClick={() => {
                        const next = active ? null : r.route_no;
                        setSelectedRouteNo(next);
                        if (next) setDisplayMode('routes');
                      }}
                      className={`w-full text-left px-2.5 py-1.5 rounded-xl border transition flex items-center justify-between ${
                        active
                          ? 'bg-teal-600 text-white border-teal-700 shadow-sm'
                          : 'bg-white/75 hover:bg-teal-50/70 text-slate-800 border-slate-200/60'
                      }`}
                    >
                      <span className="font-bold">Tuyến {r.route_no}</span>
                      <span
                        className={`text-[10px] ${active ? 'text-teal-100' : 'text-slate-500'}`}
                      >
                        {r.n_vehicles} xe · {r.overall_v_kmh != null ? `${r.overall_v_kmh} km/h` : '—'}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>

            {trafficData && (
              <div className="text-[10px] text-slate-400 pt-1 border-t border-slate-200/70">
                Nguồn: <code>{trafficData._meta.source.file}</code> · {lastRefreshedAt}
              </div>
            )}
          </div>

          {/* Right Panel: Selected Route Details OR Selected Cell Details */}
          {selectedRouteNo ? (
            <RoutePanel
              routeNo={selectedRouteNo}
              detail={routeDetail}
              stats={styledRouteResult.routeStats}
              vehicles={routeVehicles}
              onFlyTo={(center) => setFlyToTarget({ center, zoom: 15.4, ts: Date.now() })}
              onClose={() => setSelectedRouteNo(null)}
            />
          ) : (
            selectedCell && (
              <div className="fixed top-20 right-4 z-20 frosted-panel rounded-2xl p-4 w-80 space-y-2 text-xs">
                <div className="flex items-start justify-between gap-2">
                  <div>
                    <div className="font-bold text-slate-900">{selectedCell.label}</div>
                    <div className="font-mono text-[10px] text-slate-500">
                      {selectedCell.cell_id}
                    </div>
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
            )
          )}

          {trafficError && !trafficData && (
            <div className="fixed bottom-24 left-1/2 -translate-x-1/2 z-20 frosted-panel rounded-2xl px-5 py-3 flex items-center gap-3 text-xs text-amber-800">
              <ShieldAlert className="w-4 h-4 text-amber-600 shrink-0" />
              <span>{trafficError}</span>
            </div>
          )}

          <TrafficLegend
            thresholds={thresholds}
            hideFreeFlow={hideFreeFlow}
            showNoData={displayMode === 'routes'}
          />

          <ReplayBar
            runs={historyRuns}
            selectedRunId={selectedRunId}
            onSelectRun={handleSelectRun}
            windowIndex={windowIndex}
            onChangeWindowIndex={setWindowIndex}
            isPlaying={isPlaying}
            onTogglePlay={() => setIsPlaying((p) => !p)}
            playSpeed={playSpeed}
            onChangePlaySpeed={setPlaySpeed}
            currentWindowLabel={trafficData?.summary.latest_window_start || ''}
          />
        </>
      ) : activeTab === 'action' ? (
        <ActionView
          grid={grid}
          thresholds={thresholds}
          activeRunId={selectedRunId}
          activeWindowStart={trafficData?.summary.latest_window_start || null}
        />
      ) : (
        <InsightsView grid={grid} />
      )}
    </div>
  );
}
