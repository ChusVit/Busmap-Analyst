import React from 'react';
import {
  AlertTriangle,
  ArrowRight,
  Bus,
  Compass,
  ShieldCheck,
  TrendingDown,
  X,
} from 'lucide-react';
import {
  CartesianGrid,
  Line,
  LineChart,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import {
  CONGESTION_COLORS,
  CONGESTION_LABELS,
  CorridorDetail,
} from '../types/traffic';

interface CorridorDrawerProps {
  detail: CorridorDetail | null;
  onClose: () => void;
  onSelectCorridor: (corridorId: string) => void;
}

export const CorridorDrawer: React.FC<CorridorDrawerProps> = ({
  detail,
  onClose,
  onSelectCorridor,
}) => {
  if (!detail) return null;
  const { corridor, trend, nearby_alternatives } = detail;
  const color = CONGESTION_COLORS[corridor.congestion_level];
  const f15Color = CONGESTION_COLORS[corridor.forecast_15m_level];
  const f30Color = CONGESTION_COLORS[corridor.forecast_30m_level];

  return (
    <aside className="fixed top-20 right-4 bottom-24 z-30 w-[390px] max-w-[92vw] bg-slate-900/95 backdrop-blur-xl border border-slate-700/80 rounded-2xl shadow-2xl flex flex-col overflow-hidden">
      {/* Header */}
      <div className="px-4 py-3.5 border-b border-slate-800 flex items-start justify-between gap-3">
        <div>
          <div className="flex items-center gap-2 mb-1">
            <span
              className="inline-block w-2.5 h-2.5 rounded-full"
              style={{ backgroundColor: color }}
            />
            <span className="text-xs font-bold uppercase tracking-wider" style={{ color }}>
              {CONGESTION_LABELS[corridor.congestion_level]}
            </span>
            {corridor.is_parade_zone && (
              <span className="text-[10px] px-1.5 py-0.5 rounded bg-rose-500/20 text-rose-300 border border-rose-500/40 font-semibold">
                Vùng Lễ 30/04
              </span>
            )}
            {corridor.is_metro_feeder && (
              <span className="text-[10px] px-1.5 py-0.5 rounded bg-sky-500/20 text-sky-300 border border-sky-500/40 font-semibold">
                Metro Line 1
              </span>
            )}
          </div>
          <h2 className="text-sm font-bold text-white leading-snug">{corridor.name}</h2>
          <p className="text-xs text-slate-400 mt-0.5">
            {corridor.district} • Dài {corridor.length_km} km
          </p>
        </div>
        <button
          onClick={onClose}
          className="p-1.5 rounded-lg text-slate-400 hover:text-white hover:bg-slate-800 transition"
        >
          <X className="w-4 h-4" />
        </button>
      </div>

      {/* Scrollable Body */}
      <div className="flex-1 overflow-y-auto p-4 space-y-4">
        {/* Speed & Forecast Cards */}
        <div className="grid grid-cols-3 gap-2">
          <div className="bg-slate-800/80 rounded-xl p-2.5 border border-slate-700/60">
            <div className="text-[10px] text-slate-400">Hiện tại</div>
            <div className="text-lg font-bold text-white">{corridor.current_speed_kmh}</div>
            <div className="text-[10px] font-semibold" style={{ color }}>
              {Math.round(corridor.speed_ratio * 100)}% thông thoáng
            </div>
          </div>
          <div className="bg-slate-800/80 rounded-xl p-2.5 border border-slate-700/60">
            <div className="text-[10px] text-slate-400">Dự báo +15p</div>
            <div className="text-lg font-bold text-white">{corridor.forecast_15m_speed}</div>
            <div className="text-[10px] font-semibold" style={{ color: f15Color }}>
              {CONGESTION_LABELS[corridor.forecast_15m_level]}
            </div>
          </div>
          <div className="bg-slate-800/80 rounded-xl p-2.5 border border-slate-700/60">
            <div className="text-[10px] text-slate-400">Dự báo +30p</div>
            <div className="text-lg font-bold text-white">{corridor.forecast_30m_speed}</div>
            <div className="text-[10px] font-semibold" style={{ color: f30Color }}>
              {CONGESTION_LABELS[corridor.forecast_30m_level]}
            </div>
          </div>
        </div>

        {/* User Advisory */}
        <div className="bg-slate-800/60 border border-slate-700/70 rounded-xl p-3 flex gap-2.5">
          <AlertTriangle className="w-4 h-4 shrink-0 mt-0.5" style={{ color }} />
          <p className="text-xs text-slate-200 leading-relaxed">{corridor.advisory}</p>
        </div>

        {/* Telemetry & Sparsity Confidence */}
        <div className="flex items-center justify-between text-xs bg-slate-800/40 rounded-xl px-3 py-2 border border-slate-800">
          <div className="flex items-center gap-1.5 text-slate-300">
            <Bus className="w-3.5 h-3.5 text-sky-400" />
            <span>
              <b>{corridor.active_bus_count}</b> xe đo (lọc {corridor.dwell_filtered_cnt} dừng trạm)
            </span>
          </div>
          <div className="flex items-center gap-1">
            <ShieldCheck className="w-3.5 h-3.5 text-emerald-400" />
            <span className="text-slate-300 capitalize">Tin cậy: {corridor.confidence}</span>
          </div>
        </div>

        {/* 2-Hour Speed Trend + +15m/+30m GBT Forecast Chart */}
        <div className="bg-slate-800/50 rounded-xl p-3 border border-slate-700/60">
          <div className="flex items-center justify-between mb-2">
            <div className="text-xs font-semibold text-slate-200 flex items-center gap-1.5">
              <TrendingDown className="w-3.5 h-3.5 text-sky-400" />
              Xu hướng tốc độ (km/h) & Dự báo GBT
            </div>
            <span className="text-[10px] text-slate-400">Chuẩn: {corridor.free_flow_speed} km/h</span>
          </div>
          <div className="h-44 w-full">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={trend} margin={{ top: 5, right: 8, left: -20, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="time_label" tick={{ fontSize: 9, fill: '#94a3b8' }} interval={2} />
                <YAxis tick={{ fontSize: 10, fill: '#94a3b8' }} domain={[0, Math.ceil(corridor.free_flow_speed * 1.1)]} />
                <Tooltip
                  contentStyle={{
                    backgroundColor: '#0f172a',
                    borderColor: '#334155',
                    borderRadius: '10px',
                    fontSize: '11px',
                  }}
                />
                <ReferenceLine
                  y={corridor.free_flow_speed * 0.6}
                  stroke="#f97316"
                  strokeDasharray="4 4"
                  label={{ value: 'Ngưỡng kẹt 0.6x', fill: '#fb923c', fontSize: 9, position: 'insideTopRight' }}
                />
                <Line
                  type="monotone"
                  dataKey="historical_baseline"
                  name="TB Lịch sử"
                  stroke="#64748b"
                  strokeDasharray="3 3"
                  dot={false}
                  strokeWidth={1.5}
                />
                <Line
                  type="monotone"
                  dataKey="actual_speed"
                  name="Thực tế (15m)"
                  stroke="#38bdf8"
                  strokeWidth={2.5}
                  dot={{ r: 2.5 }}
                />
                <Line
                  type="monotone"
                  dataKey="forecast_speed"
                  name="Dự báo GBT"
                  stroke="#f43f5e"
                  strokeWidth={2.5}
                  strokeDasharray="5 3"
                  dot={{ r: 3.5 }}
                />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>

        {/* Bus Routes Serving Corridor */}
        <div>
          <div className="text-[11px] font-semibold text-slate-400 mb-1.5">
            Các tuyến xe buýt cảm biến đi qua
          </div>
          <div className="flex flex-wrap gap-1.5">
            {corridor.bus_routes.map((r) => (
              <span
                key={r}
                className="px-2 py-0.5 rounded-md bg-slate-800 border border-slate-700 text-xs font-mono text-sky-300"
              >
                Tuyến {r}
              </span>
            ))}
          </div>
        </div>

        {/* Nearby Less-Congested Alternatives */}
        {nearby_alternatives.length > 0 && (
          <div>
            <div className="text-[11px] font-semibold text-slate-400 mb-2 flex items-center gap-1.5">
              <Compass className="w-3.5 h-3.5 text-emerald-400" />
              Tuyến lân cận (Gợi ý chuyển hướng)
            </div>
            <div className="space-y-1.5">
              {nearby_alternatives.map((alt) => (
                <button
                  key={alt.corridor_id}
                  onClick={() => onSelectCorridor(alt.corridor_id)}
                  className="w-full text-left bg-slate-800/60 hover:bg-slate-800 border border-slate-700/60 rounded-xl px-3 py-2 flex items-center justify-between transition"
                >
                  <div className="min-w-0 pr-2">
                    <div className="text-xs font-medium text-slate-200 truncate">{alt.name}</div>
                    <div className="text-[10px] text-slate-400">
                      {alt.current_speed_kmh} km/h ({Math.round(alt.speed_ratio * 100)}% thông thoáng)
                    </div>
                  </div>
                  <div className="flex items-center gap-2 shrink-0">
                    <span
                      className="w-2.5 h-2.5 rounded-full"
                      style={{ backgroundColor: CONGESTION_COLORS[alt.congestion_level] }}
                    />
                    <ArrowRight className="w-3.5 h-3.5 text-slate-500" />
                  </div>
                </button>
              ))}
            </div>
          </div>
        )}
      </div>
    </aside>
  );
};
