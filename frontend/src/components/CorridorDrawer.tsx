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
    <aside className="fixed top-20 right-4 bottom-24 z-30 w-[400px] max-w-[92vw] frosted-panel rounded-2xl flex flex-col overflow-hidden">
      {/* Header */}
      <div className="px-5 py-4 border-b border-slate-200/80 flex items-start justify-between gap-3 bg-white/70">
        <div>
          <div className="flex flex-wrap items-center gap-1.5 mb-1.5">
            <span
              className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full text-[11px] font-bold"
              style={{ backgroundColor: `${color}18`, color }}
            >
              <span className="w-2 h-2 rounded-full" style={{ backgroundColor: color }} />
              {CONGESTION_LABELS[corridor.congestion_level]}
            </span>
            {corridor.is_parade_zone && (
              <span className="text-[10px] px-2 py-0.5 rounded-full bg-rose-50 text-rose-700 border border-rose-200 font-semibold">
                Vùng Lễ 30/04
              </span>
            )}
            {corridor.is_metro_feeder && (
              <span className="text-[10px] px-2 py-0.5 rounded-full bg-teal-50 text-teal-800 border border-teal-200 font-semibold">
                Metro Line 1
              </span>
            )}
          </div>
          <h2 className="text-sm font-bold text-slate-900 leading-snug tracking-tight">
            {corridor.name}
          </h2>
          <p className="text-xs text-slate-500 mt-0.5">
            {corridor.district} • Dài {corridor.length_km} km
          </p>
        </div>
        <button
          onClick={onClose}
          aria-label="Đóng chi tiết tuyến"
          className="p-1.5 rounded-xl text-slate-400 hover:text-slate-900 hover:bg-slate-100 transition"
        >
          <X className="w-4 h-4" />
        </button>
      </div>

      {/* Scrollable Body */}
      <div className="flex-1 overflow-y-auto p-5 space-y-4">
        {/* 3-Column Horizon Forecast Strip */}
        <div className="grid grid-cols-3 gap-2.5">
          <div className="bg-white rounded-xl p-3 border border-slate-200/80 shadow-sm">
            <div className="text-[10px] font-semibold uppercase tracking-wider text-slate-500">
              Hiện tại
            </div>
            <div className="text-xl font-mono-data font-bold text-slate-900 mt-0.5">
              {corridor.current_speed_kmh}
            </div>
            <div className="text-[11px] font-semibold mt-0.5" style={{ color }}>
              {Math.round(corridor.speed_ratio * 100)}% chuẩn
            </div>
          </div>
          <div className="bg-white rounded-xl p-3 border border-slate-200/80 shadow-sm">
            <div className="text-[10px] font-semibold uppercase tracking-wider text-slate-500">
              Dự báo +15p
            </div>
            <div className="text-xl font-mono-data font-bold text-slate-900 mt-0.5">
              {corridor.forecast_15m_speed}
            </div>
            <div className="text-[11px] font-semibold mt-0.5" style={{ color: f15Color }}>
              {CONGESTION_LABELS[corridor.forecast_15m_level]}
            </div>
          </div>
          <div className="bg-white rounded-xl p-3 border border-slate-200/80 shadow-sm">
            <div className="text-[10px] font-semibold uppercase tracking-wider text-slate-500">
              Dự báo +30p
            </div>
            <div className="text-xl font-mono-data font-bold text-slate-900 mt-0.5">
              {corridor.forecast_30m_speed}
            </div>
            <div className="text-[11px] font-semibold mt-0.5" style={{ color: f30Color }}>
              {CONGESTION_LABELS[corridor.forecast_30m_level]}
            </div>
          </div>
        </div>

        {/* User Advisory */}
        <div
          className="rounded-xl p-3.5 flex gap-2.5 border"
          style={{ backgroundColor: `${color}0d`, borderColor: `${color}30` }}
        >
          <AlertTriangle className="w-4 h-4 shrink-0 mt-0.5" style={{ color }} />
          <p className="text-xs text-slate-800 leading-relaxed font-medium">{corridor.advisory}</p>
        </div>

        {/* Telemetry & Sparsity Confidence */}
        <div className="flex items-center justify-between text-xs bg-slate-100/80 rounded-xl px-3.5 py-2.5 border border-slate-200/70">
          <div className="flex items-center gap-1.5 text-slate-700">
            <Bus className="w-3.5 h-3.5 text-teal-600" />
            <span>
              <b className="font-mono-data">{corridor.active_bus_count}</b> xe đo (lọc{' '}
              <span className="font-mono-data">{corridor.dwell_filtered_cnt}</span> dừng trạm)
            </span>
          </div>
          <div className="flex items-center gap-1 font-semibold text-emerald-700">
            <ShieldCheck className="w-3.5 h-3.5" />
            <span className="capitalize">Tin cậy: {corridor.confidence}</span>
          </div>
        </div>

        {/* 2-Hour Speed Trend + +15m/+30m GBT Forecast Chart */}
        <div className="bg-white rounded-xl p-3.5 border border-slate-200/80 shadow-sm">
          <div className="flex items-center justify-between mb-2.5">
            <div className="text-xs font-bold text-slate-800 flex items-center gap-1.5">
              <TrendingDown className="w-3.5 h-3.5 text-teal-600" />
              Xu hướng tốc độ (km/h) & Dự báo GBT
            </div>
            <span className="text-[10px] font-mono-data font-medium text-slate-500">
              Chuẩn: {corridor.free_flow_speed} km/h
            </span>
          </div>
          <div className="h-44 w-full">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={trend} margin={{ top: 5, right: 8, left: -20, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="time_label" tick={{ fontSize: 9, fill: '#64748b' }} interval={2} />
                <YAxis
                  tick={{ fontSize: 10, fill: '#64748b' }}
                  domain={[0, Math.ceil(corridor.free_flow_speed * 1.1)]}
                />
                <Tooltip
                  contentStyle={{
                    backgroundColor: '#ffffff',
                    borderColor: '#e2e8f0',
                    borderRadius: '10px',
                    fontSize: '11px',
                    boxShadow: '0 8px 20px rgba(15,23,42,0.1)',
                  }}
                />
                <ReferenceLine
                  y={corridor.free_flow_speed * 0.6}
                  stroke="#ea580c"
                  strokeDasharray="4 4"
                  label={{
                    value: 'Ngưỡng kẹt 0.6x',
                    fill: '#ea580c',
                    fontSize: 9,
                    position: 'insideTopRight',
                  }}
                />
                <Line
                  type="monotone"
                  dataKey="historical_baseline"
                  name="TB Lịch sử"
                  stroke="#94a3b8"
                  strokeDasharray="3 3"
                  dot={false}
                  strokeWidth={1.5}
                />
                <Line
                  type="monotone"
                  dataKey="actual_speed"
                  name="Thực tế (15m)"
                  stroke="#0d9488"
                  strokeWidth={2.5}
                  dot={{ r: 2.5, fill: '#0d9488' }}
                />
                <Line
                  type="monotone"
                  dataKey="forecast_speed"
                  name="Dự báo GBT"
                  stroke="#dc2626"
                  strokeWidth={2.5}
                  strokeDasharray="5 3"
                  dot={{ r: 3.5, fill: '#dc2626' }}
                />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>

        {/* Bus Routes Serving Corridor */}
        <div>
          <div className="text-[11px] font-bold uppercase tracking-wider text-slate-500 mb-2">
            Tuyến xe buýt cảm biến đi qua
          </div>
          <div className="flex flex-wrap gap-1.5">
            {corridor.bus_routes.map((r) => (
              <span
                key={r}
                className="px-2.5 py-1 rounded-lg bg-teal-50 border border-teal-200/80 text-xs font-mono-data font-semibold text-teal-800"
              >
                Tuyến {r}
              </span>
            ))}
          </div>
        </div>

        {/* Nearby Less-Congested Alternatives */}
        {nearby_alternatives.length > 0 && (
          <div>
            <div className="text-[11px] font-bold uppercase tracking-wider text-slate-500 mb-2 flex items-center gap-1.5">
              <Compass className="w-3.5 h-3.5 text-teal-600" />
              Tuyến lân cận (Gợi ý chuyển hướng)
            </div>
            <div className="space-y-1.5">
              {nearby_alternatives.map((alt) => (
                <button
                  key={alt.corridor_id}
                  onClick={() => onSelectCorridor(alt.corridor_id)}
                  className="w-full text-left bg-white hover:bg-slate-50 border border-slate-200/80 rounded-xl px-3.5 py-2.5 flex items-center justify-between transition shadow-sm"
                >
                  <div className="min-w-0 pr-2">
                    <div className="text-xs font-semibold text-slate-800 truncate">{alt.name}</div>
                    <div className="text-[11px] font-mono-data text-slate-500 mt-0.5">
                      {alt.current_speed_kmh} km/h ({Math.round(alt.speed_ratio * 100)}% chuẩn)
                    </div>
                  </div>
                  <div className="flex items-center gap-2 shrink-0">
                    <span
                      className="w-2.5 h-2.5 rounded-full"
                      style={{ backgroundColor: CONGESTION_COLORS[alt.congestion_level] }}
                    />
                    <ArrowRight className="w-3.5 h-3.5 text-slate-400" />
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
