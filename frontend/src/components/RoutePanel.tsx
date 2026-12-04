import React from 'react';
import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { Bus, MapPin, Navigation, X } from 'lucide-react';
import {
  CONGESTION_COLORS,
  CONGESTION_LABELS,
  RouteDetailResponse,
  RouteVehiclePoint,
  SlowestSegmentInfo,
} from '../types/traffic';
import { RouteWindowStats } from '../services/api';

interface RoutePanelProps {
  routeNo: string;
  detail: RouteDetailResponse | null;
  stats: RouteWindowStats | null;
  vehicles: RouteVehiclePoint[];
  onFlyTo: (center: [number, number]) => void;
  onClose: () => void;
}

export const RoutePanel: React.FC<RoutePanelProps> = ({
  routeNo,
  detail,
  stats,
  vehicles,
  onFlyTo,
  onClose,
}) => {
  const hourly = detail?.hourly_speed || [];

  return (
    <div className="fixed top-20 right-4 z-20 frosted-panel rounded-2xl p-4 w-88 max-w-[340px] max-h-[calc(100vh-140px)] overflow-y-auto space-y-3 text-xs">
      <div className="flex items-start justify-between gap-2">
        <div className="flex items-center gap-2">
          <div className="w-8 h-8 rounded-xl bg-teal-600 text-white font-extrabold flex items-center justify-center text-sm shadow-sm">
            {routeNo}
          </div>
          <div>
            <div className="font-extrabold text-slate-900 text-sm">Tuyến xe buýt số {routeNo}</div>
            <div className="text-[10px] text-slate-500">
              {detail ? `${detail.route.n_vehicles} xe được gán · ${detail.route.network_length_km} km mạng` : 'Đang tải…'}
            </div>
          </div>
        </div>
        <button
          onClick={onClose}
          className="text-slate-400 hover:text-slate-700 p-1 rounded-lg hover:bg-slate-100"
          title="Đóng chi tiết tuyến"
        >
          <X className="w-4 h-4" />
        </button>
      </div>

      <div className="grid grid-cols-3 gap-2 text-center">
        <div className="bg-white/85 rounded-xl p-2 border border-slate-100">
          <div className="text-[10px] text-slate-500 flex items-center justify-center gap-1">
            <Bus className="w-3 h-3 text-teal-600" /> Xe (cửa sổ)
          </div>
          <div className="text-sm font-extrabold text-slate-900">{vehicles.length}</div>
        </div>
        <div className="bg-white/85 rounded-xl p-2 border border-slate-100">
          <div className="text-[10px] text-slate-500">TB km/h</div>
          <div className="text-sm font-extrabold text-teal-700">
            {stats?.avgSpeedKmh != null ? stats.avgSpeedKmh.toFixed(1) : '—'}
          </div>
        </div>
        <div className="bg-white/85 rounded-xl p-2 border border-slate-100">
          <div className="text-[10px] text-slate-500">% dài kẹt nặng</div>
          <div className="text-sm font-extrabold text-red-700">
            {stats ? `${stats.severeLengthPct.toFixed(1)}%` : '—'}
          </div>
        </div>
      </div>

      {stats && (
        <div className="space-y-1.5">
          <div className="text-[11px] font-bold text-slate-700 flex items-center gap-1.5">
            <MapPin className="w-3.5 h-3.5 text-red-700" />
            <span>3 đoạn chậm nhất (bấm để bay tới)</span>
          </div>
          {stats.slowestSegments.length === 0 ? (
            <div className="text-[11px] text-slate-400 italic">
              Không có dữ liệu cửa sổ trên tuyến này.
            </div>
          ) : (
            <div className="space-y-1">
              {stats.slowestSegments.map((seg: SlowestSegmentInfo, idx: number) => (
                <button
                  key={seg.cell_id}
                  onClick={() => onFlyTo(seg.center)}
                  className="w-full text-left bg-white/80 hover:bg-teal-50/80 border border-slate-200/70 rounded-xl px-2.5 py-1.5 transition flex items-center justify-between gap-2"
                >
                  <div className="min-w-0">
                    <div className="font-semibold text-slate-800 truncate flex items-center gap-1.5">
                      <span
                        className="w-2.5 h-2.5 rounded-full shrink-0"
                        style={{ backgroundColor: CONGESTION_COLORS[seg.level] }}
                      />
                      <span>
                        #{idx + 1} {seg.cell_label}
                      </span>
                    </div>
                    <div className="text-[10px] text-slate-500">
                      {seg.speed_kmh.toFixed(1)} / {seg.v_ff_kmh.toFixed(1)} km/h · r=
                      {seg.r_value.toFixed(2)} ({CONGESTION_LABELS[seg.level]})
                    </div>
                  </div>
                  <Navigation className="w-3.5 h-3.5 text-teal-600 shrink-0" />
                </button>
              ))}
            </div>
          )}
        </div>
      )}

      {hourly.length > 0 && (
        <div className="space-y-1">
          <div className="text-[11px] font-bold text-slate-700">
            Tốc độ theo giờ — ngày thường (Σdist/Σdt, km/h)
          </div>
          <div className="h-32 w-full bg-white/75 rounded-xl p-1.5 border border-slate-100">
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={hourly} margin={{ top: 6, right: 8, left: -24, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="hour_vn" tick={{ fontSize: 9 }} tickFormatter={(h) => `${h}h`} />
                <YAxis tick={{ fontSize: 9 }} domain={[0, 'auto']} />
                <Tooltip
                  formatter={(v: any) => [`${Number(v).toFixed(1)} km/h`, 'Tốc độ TB']}
                  labelFormatter={(h) => `Khung ${h}:00–${h}:59 ICT`}
                  contentStyle={{ fontSize: 11, borderRadius: 8 }}
                />
                <Area
                  type="monotone"
                  dataKey="v_kmh"
                  stroke="#0f766e"
                  fill="#99f6e4"
                  fillOpacity={0.5}
                  strokeWidth={2}
                />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        </div>
      )}

      <div className="text-[10px] text-slate-500 bg-slate-50/90 rounded-lg px-2.5 py-1.5 border border-slate-200/70 space-y-1">
        <div>
          Tuyến của xe nhiều tuyến được gán theo độ trùng hành trình (Jaccard).
          {detail?.route.median_jaccard != null && (
            <span> · Jaccard trung vị: {detail.route.median_jaccard.toFixed(2)}</span>
          )}
        </div>
        <div className="text-slate-400">
          Lộ trình giữ nguyên theo <code>vehicle_route_mapping.csv</code> (một số mã tuyến gốc gồm
          nhiều nhánh/cụm xe khác nhau).
        </div>
      </div>
    </div>
  );
};
