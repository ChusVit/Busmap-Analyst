import React from 'react';
import {
  CONGESTION_COLORS,
  CONGESTION_OPACITY,
  ThresholdsConfig,
} from '../types/traffic';

interface TrafficLegendProps {
  thresholds: ThresholdsConfig | null;
  hideFreeFlow?: boolean;
  showNoData?: boolean;
}

const PCT_FACTOR = 100;

export const TrafficLegend: React.FC<TrafficLegendProps> = ({
  thresholds,
  hideFreeFlow = false,
  showNoData = false,
}) => {
  if (!thresholds) return null;

  const ffPct = Math.round(thresholds.free_flow_min * PCT_FACTOR);
  const modPct = Math.round(thresholds.moderate_min * PCT_FACTOR);
  const congPct = Math.round(thresholds.congested_min * PCT_FACTOR);

  return (
    <div className="fixed bottom-6 left-4 z-20 frosted-panel rounded-2xl px-4 py-3 space-y-1.5">
      <div className="text-[10px] font-bold uppercase tracking-wider text-slate-500">
        Chỉ số tốc độ r = v / v_ff (từ /api/meta/thresholds)
      </div>
      <div className="flex flex-wrap items-center gap-3 text-[11px] font-medium text-slate-700">
        <span
          className={`flex items-center gap-1.5 ${hideFreeFlow ? 'opacity-50 line-through' : ''}`}
          title={hideFreeFlow ? 'Đang ẩn ô thông thoáng' : undefined}
        >
          <span
            className="w-3 h-3 rounded-sm border border-blue-400/50"
            style={{
              backgroundColor: CONGESTION_COLORS.free_flow,
              opacity: CONGESTION_OPACITY.free_flow,
            }}
          />
          ≥{ffPct}% Thông thoáng
        </span>
        <span className="flex items-center gap-1.5">
          <span
            className="w-3 h-3 rounded-sm"
            style={{
              backgroundColor: CONGESTION_COLORS.moderate,
              opacity: CONGESTION_OPACITY.moderate,
            }}
          />
          {modPct}–{ffPct}% Chậm
        </span>
        <span className="flex items-center gap-1.5">
          <span
            className="w-3 h-3 rounded-sm"
            style={{
              backgroundColor: CONGESTION_COLORS.congested,
              opacity: CONGESTION_OPACITY.congested,
            }}
          />
          {congPct}–{modPct}% Ùn tắc
        </span>
        <span className="flex items-center gap-1.5">
          <span
            className="w-3 h-3 rounded-sm"
            style={{
              backgroundColor: CONGESTION_COLORS.severe,
              opacity: CONGESTION_OPACITY.severe,
            }}
          />
          &lt;{congPct}% Kẹt nặng
        </span>
        {showNoData && (
          <span className="flex items-center gap-1.5 text-slate-500">
            <span className="w-3 h-1 rounded-full bg-slate-400/60" />
            Chưa có dữ liệu
          </span>
        )}
      </div>
      <div className="text-[10px] text-slate-500">
        Độ đậm tăng theo mức ùn tắc (0.25 → 0.90), kẹt nặng lớp trên cùng · Tin cậy (popup): Cao ≥
        {thresholds.confidence_high_min_buses} xe · TB ≥{thresholds.confidence_medium_min_buses} xe
        · Thấp &lt;{thresholds.confidence_medium_min_buses} xe
      </div>
    </div>
  );
};
