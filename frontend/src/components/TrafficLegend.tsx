import React from 'react';
import { CONGESTION_COLORS, ThresholdsConfig } from '../types/traffic';

interface TrafficLegendProps {
  thresholds: ThresholdsConfig | null;
}

const PCT_FACTOR = 100;

export const TrafficLegend: React.FC<TrafficLegendProps> = ({ thresholds }) => {
  if (!thresholds) return null;

  const ffPct = Math.round(thresholds.free_flow_min * PCT_FACTOR);
  const modPct = Math.round(thresholds.moderate_min * PCT_FACTOR);
  const congPct = Math.round(thresholds.congested_min * PCT_FACTOR);

  return (
    <div className="fixed bottom-6 left-4 z-20 frosted-panel rounded-2xl px-4 py-3 space-y-1.5">
      <div className="text-[10px] font-bold uppercase tracking-wider text-slate-500">
        Chỉ số tốc độ r = v / v_ff (từ config/project.yaml)
      </div>
      <div className="flex flex-wrap items-center gap-3 text-[11px] font-medium text-slate-700">
        <span className="flex items-center gap-1.5">
          <span
            className="w-3 h-3 rounded-sm"
            style={{ backgroundColor: CONGESTION_COLORS.free_flow }}
          />
          ≥{ffPct}% Thông thoáng
        </span>
        <span className="flex items-center gap-1.5">
          <span
            className="w-3 h-3 rounded-sm"
            style={{ backgroundColor: CONGESTION_COLORS.moderate }}
          />
          {modPct}–{ffPct}% Chậm
        </span>
        <span className="flex items-center gap-1.5">
          <span
            className="w-3 h-3 rounded-sm"
            style={{ backgroundColor: CONGESTION_COLORS.congested }}
          />
          {congPct}–{modPct}% Ùn tắc
        </span>
        <span className="flex items-center gap-1.5">
          <span
            className="w-3 h-3 rounded-sm"
            style={{ backgroundColor: CONGESTION_COLORS.severe }}
          />
          &lt;{congPct}% Nặng
        </span>
      </div>
      <div className="text-[10px] text-slate-500">
        Độ tin cậy (độ đậm ô): Cao ≥{thresholds.confidence_high_min_buses} xe · Trung bình ≥
        {thresholds.confidence_medium_min_buses} xe · Thấp &lt;
        {thresholds.confidence_medium_min_buses} xe
      </div>
    </div>
  );
};
