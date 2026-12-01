import React from 'react';

export const TrafficLegend: React.FC = () => {
  return (
    <div className="fixed bottom-24 left-4 z-20 bg-slate-900/90 backdrop-blur-md border border-slate-700/70 rounded-xl px-3 py-2 shadow-xl">
      <div className="text-[10px] font-semibold uppercase tracking-wider text-slate-400 mb-1.5">
        Mức độ kẹt xe (Tỷ lệ tốc độ / Thông thoáng)
      </div>
      <div className="flex items-center gap-3 text-[11px] text-slate-200">
        <span className="flex items-center gap-1.5">
          <span className="w-3 h-1.5 rounded-full bg-emerald-500" /> ≥80% Thoáng
        </span>
        <span className="flex items-center gap-1.5">
          <span className="w-3 h-1.5 rounded-full bg-amber-500" /> 60–80% Chậm
        </span>
        <span className="flex items-center gap-1.5">
          <span className="w-3 h-1.5 rounded-full bg-orange-500" /> 40–60% Kẹt xe
        </span>
        <span className="flex items-center gap-1.5">
          <span className="w-3 h-1.5 rounded-full bg-red-500" /> &lt;40% Nghiêm trọng
        </span>
      </div>
    </div>
  );
};
