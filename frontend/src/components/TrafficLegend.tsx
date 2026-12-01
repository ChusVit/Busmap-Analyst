import React from 'react';

export const TrafficLegend: React.FC = () => {
  return (
    <div className="fixed bottom-24 left-4 z-20 frosted-panel rounded-2xl px-3.5 py-2.5">
      <div className="flex items-center justify-between gap-4 mb-1.5">
        <span className="text-[10px] font-bold uppercase tracking-wider text-slate-500">
          Lưu thông (% so với 05:00 sáng)
        </span>
      </div>
      <div className="flex items-center gap-3 text-[11px] font-medium text-slate-700">
        <span className="flex items-center gap-1.5">
          <span className="w-3 h-1.5 rounded-full bg-emerald-500" /> ≥80% Thoáng
        </span>
        <span className="flex items-center gap-1.5">
          <span className="w-3 h-1.5 rounded-full bg-amber-500" /> 60–80% Chậm
        </span>
        <span className="flex items-center gap-1.5">
          <span className="w-3 h-1.5 rounded-full bg-orange-500" /> 40–60% Kẹt
        </span>
        <span className="flex items-center gap-1.5">
          <span className="w-3 h-1.5 rounded-full bg-red-600" /> &lt;40% Nặng
        </span>
      </div>
    </div>
  );
};
