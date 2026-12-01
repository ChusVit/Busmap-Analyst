import React from 'react';
import { CloudRain, Flag, Pause, Play, RotateCcw, Sun } from 'lucide-react';
import { ReplayStatus, ScenarioType } from '../types/traffic';

interface ReplayDockProps {
  status: ReplayStatus | null;
  onControl: (payload: {
    action?: 'play' | 'pause' | 'reset' | 'configure';
    speed_multiplier?: number;
    scenario?: ScenarioType;
  }) => void;
}

export const ReplayDock: React.FC<ReplayDockProps> = ({ status, onControl }) => {
  if (!status) return null;

  const scenarios: Array<{ id: ScenarioType; label: string; icon: React.ReactNode }> = [
    { id: 'weekday_rush', label: 'Cao điểm thường', icon: <Sun className="w-3.5 h-3.5" /> },
    { id: 'parade_apr27', label: 'Diễu binh 27/04', icon: <Flag className="w-3.5 h-3.5" /> },
    { id: 'heavy_rain', label: 'Mưa lớn TP.HCM', icon: <CloudRain className="w-3.5 h-3.5" /> },
  ];

  return (
    <div className="fixed bottom-4 left-4 z-20 frosted-panel rounded-2xl px-4 py-3 max-w-[94vw]">
      <div className="flex flex-wrap items-center gap-4">
        {/* Playback Controls */}
        <div className="flex items-center gap-1.5">
          <button
            onClick={() => onControl({ action: status.is_playing ? 'pause' : 'play' })}
            className="w-9 h-9 rounded-xl bg-teal-600 hover:bg-teal-700 active:scale-95 text-white flex items-center justify-center transition shadow-sm"
            title={status.is_playing ? 'Tạm dừng Stream' : 'Chạy Stream Replay'}
            aria-label={status.is_playing ? 'Tạm dừng Stream' : 'Chạy Stream Replay'}
          >
            {status.is_playing ? (
              <Pause className="w-4 h-4 fill-current" />
            ) : (
              <Play className="w-4 h-4 fill-current ml-0.5" />
            )}
          </button>
          <button
            onClick={() => onControl({ action: 'reset' })}
            className="w-9 h-9 rounded-xl bg-slate-100 hover:bg-slate-200/80 text-slate-600 hover:text-slate-900 flex items-center justify-center transition"
            title="Reset khung giờ"
            aria-label="Reset khung giờ"
          >
            <RotateCcw className="w-3.5 h-3.5" />
          </button>
        </div>

        {/* Simulated Vietnam Clock */}
        <div className="pr-4 border-r border-slate-200/90">
          <div className="text-[10px] uppercase tracking-wider text-slate-500 font-semibold">
            Stream Replay (UTC+7)
          </div>
          <div className="text-sm font-mono-data font-bold text-slate-900">{status.sim_time_vn}</div>
        </div>

        {/* Scenario Switcher */}
        <div className="flex items-center gap-1 bg-slate-100/90 p-1 rounded-xl border border-slate-200/70">
          {scenarios.map((s) => (
            <button
              key={s.id}
              onClick={() => onControl({ action: 'configure', scenario: s.id })}
              className={`flex items-center gap-1.5 px-2.5 py-1.5 rounded-lg text-xs font-semibold transition ${
                status.scenario === s.id
                  ? 'bg-white text-slate-900 shadow-sm ring-1 ring-slate-900/5'
                  : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              <span className={status.scenario === s.id ? 'text-teal-600' : 'text-slate-400'}>
                {s.icon}
              </span>
              <span>{s.label}</span>
            </button>
          ))}
        </div>

        {/* Speed Multiplier */}
        <div className="flex items-center gap-1">
          {[10, 30, 60].map((spd) => (
            <button
              key={spd}
              onClick={() => onControl({ action: 'configure', speed_multiplier: spd })}
              className={`px-2.5 py-1.5 rounded-lg text-xs font-mono-data font-semibold transition border ${
                status.speed_multiplier === spd
                  ? 'bg-teal-50 text-teal-800 border-teal-200'
                  : 'bg-white text-slate-500 border-slate-200 hover:text-slate-800'
              }`}
            >
              {spd}x
            </button>
          ))}
        </div>

        {/* Live Telemetry Counters */}
        <div className="hidden xl:flex items-center gap-5 pl-4 border-l border-slate-200/90 text-xs">
          <div>
            <div className="text-[10px] font-medium text-slate-500">TB Toàn TP</div>
            <div className="font-mono-data font-bold text-slate-900">
              {status.avg_city_speed_kmh} <span className="text-[10px] font-normal text-slate-500">km/h</span>
            </div>
          </div>
          <div>
            <div className="text-[10px] font-medium text-slate-500">Tuyến kẹt (&lt;0.6x)</div>
            <div className="font-mono-data font-bold text-orange-600">
              {status.congested_corridors}{' '}
              <span className="text-red-600 font-semibold">({status.severe_corridors} nặng)</span>
            </div>
          </div>
          <div>
            <div className="text-[10px] font-medium text-slate-500">Dwell-time lọc</div>
            <div className="font-mono-data font-semibold text-slate-700">
              {status.dwell_filtered_total.toLocaleString()}
            </div>
          </div>
          <div>
            <div className="text-[10px] font-medium text-slate-500">GPS Records</div>
            <div className="font-mono-data font-bold text-teal-700">
              {status.records_processed.toLocaleString()}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
};
