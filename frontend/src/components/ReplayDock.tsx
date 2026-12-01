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
    <div className="fixed bottom-4 left-4 z-20 bg-slate-900/92 backdrop-blur-md border border-slate-700/75 rounded-2xl px-4 py-3 shadow-2xl max-w-[92vw]">
      <div className="flex flex-wrap items-center gap-4">
        {/* Playback controls */}
        <div className="flex items-center gap-1.5">
          <button
            onClick={() => onControl({ action: status.is_playing ? 'pause' : 'play' })}
            className="w-9 h-9 rounded-xl bg-sky-500 hover:bg-sky-400 text-slate-950 flex items-center justify-center transition shadow"
            title={status.is_playing ? 'Tạm dừng Stream' : 'Chạy Stream Replay'}
          >
            {status.is_playing ? <Pause className="w-4 h-4 fill-current" /> : <Play className="w-4 h-4 fill-current ml-0.5" />}
          </button>
          <button
            onClick={() => onControl({ action: 'reset' })}
            className="w-8 h-8 rounded-xl bg-slate-800 hover:bg-slate-700 text-slate-300 flex items-center justify-center transition"
            title="Reset khung giờ"
          >
            <RotateCcw className="w-3.5 h-3.5" />
          </button>
        </div>

        {/* Simulated Vietnam Clock */}
        <div className="pr-3 border-r border-slate-700/80">
          <div className="text-[10px] uppercase tracking-wider text-slate-400 font-semibold">
            Stream Replay Clock (UTC+7)
          </div>
          <div className="text-sm font-mono font-bold text-white">{status.sim_time_vn}</div>
        </div>

        {/* Scenario Switcher */}
        <div className="flex items-center gap-1 bg-slate-800/80 p-1 rounded-xl border border-slate-700/60">
          {scenarios.map((s) => (
            <button
              key={s.id}
              onClick={() => onControl({ action: 'configure', scenario: s.id })}
              className={`flex items-center gap-1.5 px-2.5 py-1 rounded-lg text-xs font-medium transition ${
                status.scenario === s.id
                  ? 'bg-amber-500 text-slate-950 font-semibold shadow'
                  : 'text-slate-300 hover:bg-slate-700/70'
              }`}
            >
              {s.icon}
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
              className={`px-2 py-1 rounded-lg text-xs font-mono font-semibold transition ${
                status.speed_multiplier === spd
                  ? 'bg-emerald-500/25 text-emerald-300 border border-emerald-500/50'
                  : 'bg-slate-800 text-slate-400 hover:text-slate-200'
              }`}
            >
              {spd}x
            </button>
          ))}
        </div>

        {/* Live Telemetry Counters */}
        <div className="hidden xl:flex items-center gap-4 pl-3 border-l border-slate-700/80 text-xs">
          <div>
            <div className="text-[10px] text-slate-400">TB Toàn TP</div>
            <div className="font-bold text-sky-300">{status.avg_city_speed_kmh} km/h</div>
          </div>
          <div>
            <div className="text-[10px] text-slate-400">Tuyến kẹt (&lt;0.6x)</div>
            <div className="font-bold text-orange-400">
              {status.congested_corridors} <span className="text-red-400">({status.severe_corridors} nặng)</span>
            </div>
          </div>
          <div>
            <div className="text-[10px] text-slate-400">Dwell-time đã lọc</div>
            <div className="font-mono font-semibold text-slate-200">
              {status.dwell_filtered_total.toLocaleString()}
            </div>
          </div>
          <div>
            <div className="text-[10px] text-slate-400">GPS Records</div>
            <div className="font-mono font-semibold text-emerald-300">
              {status.records_processed.toLocaleString()}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
};
