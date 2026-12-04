import React from 'react';
import { Pause, Play, Radio, History } from 'lucide-react';
import { HistoryRun } from '../types/traffic';

interface ReplayBarProps {
  runs: HistoryRun[];
  selectedRunId: string; // 'live' or run_id
  onSelectRun: (runId: string) => void;
  windowIndex: number;
  onChangeWindowIndex: (idx: number) => void;
  isPlaying: boolean;
  onTogglePlay: () => void;
  playSpeed: 1 | 2 | 4;
  onChangePlaySpeed: (spd: 1 | 2 | 4) => void;
  currentWindowLabel: string;
}

function formatShortTime(iso: string | undefined): string {
  if (!iso) return '—';
  const m = iso.match(/T(\d{2}:\d{2})/);
  return m ? m[1] : iso;
}

export const ReplayBar: React.FC<ReplayBarProps> = ({
  runs,
  selectedRunId,
  onSelectRun,
  windowIndex,
  onChangeWindowIndex,
  isPlaying,
  onTogglePlay,
  playSpeed,
  onChangePlaySpeed,
  currentWindowLabel,
}) => {
  const isLive = selectedRunId === 'live';
  const activeRun = runs.find((r) => r.run_id === selectedRunId) || null;
  const maxIdx = activeRun ? Math.max(0, activeRun.windows.length - 1) : 0;

  return (
    <div className="fixed bottom-6 right-16 z-20 frosted-panel rounded-2xl px-4 py-2.5 flex flex-wrap items-center gap-3 text-xs max-w-[740px]">
      <div className="flex items-center gap-2">
        {isLive ? (
          <span className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full bg-emerald-100 text-emerald-800 border border-emerald-200 font-bold text-[10px]">
            <Radio className="w-3 h-3 animate-pulse" />
            LIVE
          </span>
        ) : (
          <span className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full bg-amber-100 text-amber-900 border border-amber-200 font-bold text-[10px]">
            <History className="w-3 h-3" />
            PHÁT LẠI
          </span>
        )}
        <select
          value={selectedRunId}
          onChange={(e) => onSelectRun(e.target.value)}
          className="bg-white/90 border border-slate-200 rounded-lg px-2 py-1 text-[11px] font-semibold text-slate-800 focus:outline-none focus:ring-2 focus:ring-teal-500"
          aria-label="Chọn nguồn thời gian"
        >
          <option value="live">LIVE (Postgres live_cell_state)</option>
          {runs.map((r) => (
            <option key={`${r.run_id}_${r.date_vn}`} value={r.run_id}>
              {r.run_id} · {r.date_vn} ({formatShortTime(r.first_window_start)}–
              {formatShortTime(r.last_window_start)}, {r.n_windows} cửa sổ)
            </option>
          ))}
        </select>
      </div>

      {!isLive && activeRun && (
        <div className="flex items-center gap-2.5 flex-1 min-w-[260px]">
          <button
            onClick={onTogglePlay}
            className="w-7 h-7 rounded-lg bg-teal-600 hover:bg-teal-700 text-white flex items-center justify-center shrink-0 transition"
            title={isPlaying ? 'Tạm dừng' : 'Phát lại'}
          >
            {isPlaying ? <Pause className="w-3.5 h-3.5" /> : <Play className="w-3.5 h-3.5 ml-0.5" />}
          </button>

          <input
            type="range"
            min={0}
            max={maxIdx}
            value={Math.min(windowIndex, maxIdx)}
            onChange={(e) => onChangeWindowIndex(Number(e.target.value))}
            className="flex-1 accent-teal-600 cursor-pointer"
            aria-label="Thanh trượt cửa sổ thời gian"
          />

          <span className="font-mono text-[11px] font-bold text-slate-800 whitespace-nowrap">
            {formatShortTime(currentWindowLabel)}
          </span>

          <div className="flex items-center bg-slate-100 rounded-lg p-0.5 text-[10px] font-bold">
            {([1, 2, 4] as const).map((spd) => (
              <button
                key={spd}
                onClick={() => onChangePlaySpeed(spd)}
                className={`px-1.5 py-0.5 rounded-md transition ${
                  playSpeed === spd
                    ? 'bg-teal-600 text-white shadow-sm'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                {spd}×
              </button>
            ))}
          </div>
        </div>
      )}
    </div>
  );
};
