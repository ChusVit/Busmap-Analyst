import React from 'react';
import { Activity, BarChart3, Bus, Clock, Map as MapIcon, Search, Wifi, WifiOff } from 'lucide-react';
import { HorizonType } from '../types/traffic';

interface TopControlBarProps {
  activeTab: 'map' | 'insights';
  onTabChange: (tab: 'map' | 'insights') => void;
  horizon: HorizonType;
  onHorizonChange: (h: HorizonType) => void;
  searchQuery: string;
  onSearchChange: (q: string) => void;
  selectedRoute: string;
  routes: string[];
  onRouteChange: (r: string) => void;
  showBuses: boolean;
  onToggleBuses: () => void;
  wsConnected: boolean;
}

export const TopControlBar: React.FC<TopControlBarProps> = ({
  activeTab,
  onTabChange,
  horizon,
  onHorizonChange,
  searchQuery,
  onSearchChange,
  selectedRoute,
  routes,
  onRouteChange,
  showBuses,
  onToggleBuses,
  wsConnected,
}) => {
  return (
    <header className="fixed top-4 left-4 right-4 z-20 flex flex-wrap items-center justify-between gap-3 pointer-events-none">
      {/* Left: Brand + Search + Route Filter */}
      <div className="flex items-center gap-2 bg-slate-900/90 backdrop-blur-md border border-slate-700/70 rounded-2xl px-3.5 py-2 shadow-2xl pointer-events-auto">
        <div className="flex items-center gap-2 pr-3 border-r border-slate-700/80">
          <div className="w-8 h-8 rounded-xl bg-gradient-to-br from-emerald-500 to-sky-500 flex items-center justify-center shadow-lg">
            <Activity className="w-4 h-4 text-slate-950 stroke-[2.5]" />
          </div>
          <div>
            <div className="text-sm font-bold text-white leading-tight">HCMC Live Traffic</div>
            <div className="text-[10px] text-slate-400 flex items-center gap-1">
              {wsConnected ? (
                <>
                  <Wifi className="w-3 h-3 text-emerald-400" />
                  <span className="text-emerald-400 font-medium">Kafka Stream Live</span>
                </>
              ) : (
                <>
                  <WifiOff className="w-3 h-3 text-amber-400" />
                  <span className="text-amber-400">Reconnecting...</span>
                </>
              )}
            </div>
          </div>
        </div>

        {activeTab === 'map' && (
          <>
            <div className="relative">
              <Search className="w-3.5 h-3.5 text-slate-400 absolute left-2.5 top-1/2 -translate-y-1/2" />
              <input
                type="text"
                value={searchQuery}
                onChange={(e) => onSearchChange(e.target.value)}
                placeholder="Tìm tuyến đường (VD: Phạm Ngọc Thạch)..."
                className="bg-slate-800/80 text-xs text-slate-100 placeholder-slate-400 rounded-xl pl-8 pr-3 py-1.5 w-56 border border-slate-700/70 focus:outline-none focus:border-sky-500"
              />
            </div>

            <select
              value={selectedRoute}
              onChange={(e) => onRouteChange(e.target.value)}
              className="bg-slate-800/80 text-xs text-slate-200 rounded-xl px-2.5 py-1.5 border border-slate-700/70 focus:outline-none focus:border-sky-500"
            >
              <option value="">Tất cả 31 tuyến buýt</option>
              {routes.map((r) => (
                <option key={r} value={r}>
                  Tuyến buýt số {r}
                </option>
              ))}
            </select>

            <button
              onClick={onToggleBuses}
              className={`flex items-center gap-1.5 px-2.5 py-1.5 rounded-xl text-xs font-medium transition border ${
                showBuses
                  ? 'bg-sky-500/20 text-sky-300 border-sky-500/50'
                  : 'bg-slate-800/60 text-slate-400 border-slate-700/60 hover:text-slate-200'
              }`}
              title="Hiện/Ẩn xe buýt cảm biến (Bus Probes)"
            >
              <Bus className="w-3.5 h-3.5" />
              <span>Bus Probes</span>
            </button>
          </>
        )}
      </div>

      {/* Center: Horizon Switcher (Now / +15m / +30m) */}
      {activeTab === 'map' && (
        <div className="flex items-center gap-1 bg-slate-900/90 backdrop-blur-md border border-slate-700/70 rounded-2xl p-1 shadow-2xl pointer-events-auto">
          <Clock className="w-3.5 h-3.5 text-slate-400 ml-2 mr-1" />
          {(
            [
              { id: 'now', label: 'Hiện tại (Now)' },
              { id: '15m', label: 'Dự báo +15p' },
              { id: '30m', label: 'Dự báo +30p' },
            ] as const
          ).map((item) => (
            <button
              key={item.id}
              onClick={() => onHorizonChange(item.id)}
              className={`px-3 py-1.5 rounded-xl text-xs font-semibold transition ${
                horizon === item.id
                  ? 'bg-sky-500 text-slate-950 shadow'
                  : 'text-slate-300 hover:bg-slate-800'
              }`}
            >
              {item.label}
            </button>
          ))}
        </div>
      )}

      {/* Right: View Switcher (Live Map vs Insights Dashboard) */}
      <div className="flex items-center gap-1 bg-slate-900/90 backdrop-blur-md border border-slate-700/70 rounded-2xl p-1 shadow-2xl pointer-events-auto">
        <button
          onClick={() => onTabChange('map')}
          className={`flex items-center gap-1.5 px-3 py-1.5 rounded-xl text-xs font-semibold transition ${
            activeTab === 'map'
              ? 'bg-emerald-500 text-slate-950 shadow'
              : 'text-slate-300 hover:bg-slate-800'
          }`}
        >
          <MapIcon className="w-3.5 h-3.5" />
          <span>Bản đồ Live</span>
        </button>
        <button
          onClick={() => onTabChange('insights')}
          className={`flex items-center gap-1.5 px-3 py-1.5 rounded-xl text-xs font-semibold transition ${
            activeTab === 'insights'
              ? 'bg-emerald-500 text-slate-950 shadow'
              : 'text-slate-300 hover:bg-slate-800'
          }`}
        >
          <BarChart3 className="w-3.5 h-3.5" />
          <span>Phân tích & Insights</span>
        </button>
      </div>
    </header>
  );
};
