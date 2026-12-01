import React from 'react';
import { Activity, BarChart3, Bus, Clock, Map as MapIcon, Navigation, Search } from 'lucide-react';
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
  showPlanner: boolean;
  onTogglePlanner: () => void;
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
  showPlanner,
  onTogglePlanner,
  wsConnected,
}) => {
  return (
    <header className="fixed top-4 left-4 right-4 z-20 flex flex-wrap items-center justify-between gap-3 pointer-events-none">
      {/* Left: Brand Identity + Search + Route Filter */}
      <div className="frosted-panel flex items-center gap-2.5 rounded-2xl px-3.5 py-2 pointer-events-auto">
        <div className="flex items-center gap-2.5 pr-3 border-r border-slate-200/80">
          <div className="w-8 h-8 rounded-xl bg-teal-600 flex items-center justify-center shadow-sm">
            <Activity className="w-4 h-4 text-white stroke-[2.5]" />
          </div>
          <div>
            <div className="text-[13px] font-extrabold tracking-tight text-slate-900 leading-tight">
              HCMC Live Traffic
            </div>
            <div className="text-[10px] font-semibold flex items-center gap-1.5 mt-0.5">
              <span
                className={`w-1.5 h-1.5 rounded-full ${
                  wsConnected ? 'bg-emerald-500 animate-pulse' : 'bg-amber-500'
                }`}
              />
              <span className={wsConnected ? 'text-emerald-700' : 'text-amber-700'}>
                {wsConnected ? 'Kafka Stream Live' : 'Đang kết nối...'}
              </span>
            </div>
          </div>
        </div>

        {activeTab === 'map' && (
          <>
            <div className="relative">
              <Search className="w-3.5 h-3.5 text-slate-400 absolute left-3 top-1/2 -translate-y-1/2" />
              <input
                type="text"
                value={searchQuery}
                onChange={(e) => onSearchChange(e.target.value)}
                placeholder="Tìm tuyến đường (Phạm Ngọc Thạch...)"
                aria-label="Tìm kiếm tuyến đường"
                className="bg-slate-100/90 hover:bg-slate-100 focus:bg-white text-xs text-slate-900 placeholder-slate-400 rounded-xl pl-8 pr-3 py-2 w-56 border border-slate-200/80 focus:outline-none focus:ring-2 focus:ring-teal-500/30 focus:border-teal-500 transition"
              />
            </div>

            <select
              value={selectedRoute}
              onChange={(e) => onRouteChange(e.target.value)}
              aria-label="Lọc theo tuyến xe buýt"
              className="bg-slate-100/90 hover:bg-slate-100 focus:bg-white text-xs font-medium text-slate-800 rounded-xl px-3 py-2 border border-slate-200/80 focus:outline-none focus:ring-2 focus:ring-teal-500/30 focus:border-teal-500 transition cursor-pointer"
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
              className={`flex items-center gap-1.5 px-3 py-2 rounded-xl text-xs font-semibold transition border ${
                showBuses
                  ? 'bg-teal-50 text-teal-800 border-teal-200 shadow-sm'
                  : 'bg-white text-slate-500 border-slate-200 hover:text-slate-800 hover:bg-slate-50'
              }`}
              title="Hiện/Ẩn xe buýt cảm biến (Bus Probes)"
            >
              <Bus className="w-3.5 h-3.5" />
              <span>Bus Probes</span>
            </button>

            <button
              onClick={onTogglePlanner}
              className={`flex items-center gap-1.5 px-3 py-2 rounded-xl text-xs font-bold transition border ${
                showPlanner
                  ? 'bg-teal-600 text-white border-teal-600 shadow-sm'
                  : 'bg-slate-900 text-white border-slate-900 hover:bg-slate-800 shadow-sm'
              }`}
              title="Gợi ý giờ xuất phát đi xe buýt đúng giờ"
            >
              <Navigation className="w-3.5 h-3.5" />
              <span>Lên lịch đi Bus</span>
            </button>
          </>
        )}
      </div>

      {/* Center: Horizon Switcher (Now / +15m / +30m) */}
      {activeTab === 'map' && (
        <div className="frosted-panel flex items-center gap-1 rounded-2xl p-1 pointer-events-auto">
          <Clock className="w-3.5 h-3.5 text-slate-400 ml-2.5 mr-1" />
          {(
            [
              { id: 'now', label: 'Hiện tại' },
              { id: '15m', label: 'Dự báo +15p' },
              { id: '30m', label: 'Dự báo +30p' },
            ] as const
          ).map((item) => (
            <button
              key={item.id}
              onClick={() => onHorizonChange(item.id)}
              className={`px-3.5 py-1.5 rounded-xl text-xs font-semibold transition ${
                horizon === item.id
                  ? 'bg-slate-900 text-white shadow-sm'
                  : 'text-slate-600 hover:text-slate-900 hover:bg-slate-100/80'
              }`}
            >
              {item.label}
            </button>
          ))}
        </div>
      )}

      {/* Right: Primary Navigation Switcher */}
      <div className="frosted-panel flex items-center gap-1 rounded-2xl p-1 pointer-events-auto">
        <button
          onClick={() => onTabChange('map')}
          className={`flex items-center gap-1.5 px-3.5 py-1.5 rounded-xl text-xs font-semibold transition ${
            activeTab === 'map'
              ? 'bg-teal-600 text-white shadow-sm'
              : 'text-slate-600 hover:text-slate-900 hover:bg-slate-100/80'
          }`}
        >
          <MapIcon className="w-3.5 h-3.5" />
          <span>Bản đồ Live</span>
        </button>
        <button
          onClick={() => onTabChange('insights')}
          className={`flex items-center gap-1.5 px-3.5 py-1.5 rounded-xl text-xs font-semibold transition ${
            activeTab === 'insights'
              ? 'bg-teal-600 text-white shadow-sm'
              : 'text-slate-600 hover:text-slate-900 hover:bg-slate-100/80'
          }`}
        >
          <BarChart3 className="w-3.5 h-3.5" />
          <span>Phân tích & Insights</span>
        </button>
      </div>
    </header>
  );
};
