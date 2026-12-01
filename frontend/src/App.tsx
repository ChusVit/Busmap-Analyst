import React, { useState } from 'react';
import { BarChart3, Database, Map as MapIcon } from 'lucide-react';
import { TrafficMap } from './components/TrafficMap';

export default function App() {
  const [activeTab, setActiveTab] = useState<'map' | 'insights'>('map');

  return (
    <div className="relative w-screen h-screen bg-[#F7F8FA] overflow-hidden">
      <header className="fixed top-4 left-4 right-4 z-20 flex items-center justify-between gap-3 pointer-events-none">
        <div className="frosted-panel flex items-center gap-2.5 rounded-2xl px-4 py-2.5 pointer-events-auto">
          <div className="w-8 h-8 rounded-xl bg-teal-600 flex items-center justify-center text-white font-bold text-xs">
            BK
          </div>
          <div>
            <div className="text-sm font-extrabold text-slate-900 leading-tight">
              HCMC Traffic Analytics (CO5135)
            </div>
            <div className="text-[11px] text-amber-700 font-semibold">
              Phase 0 — Đang chờ dữ liệu thật từ Batch & Streaming Pipeline
            </div>
          </div>
        </div>

        <div className="frosted-panel flex items-center gap-1 rounded-2xl p-1 pointer-events-auto">
          <button
            onClick={() => setActiveTab('map')}
            className={`flex items-center gap-1.5 px-3.5 py-1.5 rounded-xl text-xs font-semibold transition ${
              activeTab === 'map'
                ? 'bg-teal-600 text-white shadow-sm'
                : 'text-slate-600 hover:text-slate-900 hover:bg-slate-100'
            }`}
          >
            <MapIcon className="w-3.5 h-3.5" />
            <span>Bản đồ Live</span>
          </button>
          <button
            onClick={() => setActiveTab('insights')}
            className={`flex items-center gap-1.5 px-3.5 py-1.5 rounded-xl text-xs font-semibold transition ${
              activeTab === 'insights'
                ? 'bg-teal-600 text-white shadow-sm'
                : 'text-slate-600 hover:text-slate-900 hover:bg-slate-100'
            }`}
          >
            <BarChart3 className="w-3.5 h-3.5" />
            <span>Kết quả Phân tích</span>
          </button>
        </div>
      </header>

      {activeTab === 'map' ? (
        <>
          <TrafficMap
            geojson={null}
            horizon="now"
            selectedCorridorId={null}
            flyToCoords={null}
            tripOverlay={null}
            onSelectCorridor={() => {}}
          />
          <div className="fixed bottom-6 left-1/2 -translate-x-1/2 z-20 frosted-panel rounded-2xl px-5 py-3 flex items-center gap-3 text-xs text-slate-700">
            <Database className="w-4 h-4 text-amber-600 shrink-0" />
            <span>
              <b>Chưa có dữ liệu streaming thật (HTTP 503):</b> Bản đồ sẽ hiển thị lưới ô thật sau khi hoàn thành Phase 1–7.
            </span>
          </div>
        </>
      ) : (
        <div className="w-full h-full flex items-center justify-center px-6">
          <div className="bento-card max-w-lg rounded-2xl p-8 text-center space-y-3">
            <div className="w-12 h-12 rounded-2xl bg-amber-50 text-amber-600 flex items-center justify-center mx-auto">
              <Database className="w-6 h-6" />
            </div>
            <h1 className="text-lg font-extrabold text-slate-900">
              Chưa có kết quả phân tích (results not generated yet)
            </h1>
            <p className="text-sm text-slate-600 leading-relaxed">
              Toàn bộ dữ liệu giả lập đã được gỡ bỏ ở <b>S0.5</b>. Các biểu đồ và bảng số liệu cho RQ1–RQ4 sẽ được nạp tự động từ thư mục <code>results/*.json</code> sau khi chạy Spark Batch Pipeline trên tập dữ liệu thật 34 GB.
            </p>
          </div>
        </div>
      )}
    </div>
  );
}
