import React, { useEffect, useState } from 'react';
import {
  ArrowUpDown,
  Bus,
  Clock,
  Footprints,
  MapPin,
  Navigation,
  Sparkles,
  Timer,
  X,
} from 'lucide-react';
import {
  ActiveTripOverlay,
  CONGESTION_COLORS,
  CONGESTION_LABELS,
  CongestionLevel,
  ScenarioType,
} from '../types/traffic';
import { fetchPlannerPlaces, planBusTrip } from '../services/api';

interface TripPlannerPanelProps {
  isOpen: boolean;
  currentScenario: ScenarioType;
  onClose: () => void;
  onShowTripOverlay: (overlay: ActiveTripOverlay | null) => void;
}

interface Place {
  id: string;
  name: string;
  district: string;
}

export const TripPlannerPanel: React.FC<TripPlannerPanelProps> = ({
  isOpen,
  currentScenario,
  onClose,
  onShowTripOverlay,
}) => {
  const [places, setPlaces] = useState<Place[]>([]);
  const [originId, setOriginId] = useState('bachkhoa');
  const [destId, setDestId] = useState('dhqg');
  const [arriveBy, setArriveBy] = useState('08:30');
  const [earlyBuffer, setEarlyBuffer] = useState(10);
  const [scenario, setScenario] = useState<ScenarioType>(currentScenario);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [result, setResult] = useState<any | null>(null);

  useEffect(() => {
    setScenario(currentScenario);
  }, [currentScenario]);

  useEffect(() => {
    fetchPlannerPlaces().then(setPlaces).catch(console.error);
  }, []);

  const buildOverlay = (planData: any, opt: any): ActiveTripOverlay => ({
    route_no: opt.route_no,
    route_name: opt.route_name,
    congestion_level: opt.congestion_level,
    origin: planData.origin,
    destination: planData.destination,
    path_coordinates: opt.path_coordinates,
    walk_origin_coords: opt.walk_origin_coords,
    walk_dest_coords: opt.walk_dest_coords,
  });

  const runPlanner = async (
    o = originId,
    d = destId,
    t = arriveBy,
    buf = earlyBuffer,
    sc = scenario
  ) => {
    if (!o || !d) return;
    setLoading(true);
    setError(null);
    try {
      const data = await planBusTrip({
        origin_id: o,
        destination_id: d,
        arrive_by: t,
        early_buffer_min: buf,
        scenario: sc,
      });
      setResult(data);
      if (data.options && data.options.length > 0) {
        onShowTripOverlay(buildOverlay(data, data.options[0]));
      } else {
        onShowTripOverlay(null);
      }
    } catch (e: any) {
      setError(e.message || 'Lỗi tính toán lộ trình');
    } finally {
      setLoading(false);
    }
  };

  // Auto-calculate initial example when opened, or restore active overlay on re-open
  useEffect(() => {
    if (!isOpen) return;
    if (!result) {
      runPlanner();
    } else if (result.options && result.options.length > 0) {
      onShowTripOverlay(buildOverlay(result, result.options[0]));
    }
  }, [isOpen]);

  if (!isOpen) return null;

  const handleSwap = () => {
    const nextO = destId;
    const nextD = originId;
    setOriginId(nextO);
    setDestId(nextD);
    runPlanner(nextO, nextD, arriveBy, earlyBuffer, scenario);
  };

  return (
    <aside className="fixed top-20 left-4 bottom-24 z-30 w-[410px] max-w-[92vw] frosted-panel rounded-2xl flex flex-col overflow-hidden">
      {/* Header */}
      <div className="px-5 py-4 border-b border-slate-200/80 flex items-center justify-between bg-white/75">
        <div className="flex items-center gap-2.5">
          <div className="w-8 h-8 rounded-xl bg-teal-600 text-white flex items-center justify-center shadow-sm">
            <Navigation className="w-4 h-4" />
          </div>
          <div>
            <h2 className="text-sm font-extrabold text-slate-900 tracking-tight">
              Gợi ý Giờ Xuất Phát Đi Bus
            </h2>
            <p className="text-[11px] text-slate-500">
              Tính theo dự báo kẹt xe thực tế & khoảng đệm đến sớm
            </p>
          </div>
        </div>
        <button
          onClick={onClose}
          aria-label="Đóng bảng lên lịch đi bus"
          className="p-1.5 rounded-xl text-slate-400 hover:text-slate-900 hover:bg-slate-100 transition"
        >
          <X className="w-4 h-4" />
        </button>
      </div>

      {/* Form + Results Scrollable Area */}
      <div className="flex-1 overflow-y-auto p-4 space-y-4">
        {/* Origin & Destination Inputs */}
        <div className="bg-white rounded-2xl p-3.5 border border-slate-200/80 shadow-sm space-y-2.5 relative">
          <div>
            <label className="text-[10px] font-bold uppercase tracking-wider text-slate-500 flex items-center gap-1 mb-1">
              <span className="w-2 h-2 rounded-full bg-teal-600" /> Điểm xuất phát (Hiện tại)
            </label>
            <select
              value={originId}
              onChange={(e) => setOriginId(e.target.value)}
              className="w-full bg-slate-50 hover:bg-slate-100 focus:bg-white text-xs font-medium text-slate-900 rounded-xl px-3 py-2 border border-slate-200 focus:outline-none focus:ring-2 focus:ring-teal-500/30 focus:border-teal-500"
            >
              {places.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.name}
                </option>
              ))}
            </select>
          </div>

          <div className="flex justify-end -my-1 pr-1">
            <button
              type="button"
              onClick={handleSwap}
              className="inline-flex items-center gap-1 px-2 py-1 rounded-lg bg-slate-100 hover:bg-slate-200 text-[10px] font-semibold text-slate-600 transition"
              title="Đảo chiều đi/đến"
            >
              <ArrowUpDown className="w-3 h-3" /> Đảo chiều
            </button>
          </div>

          <div>
            <label className="text-[10px] font-bold uppercase tracking-wider text-slate-500 flex items-center gap-1 mb-1">
              <MapPin className="w-3 h-3 text-rose-600" /> Địa chỉ cần tới
            </label>
            <select
              value={destId}
              onChange={(e) => setDestId(e.target.value)}
              className="w-full bg-slate-50 hover:bg-slate-100 focus:bg-white text-xs font-medium text-slate-900 rounded-xl px-3 py-2 border border-slate-200 focus:outline-none focus:ring-2 focus:ring-teal-500/30 focus:border-teal-500"
            >
              {places.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.name}
                </option>
              ))}
            </select>
          </div>

          {/* Target Arrival Time + Early Safety Buffer */}
          <div className="grid grid-cols-2 gap-2.5 pt-1">
            <div>
              <label className="text-[10px] font-bold uppercase tracking-wider text-slate-500 flex items-center gap-1 mb-1">
                <Clock className="w-3 h-3 text-slate-400" /> Giờ cần có mặt
              </label>
              <input
                type="time"
                value={arriveBy}
                onChange={(e) => setArriveBy(e.target.value)}
                className="w-full bg-slate-50 focus:bg-white font-mono-data text-xs font-bold text-slate-900 rounded-xl px-3 py-2 border border-slate-200 focus:outline-none focus:ring-2 focus:ring-teal-500/30 focus:border-teal-500"
              />
            </div>

            <div>
              <label className="text-[10px] font-bold uppercase tracking-wider text-slate-500 flex items-center gap-1 mb-1">
                <Timer className="w-3 h-3 text-slate-400" /> Muốn đến sớm
              </label>
              <div className="grid grid-cols-4 gap-1">
                {[0, 5, 10, 15].map((m) => (
                  <button
                    key={m}
                    type="button"
                    onClick={() => setEarlyBuffer(m)}
                    className={`py-2 rounded-lg text-[11px] font-mono-data font-bold transition border ${
                      earlyBuffer === m
                        ? 'bg-teal-600 text-white border-teal-600 shadow-sm'
                        : 'bg-slate-50 text-slate-600 border-slate-200 hover:bg-slate-100'
                    }`}
                  >
                    {m === 0 ? '0p' : `${m}p`}
                  </button>
                ))}
              </div>
            </div>
          </div>

          <button
            type="button"
            onClick={() => runPlanner()}
            disabled={loading}
            className="w-full mt-1 py-2.5 rounded-xl bg-slate-900 hover:bg-slate-800 active:scale-[0.99] text-white text-xs font-bold flex items-center justify-center gap-2 transition shadow-sm disabled:opacity-60"
          >
            <Sparkles className="w-3.5 h-3.5 text-teal-400" />
            <span>{loading ? 'Đang tính dự báo kẹt xe...' : 'Tính giờ nên rời khỏi nhà'}</span>
          </button>
        </div>

        {error && (
          <div className="rounded-xl bg-rose-50 border border-rose-200 px-3.5 py-2.5 text-xs font-medium text-rose-700">
            {error}
          </div>
        )}

        {/* Recommended Bus Options */}
        {result && result.options && result.options.length > 0 && (
          <div className="space-y-3">
            <div className="text-[11px] font-bold uppercase tracking-wider text-slate-500">
              Phương án đề xuất ({result.options.length} tuyến phù hợp nhất)
            </div>

            {result.options.map((opt: any) => {
              const lvl = opt.congestion_level as CongestionLevel;
              const color = CONGESTION_COLORS[lvl] || '#0d9488';
              return (
                <div
                  key={opt.route_no}
                  className={`bg-white rounded-2xl p-4 border transition shadow-sm ${
                    opt.is_recommended
                      ? 'border-teal-500/60 ring-2 ring-teal-500/15'
                      : 'border-slate-200/80'
                  }`}
                >
                  {/* Top Hero Departure Time */}
                  <div className="flex items-start justify-between gap-2 pb-3 border-b border-slate-100">
                    <div>
                      <div className="flex items-center gap-1.5 mb-1">
                        <span className="px-2 py-0.5 rounded-md bg-teal-600 text-white font-mono-data text-xs font-bold">
                          Tuyến {opt.route_no}
                        </span>
                        {opt.is_recommended && (
                          <span className="px-2 py-0.5 rounded-full bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px] font-bold">
                            Khuyên dùng
                          </span>
                        )}
                      </div>
                      <div className="text-xs font-bold text-slate-800">{opt.route_name}</div>
                    </div>

                    <div className="text-right shrink-0">
                      <div className="text-[10px] font-bold uppercase tracking-wider text-teal-700">
                        Nên rời nhà lúc
                      </div>
                      <div className="text-2xl font-mono-data font-extrabold text-slate-900 leading-none mt-0.5">
                        {opt.leave_home_at}
                      </div>
                    </div>
                  </div>

                  {/* Arrival Guarantee + Congestion Delay */}
                  <div className="flex flex-wrap items-center justify-between gap-2 py-2.5 text-[11px]">
                    <div className="text-slate-600">
                      Dự kiến tới: <b className="font-mono-data text-slate-900">{opt.expected_arrival_at}</b>{' '}
                      {opt.early_by_min > 0 && (
                        <span className="text-emerald-700 font-semibold">(sớm {opt.early_by_min}p)</span>
                      )}
                    </div>
                    <span
                      className="px-2 py-0.5 rounded-full font-semibold"
                      style={{ backgroundColor: `${color}18`, color }}
                    >
                      {CONGESTION_LABELS[lvl]} {opt.congestion_delay_min > 0 ? `(+${opt.congestion_delay_min}p)` : ''}
                    </span>
                  </div>

                  {/* 4-Step Breakdown Bar */}
                  <div className="grid grid-cols-4 gap-1.5 bg-slate-50 rounded-xl p-2 border border-slate-200/60 text-center text-[10px]">
                    <div>
                      <div className="text-slate-400 flex items-center justify-center gap-0.5">
                        <Footprints className="w-3 h-3" /> Ra trạm
                      </div>
                      <div className="font-mono-data font-bold text-slate-800 mt-0.5">
                        {opt.breakdown.walk_to_stop_min}p
                      </div>
                    </div>
                    <div>
                      <div className="text-slate-400">Chờ bus</div>
                      <div className="font-mono-data font-bold text-slate-800 mt-0.5">
                        {opt.breakdown.wait_bus_min}p
                      </div>
                    </div>
                    <div>
                      <div className="text-teal-700 font-semibold flex items-center justify-center gap-0.5">
                        <Bus className="w-3 h-3" /> Trên xe
                      </div>
                      <div className="font-mono-data font-bold text-teal-800 mt-0.5">
                        {opt.breakdown.in_bus_min}p
                      </div>
                    </div>
                    <div>
                      <div className="text-slate-400">Tới nơi</div>
                      <div className="font-mono-data font-bold text-slate-800 mt-0.5">
                        {opt.breakdown.walk_to_dest_min}p
                      </div>
                    </div>
                  </div>

                  {/* Actionable Insight */}
                  <p className="text-[11px] text-slate-600 leading-relaxed mt-2.5">
                    {opt.insight}
                  </p>
                  {opt.transfer_note && (
                    <p className="text-[10px] text-amber-700 font-medium mt-1">
                      ⓘ {opt.transfer_note}
                    </p>
                  )}

                  {/* Highlight on Map CTA */}
                  <button
                    type="button"
                    onClick={() => onShowTripOverlay(buildOverlay(result, opt))}
                    className="w-full mt-3 py-2 rounded-xl bg-teal-50 hover:bg-teal-100 text-teal-800 border border-teal-200/80 text-xs font-bold transition flex items-center justify-center gap-1.5"
                  >
                    <Bus className="w-3.5 h-3.5" />
                    <span>Hiển thị lộ trình Tuyến {opt.route_no} trên bản đồ ({opt.total_duration_min} phút)</span>
                  </button>
                </div>
              );
            })}
          </div>
        )}

        {result && result.options && result.options.length === 0 && (
          <div className="rounded-xl bg-amber-50 border border-amber-200 p-3.5 text-xs text-amber-800">
            Chưa tìm thấy tuyến buýt trực tiếp gần 2 địa điểm này trong phạm vi 31 tuyến. Bạn thử chọn điểm lân cận hơn nhé!
          </div>
        )}
      </div>
    </aside>
  );
};
