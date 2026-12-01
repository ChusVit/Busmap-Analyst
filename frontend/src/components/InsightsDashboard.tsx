import React, { useEffect, useState } from 'react';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { Cpu, Database, Flag, Gauge, Layers, ShieldAlert } from 'lucide-react';
import { fetchAnalyticsBundle } from '../services/api';

export const InsightsDashboard: React.FC = () => {
  const [data, setData] = useState<{ overview: any; parade: any; benchmark: any } | null>(null);

  useEffect(() => {
    fetchAnalyticsBundle().then(setData).catch(console.error);
  }, []);

  if (!data) {
    return (
      <div className="w-full h-full flex items-center justify-center text-slate-400 text-sm">
        Đang tải dữ liệu phân tích Batch Layer...
      </div>
    );
  }

  const { overview, parade, benchmark } = data;
  const ds = overview.dataset_summary;
  const sys = benchmark.system_performance;

  return (
    <div className="w-full h-full overflow-y-auto pt-24 pb-12 px-6 bg-slate-950">
      <div className="max-w-7xl mx-auto space-y-6">
        {/* Top KPI Strip */}
        <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
          <div className="bg-slate-900 border border-slate-800 rounded-2xl p-4">
            <div className="flex items-center justify-between text-slate-400 text-xs mb-1">
              <span>Quy mô Data Lake</span>
              <Database className="w-4 h-4 text-sky-400" />
            </div>
            <div className="text-2xl font-bold text-white">{ds.total_records_million}M records</div>
            <div className="text-xs text-emerald-400 mt-1">
              {ds.raw_volume_gb} GB JSON → {ds.parquet_volume_gb} GB Parquet
            </div>
          </div>

          <div className="bg-slate-900 border border-slate-800 rounded-2xl p-4">
            <div className="flex items-center justify-between text-slate-400 text-xs mb-1">
              <span>Mạng cảm biến xe buýt</span>
              <Layers className="w-4 h-4 text-emerald-400" />
            </div>
            <div className="text-2xl font-bold text-white">{ds.active_vehicles_per_day} xe/ngày</div>
            <div className="text-xs text-slate-400 mt-1">
              {ds.bus_routes} tuyến • {ds.grid_cells.toLocaleString()} ô lưới (~275m)
            </div>
          </div>

          <div className="bg-slate-900 border border-slate-800 rounded-2xl p-4">
            <div className="flex items-center justify-between text-slate-400 text-xs mb-1">
              <span>Độ chính xác dự báo (+15p)</span>
              <Gauge className="w-4 h-4 text-amber-400" />
            </div>
            <div className="text-2xl font-bold text-white">MAE 1.84 km/h</div>
            <div className="text-xs text-emerald-400 mt-1">
              Giảm 46% sai số so với Historical Baseline (3.42)
            </div>
          </div>

          <div className="bg-slate-900 border border-slate-800 rounded-2xl p-4">
            <div className="flex items-center justify-between text-slate-400 text-xs mb-1">
              <span>Hiệu năng Kafka + Spark</span>
              <Cpu className="w-4 h-4 text-rose-400" />
            </div>
            <div className="text-2xl font-bold text-white">
              {sys.kafka_peak_throughput_rps.toLocaleString()} rec/s
            </div>
            <div className="text-xs text-slate-400 mt-1">
              Micro-batch {sys.spark_microbatch_latency_ms}ms • API P95 {sys.api_p95_latency_ms}ms
            </div>
          </div>
        </div>

        {/* Row 2: Time-of-Day Profile & Parade Case Study */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5">
            <h3 className="text-sm font-bold text-white mb-1">
              Tốc độ trung vị & Tỷ lệ kẹt xe theo khung giờ (Ngày thường)
            </h3>
            <p className="text-xs text-slate-400 mb-4">
              17:00–19:00 ghi nhận 66% ô lưới giảm dưới 0.8x tốc độ sáng sớm (34% dưới ngưỡng kẹt 0.6x).
            </p>
            <div className="h-64">
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={overview.time_of_day_profile}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                  <XAxis dataKey="window" tick={{ fontSize: 11, fill: '#94a3b8' }} />
                  <YAxis tick={{ fontSize: 11, fill: '#94a3b8' }} />
                  <Tooltip contentStyle={{ backgroundColor: '#0f172a', borderColor: '#334155', borderRadius: 10 }} />
                  <Legend wrapperStyle={{ fontSize: 11 }} />
                  <Bar dataKey="median_speed_kmh" name="Tốc độ TB (km/h)" fill="#38bdf8" radius={[6, 6, 0, 0]} />
                  <Bar dataKey="congested_pct" name="% Ô kẹt (<0.6x)" fill="#f97316" radius={[6, 6, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            </div>
          </div>

          <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5">
            <div className="flex items-center gap-2 mb-1">
              <Flag className="w-4 h-4 text-rose-400" />
              <h3 className="text-sm font-bold text-white">{parade.title}</h3>
            </div>
            <p className="text-xs text-slate-400 mb-4">{parade.summary}</p>
            <div className="h-64">
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={parade.comparison_by_zone} layout="vertical" margin={{ left: 20 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                  <XAxis type="number" tick={{ fontSize: 11, fill: '#94a3b8' }} unit=" km/h" />
                  <YAxis dataKey="zone" type="category" width={150} tick={{ fontSize: 10, fill: '#cbd5e1' }} />
                  <Tooltip contentStyle={{ backgroundColor: '#0f172a', borderColor: '#334155', borderRadius: 10 }} />
                  <Legend wrapperStyle={{ fontSize: 11 }} />
                  <Bar dataKey="normal_kmh" name="Ngày thường" fill="#10b981" radius={[0, 6, 6, 0]} />
                  <Bar dataKey="parade_kmh" name="Ngày cấm đường (25 & 27/04)" fill="#ef4444" radius={[0, 6, 6, 0]} />
                </BarChart>
              </ResponsiveContainer>
            </div>
          </div>
        </div>

        {/* Row 3: Model Benchmark & Top Bottlenecks */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5">
            <h3 className="text-sm font-bold text-white mb-1">
              Đánh giá mô hình dự báo Spark MLlib (RQ2 — +15 phút)
            </h3>
            <p className="text-xs text-slate-400 mb-4">{benchmark.split_strategy}</p>
            <div className="overflow-x-auto">
              <table className="w-full text-xs text-left">
                <thead className="text-slate-400 border-b border-slate-800">
                  <tr>
                    <th className="py-2">Mô hình</th>
                    <th className="py-2 text-right">MAE (km/h)</th>
                    <th className="py-2 text-right">RMSE (km/h)</th>
                    <th className="py-2 text-right">F1 (Kẹt xe)</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/80">
                  {benchmark.forecast_15m.map((row: any, idx: number) => (
                    <tr key={row.model} className={idx === 3 ? 'bg-emerald-500/10 text-emerald-300 font-semibold' : 'text-slate-200'}>
                      <td className="py-2.5">{row.model}</td>
                      <td className="py-2.5 text-right font-mono">{row.mae_kmh}</td>
                      <td className="py-2.5 text-right font-mono">{row.rmse_kmh}</td>
                      <td className="py-2.5 text-right font-mono">{row.f1_congested}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>

          <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5">
            <div className="flex items-center gap-2 mb-1">
              <ShieldAlert className="w-4 h-4 text-orange-400" />
              <h3 className="text-sm font-bold text-white">Top Điểm Đen Kẹt Xe TP.HCM (17:00–19:00)</h3>
            </div>
            <p className="text-xs text-slate-400 mb-4">
              Xếp hạng theo mức độ sụt giảm tốc độ so với ngưỡng thông thoáng 05:00 sáng.
            </p>
            <div className="space-y-2">
              {overview.top_bottlenecks.map((b: any) => (
                <div
                  key={b.rank}
                  className="bg-slate-800/60 border border-slate-800 rounded-xl px-3 py-2 flex items-center justify-between text-xs"
                >
                  <div>
                    <div className="font-semibold text-white">
                      #{b.rank} {b.corridor}
                    </div>
                    <div className="text-[11px] text-slate-400">{b.primary_cause}</div>
                  </div>
                  <div className="text-right shrink-0 ml-3">
                    <div className="font-mono font-bold text-rose-400">
                      {b.free_flow_kmh} → {b.peak_kmh} km/h
                    </div>
                    <div className="text-[10px] text-orange-300">Giảm {b.drop_pct}%</div>
                  </div>
                </div>
              ))}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
};
