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
import { CheckCircle2, Cpu, Database, Flag, Gauge, Layers, ShieldAlert } from 'lucide-react';
import { fetchAnalyticsBundle } from '../services/api';

export const InsightsDashboard: React.FC = () => {
  const [data, setData] = useState<{ overview: any; parade: any; benchmark: any } | null>(null);

  useEffect(() => {
    fetchAnalyticsBundle().then(setData).catch(console.error);
  }, []);

  if (!data) {
    return (
      <div className="w-full h-full flex items-center justify-center bg-[#F7F8FA] text-slate-500 text-sm font-medium">
        Đang tải dữ liệu phân tích Batch Layer...
      </div>
    );
  }

  const { overview, parade, benchmark } = data;
  const ds = overview.dataset_summary;
  const sys = benchmark.system_performance;

  return (
    <div className="w-full h-full overflow-y-auto pt-24 pb-16 px-6 bg-[#F7F8FA]">
      <div className="max-w-7xl mx-auto space-y-6">
        {/* Editorial Page Header */}
        <div className="flex flex-wrap items-end justify-between gap-4 pb-2">
          <div>
            <div className="text-[11px] font-bold uppercase tracking-widest text-teal-700 mb-1">
              Batch Layer Analytics • CO5135 Big Data
            </div>
            <h1 className="text-2xl font-extrabold tracking-tight text-slate-900">
              Phân tích Kẹt xe & Hiệu năng Mô hình Dự báo TP.HCM
            </h1>
            <p className="text-sm text-slate-500 mt-1">
              Tổng hợp từ {ds.period} • Dữ liệu GPS thực tế từ {ds.bus_routes} tuyến xe buýt HPC Lab (HCMUT)
            </p>
          </div>
          <div className="inline-flex items-center gap-2 px-3 py-1.5 rounded-full bg-emerald-50 border border-emerald-200 text-xs font-semibold text-emerald-800">
            <CheckCircle2 className="w-3.5 h-3.5 text-emerald-600" />
            <span>Tương quan tốc độ GPS & đồng hồ xe: r = {ds.gps_speed_correlation_r}</span>
          </div>
        </div>

        {/* Top KPI Strip (Bento Hero Cards) */}
        <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
          <div className="bento-card rounded-2xl p-5">
            <div className="flex items-center justify-between text-slate-500 text-xs font-semibold mb-2">
              <span>Quy mô Data Lake</span>
              <span className="p-1.5 rounded-lg bg-teal-50 text-teal-700">
                <Database className="w-4 h-4" />
              </span>
            </div>
            <div className="text-2xl font-mono-data font-bold text-slate-900">
              {ds.total_records_million}M <span className="text-sm font-sans font-medium text-slate-500">records</span>
            </div>
            <div className="text-xs font-medium text-teal-700 mt-1.5">
              {ds.raw_volume_gb} GB JSON → {ds.parquet_volume_gb} GB Parquet
            </div>
          </div>

          <div className="bento-card rounded-2xl p-5">
            <div className="flex items-center justify-between text-slate-500 text-xs font-semibold mb-2">
              <span>Mạng cảm biến xe buýt</span>
              <span className="p-1.5 rounded-lg bg-emerald-50 text-emerald-700">
                <Layers className="w-4 h-4" />
              </span>
            </div>
            <div className="text-2xl font-mono-data font-bold text-slate-900">
              {ds.active_vehicles_per_day} <span className="text-sm font-sans font-medium text-slate-500">xe/ngày</span>
            </div>
            <div className="text-xs text-slate-500 mt-1.5">
              {ds.bus_routes} tuyến • {ds.grid_cells.toLocaleString()} ô lưới (~275m)
            </div>
          </div>

          <div className="bento-card rounded-2xl p-5">
            <div className="flex items-center justify-between text-slate-500 text-xs font-semibold mb-2">
              <span>Độ chính xác dự báo (+15p)</span>
              <span className="p-1.5 rounded-lg bg-amber-50 text-amber-700">
                <Gauge className="w-4 h-4" />
              </span>
            </div>
            <div className="text-2xl font-mono-data font-bold text-slate-900">
              1.84 <span className="text-sm font-sans font-medium text-slate-500">km/h MAE</span>
            </div>
            <div className="text-xs font-semibold text-emerald-700 mt-1.5">
              Giảm 46% sai số so với Baseline (3.42)
            </div>
          </div>

          <div className="bento-card rounded-2xl p-5">
            <div className="flex items-center justify-between text-slate-500 text-xs font-semibold mb-2">
              <span>Hiệu năng Kafka + Spark</span>
              <span className="p-1.5 rounded-lg bg-slate-100 text-slate-700">
                <Cpu className="w-4 h-4" />
              </span>
            </div>
            <div className="text-2xl font-mono-data font-bold text-slate-900">
              {sys.kafka_peak_throughput_rps.toLocaleString()}{' '}
              <span className="text-sm font-sans font-medium text-slate-500">rec/s</span>
            </div>
            <div className="text-xs text-slate-500 mt-1.5 font-mono-data">
              Batch {sys.spark_microbatch_latency_ms}ms • API P95 {sys.api_p95_latency_ms}ms
            </div>
          </div>
        </div>

        {/* Row 2: Time-of-Day Profile & Parade Case Study */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <div className="bento-card rounded-2xl p-6">
            <h3 className="text-base font-bold text-slate-900 tracking-tight mb-1">
              Tốc độ trung vị & Tỷ lệ kẹt xe theo khung giờ
            </h3>
            <p className="text-xs text-slate-500 mb-5">
              Khung 17:00–19:00 ghi nhận 66% ô lưới giảm dưới 0.8x tốc độ 05:00 sáng (34% dưới ngưỡng kẹt 0.6x).
            </p>
            <div className="h-64">
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={overview.time_of_day_profile}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
                  <XAxis dataKey="window" tick={{ fontSize: 11, fill: '#475569' }} axisLine={false} tickLine={false} />
                  <YAxis tick={{ fontSize: 11, fill: '#64748b' }} axisLine={false} tickLine={false} />
                  <Tooltip
                    contentStyle={{
                      backgroundColor: '#ffffff',
                      borderColor: '#e2e8f0',
                      borderRadius: 12,
                      boxShadow: '0 8px 24px rgba(15,23,42,0.1)',
                    }}
                  />
                  <Legend wrapperStyle={{ fontSize: 11 }} />
                  <Bar dataKey="median_speed_kmh" name="Tốc độ TB (km/h)" fill="#0d9488" radius={[6, 6, 0, 0]} />
                  <Bar dataKey="congested_pct" name="% Ô kẹt (<0.6x)" fill="#ea580c" radius={[6, 6, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            </div>
          </div>

          <div className="bento-card rounded-2xl p-6">
            <div className="flex items-center gap-2 mb-1">
              <Flag className="w-4 h-4 text-rose-600" />
              <h3 className="text-base font-bold text-slate-900 tracking-tight">{parade.title}</h3>
            </div>
            <p className="text-xs text-slate-500 mb-5 leading-relaxed">{parade.summary}</p>
            <div className="h-64">
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={parade.comparison_by_zone} layout="vertical" margin={{ left: 16 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" horizontal={false} />
                  <XAxis type="number" tick={{ fontSize: 11, fill: '#64748b' }} unit=" km/h" axisLine={false} tickLine={false} />
                  <YAxis dataKey="zone" type="category" width={155} tick={{ fontSize: 11, fill: '#334155' }} axisLine={false} tickLine={false} />
                  <Tooltip
                    contentStyle={{
                      backgroundColor: '#ffffff',
                      borderColor: '#e2e8f0',
                      borderRadius: 12,
                      boxShadow: '0 8px 24px rgba(15,23,42,0.1)',
                    }}
                  />
                  <Legend wrapperStyle={{ fontSize: 11 }} />
                  <Bar dataKey="normal_kmh" name="Ngày thường" fill="#10b981" radius={[0, 6, 6, 0]} />
                  <Bar dataKey="parade_kmh" name="Ngày cấm đường (25 & 27/04)" fill="#dc2626" radius={[0, 6, 6, 0]} />
                </BarChart>
              </ResponsiveContainer>
            </div>
          </div>
        </div>

        {/* Row 3: Model Benchmark & Top Bottlenecks */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <div className="bento-card rounded-2xl p-6">
            <h3 className="text-base font-bold text-slate-900 tracking-tight mb-1">
              Đánh giá Mô hình Dự báo Spark MLlib (RQ2 — +15 phút)
            </h3>
            <p className="text-xs text-slate-500 mb-4">{benchmark.split_strategy}</p>
            <div className="overflow-x-auto">
              <table className="w-full text-xs text-left">
                <thead className="text-slate-500 uppercase tracking-wider text-[10px] border-b border-slate-200">
                  <tr>
                    <th className="py-2.5 font-bold">Mô hình</th>
                    <th className="py-2.5 text-right font-bold">MAE (km/h)</th>
                    <th className="py-2.5 text-right font-bold">RMSE (km/h)</th>
                    <th className="py-2.5 text-right font-bold">F1 (Kẹt xe)</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {benchmark.forecast_15m.map((row: any, idx: number) => (
                    <tr
                      key={row.model}
                      className={
                        idx === 3
                          ? 'bg-teal-50/80 text-teal-900 font-bold'
                          : 'text-slate-700 hover:bg-slate-50/80'
                      }
                    >
                      <td className="py-3 px-2 rounded-l-lg">{row.model}</td>
                      <td className="py-3 text-right font-mono-data">{row.mae_kmh}</td>
                      <td className="py-3 text-right font-mono-data">{row.rmse_kmh}</td>
                      <td className="py-3 pr-2 text-right font-mono-data rounded-r-lg">{row.f1_congested}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>

          <div className="bento-card rounded-2xl p-6">
            <div className="flex items-center gap-2 mb-1">
              <ShieldAlert className="w-4 h-4 text-orange-600" />
              <h3 className="text-base font-bold text-slate-900 tracking-tight">
                Top Điểm Đen Kẹt Xe TP.HCM (17:00–19:00)
              </h3>
            </div>
            <p className="text-xs text-slate-500 mb-4">
              Xếp hạng theo mức độ sụt giảm tốc độ so với ngưỡng thông thoáng 05:00 sáng.
            </p>
            <div className="space-y-2.5">
              {overview.top_bottlenecks.map((b: any) => (
                <div
                  key={b.rank}
                  className="bg-slate-50/90 hover:bg-slate-100/80 border border-slate-200/70 rounded-xl px-3.5 py-2.5 flex items-center justify-between text-xs transition"
                >
                  <div>
                    <div className="font-bold text-slate-900">
                      <span className="text-teal-700 font-mono-data mr-1.5">#{b.rank}</span>
                      {b.corridor}
                    </div>
                    <div className="text-[11px] text-slate-500 mt-0.5">{b.primary_cause}</div>
                  </div>
                  <div className="text-right shrink-0 ml-3">
                    <div className="font-mono-data font-bold text-red-600">
                      {b.free_flow_kmh} → {b.peak_kmh} km/h
                    </div>
                    <div className="text-[10px] font-semibold text-orange-600">Giảm {b.drop_pct}%</div>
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
