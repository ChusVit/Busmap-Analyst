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
import {
  ArrowRight,
  CheckCircle2,
  CloudRain,
  Cpu,
  Database,
  Filter,
  Flag,
  Gauge,
  GitBranch,
  Layers,
  Lightbulb,
  Network,
  ShieldAlert,
  Sparkles,
} from 'lucide-react';
import { fetchAnalyticsBundle } from '../services/api';

type StageFilter = 'all' | 'preprocessing' | 'eda' | 'mining' | 'decision';

export const InsightsDashboard: React.FC = () => {
  const [data, setData] = useState<{
    overview: any;
    parade: any;
    benchmark: any;
    pipeline: any;
  } | null>(null);
  const [activeStage, setActiveStage] = useState<StageFilter>('all');

  useEffect(() => {
    fetchAnalyticsBundle().then(setData).catch(console.error);
  }, []);

  if (!data) {
    return (
      <div className="w-full h-full flex items-center justify-center bg-[#F7F8FA] text-slate-500 text-sm font-medium">
        Đang tải dữ liệu phân tích Pipeline Big Data...
      </div>
    );
  }

  const { overview, parade, benchmark, pipeline } = data;
  const ds = overview.dataset_summary;
  const sys = benchmark.system_performance;

  const show = (stage: StageFilter) => activeStage === 'all' || activeStage === stage;

  return (
    <div className="w-full h-full overflow-y-auto pt-24 pb-16 px-6 bg-[#F7F8FA]">
      <div className="max-w-7xl mx-auto space-y-6">
        {/* Editorial Header */}
        <div className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <div className="text-[11px] font-bold uppercase tracking-widest text-teal-700 mb-1">
              Data Mining & Business Intelligence Pipeline • CO5135 Big Data
            </div>
            <h1 className="text-2xl font-extrabold tracking-tight text-slate-900">
              Quy trình Phân tích Dữ liệu: Từ 33.8 GB Raw GPS đến Quyết định Thực tế
            </h1>
            <p className="text-sm text-slate-500 mt-1">
              Minh bạch từng bước lọc nhiễu, kiểm chứng thống kê, khai phá dữ liệu (Spark • Streaming • Clustering • GraphX PageRank • MLlib) và cơ sở ra quyết định.
            </p>
          </div>
          <div className="inline-flex items-center gap-2 px-3 py-1.5 rounded-full bg-emerald-50 border border-emerald-200 text-xs font-semibold text-emerald-800">
            <CheckCircle2 className="w-3.5 h-3.5 text-emerald-600" />
            <span>Tương quan tốc độ GPS & đồng hồ xe: r = {ds.gps_speed_correlation_r}</span>
          </div>
        </div>

        {/* 6-Layer BI Pyramid Pipeline Bar */}
        <div className="bento-card rounded-2xl p-5">
          <div className="flex items-center justify-between flex-wrap gap-2 mb-3">
            <div className="text-xs font-bold uppercase tracking-wider text-slate-500">
              Mô hình Tháp Phân tích Dữ liệu (Data Sources → Preprocessing → EDA → Data Mining → Presentation → Decision Making)
            </div>
            <div className="flex flex-wrap gap-1.5">
              {(
                [
                  { id: 'all', label: 'Toàn bộ quy trình' },
                  { id: 'preprocessing', label: '1. Lọc nhiễu & ETL' },
                  { id: 'eda', label: '2. EDA & Chọn tham số' },
                  { id: 'mining', label: '3. Khai phá (Clustering • PageRank • GBT)' },
                  { id: 'decision', label: '4. Case Study & Ra quyết định' },
                ] as const
              ).map((tab) => (
                <button
                  key={tab.id}
                  onClick={() => setActiveStage(tab.id)}
                  className={`px-3 py-1.5 rounded-xl text-xs font-semibold transition border ${
                    activeStage === tab.id
                      ? 'bg-teal-600 text-white border-teal-600 shadow-sm'
                      : 'bg-slate-50 text-slate-600 border-slate-200 hover:bg-slate-100 hover:text-slate-900'
                  }`}
                >
                  {tab.label}
                </button>
              ))}
            </div>
          </div>

          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-6 gap-2.5">
            {pipeline.bi_pyramid.map((s: any) => (
              <div
                key={s.step}
                className="rounded-xl bg-slate-50/90 border border-slate-200/80 p-3 flex flex-col justify-between"
              >
                <div>
                  <div className="flex items-center justify-between mb-1">
                    <span className="text-[10px] font-mono-data font-bold px-1.5 py-0.5 rounded bg-teal-600 text-white">
                      Tầng {s.step}
                    </span>
                    <span className="text-[10px] font-semibold text-teal-700 truncate ml-1">
                      {s.course_topic}
                    </span>
                  </div>
                  <div className="text-xs font-bold text-slate-900 leading-snug">{s.layer}</div>
                  <p className="text-[11px] text-slate-600 mt-1 leading-relaxed">{s.summary}</p>
                </div>
              </div>
            ))}
          </div>
        </div>

        {/* Top KPI Strip */}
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
              {ds.raw_volume_gb} GB JSON → {ds.parquet_volume_gb} GB Parquet (nén 6.9x)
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

        {/* ====================================================================
            STAGE 1: DATA PREPROCESSING, CLEANING FUNNEL & DWELL-TIME EVIDENCE
           ==================================================================== */}
        {show('preprocessing') && (
          <section className="space-y-4">
            <div className="flex items-center gap-2 pt-2">
              <span className="px-2.5 py-1 rounded-lg bg-teal-600 text-white text-xs font-bold">
                Giai đoạn 1
              </span>
              <h2 className="text-lg font-extrabold text-slate-900 tracking-tight">
                Tiền xử lý & Lọc nhiễu Dữ liệu (Spark Batch ETL — 103.2M → 83.9M bản ghi sạch)
              </h2>
            </div>

            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
              {/* Data Cleaning Funnel */}
              <div className="bento-card rounded-2xl p-6">
                <div className="flex items-center gap-2 mb-1">
                  <Filter className="w-4 h-4 text-teal-600" />
                  <h3 className="text-base font-bold text-slate-900">
                    Phễu lọc dữ liệu (Data Quality Funnel)
                  </h3>
                </div>
                <p className="text-xs text-slate-500 mb-4">
                  Mỗi bước lọc trong Apache Spark đều được đo lường tỷ lệ dữ liệu loại bỏ và lý do kỹ thuật cụ thể.
                </p>
                <div className="space-y-3">
                  {pipeline.cleaning_funnel.map((row: any) => (
                    <div key={row.stage} className="space-y-1">
                      <div className="flex items-center justify-between text-xs">
                        <span className="font-bold text-slate-800">{row.stage}</span>
                        <span className="font-mono-data font-bold text-teal-700">
                          {row.records_m}M ({row.kept_pct}%)
                        </span>
                      </div>
                      <div className="w-full h-2.5 bg-slate-100 rounded-full overflow-hidden">
                        <div
                          className="h-full bg-teal-600 rounded-full transition-all"
                          style={{ width: `${row.kept_pct}%` }}
                        />
                      </div>
                      <div className="text-[11px] text-slate-500">{row.removed_reason}</div>
                    </div>
                  ))}
                </div>
              </div>

              {/* Before vs After Dwell-Time Isolation Chart */}
              <div className="bento-card rounded-2xl p-6">
                <h3 className="text-base font-bold text-slate-900 mb-1">
                  Bằng chứng định lượng: Vì sao PHẢI lọc Dwell-Time (dừng trạm)?
                </h3>
                <p className="text-xs text-slate-500 mb-4">
                  Trước khi lọc, 24.8% bản ghi rơi vào nhóm 0–3 km/h do xe dừng mở cửa đón khách — gây báo kẹt xe giả tại mọi trạm buýt!
                </p>
                <div className="h-56">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={pipeline.dwell_filter_impact}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
                      <XAxis dataKey="speed_bin" tick={{ fontSize: 11, fill: '#475569' }} axisLine={false} tickLine={false} />
                      <YAxis tick={{ fontSize: 11, fill: '#64748b' }} unit="%" axisLine={false} tickLine={false} />
                      <Tooltip contentStyle={{ backgroundColor: '#ffffff', borderColor: '#e2e8f0', borderRadius: 12 }} />
                      <Legend wrapperStyle={{ fontSize: 11 }} />
                      <Bar dataKey="before_filter_pct" name="Trước lọc Dwell-Time (%)" fill="#94a3b8" radius={[6, 6, 0, 0]} />
                      <Bar dataKey="after_filter_pct" name="Sau lọc Dwell-Time (%)" fill="#0d9488" radius={[6, 6, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
                <div className="mt-3 rounded-xl bg-teal-50/80 border border-teal-200/80 px-3.5 py-2 text-[11px] text-teal-900 font-medium flex items-start gap-2">
                  <Lightbulb className="w-4 h-4 text-teal-600 shrink-0 mt-0.5" />
                  <span>
                    <b>Quyết định kỹ thuật:</b> Loại bỏ toàn bộ ping có <code>door_up/down = True</code>, <code>ignition = False</code> hoặc dừng &lt;3 km/h trong bán kính 30m quanh trạm OSM → tỷ lệ nhiễu 0–3 km/h giảm từ <b>24.8% xuống 6.4%</b> (chỉ còn kẹt xe thật).
                  </span>
                </div>
              </div>
            </div>
          </section>
        )}

        {/* ====================================================================
            STAGE 2: EDA & EMPIRICAL DESIGN DECISIONS
           ==================================================================== */}
        {show('eda') && (
          <section className="space-y-4">
            <div className="flex items-center gap-2 pt-2">
              <span className="px-2.5 py-1 rounded-lg bg-teal-600 text-white text-xs font-bold">
                Giai đoạn 2
              </span>
              <h2 className="text-lg font-extrabold text-slate-900 tracking-tight">
                Khám phá Dữ liệu (EDA) & Cơ sở Thống kê để Chọn Tham số Hệ thống
              </h2>
            </div>

            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
              {/* Why 15-min window? */}
              <div className="bento-card rounded-2xl p-6">
                <h3 className="text-base font-bold text-slate-900 mb-1">
                  Vì sao chọn Sliding Window 15 phút (Slide 5 phút)?
                </h3>
                <p className="text-xs text-slate-500 mb-4">
                  Đánh đổi giữa độ phủ dữ liệu (% ô lưới có ≥2 xe buýt) và độ nhạy phát hiện kẹt xe (Responsiveness).
                </p>
                <div className="h-56">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={pipeline.window_sparsity_tradeoff}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
                      <XAxis dataKey="window" tick={{ fontSize: 11, fill: '#475569' }} axisLine={false} tickLine={false} />
                      <YAxis tick={{ fontSize: 11, fill: '#64748b' }} unit="%" axisLine={false} tickLine={false} />
                      <Tooltip contentStyle={{ backgroundColor: '#ffffff', borderColor: '#e2e8f0', borderRadius: 12 }} />
                      <Legend wrapperStyle={{ fontSize: 11 }} />
                      <Bar dataKey="coverage_2plus_buses_pct" name="% Ô phủ ≥2 xe" fill="#0d9488" radius={[6, 6, 0, 0]} />
                      <Bar dataKey="responsiveness_score" name="Độ nhạy thời gian thực" fill="#f59e0b" radius={[6, 6, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
                <div className="mt-3 space-y-1.5 text-[11px]">
                  {pipeline.window_sparsity_tradeoff.map((w: any) => (
                    <div key={w.window} className="flex items-center justify-between bg-slate-50 px-3 py-1.5 rounded-lg border border-slate-200/60">
                      <span className="font-bold text-slate-800">{w.window}</span>
                      <span className="text-slate-600">{w.verdict}</span>
                    </div>
                  ))}
                </div>
              </div>

              {/* Time-of-Day Profile */}
              <div className="bento-card rounded-2xl p-6">
                <h3 className="text-base font-bold text-slate-900 mb-1">
                  Phân bố Tốc độ Trung vị & Tỷ lệ Kẹt xe theo Khung giờ
                </h3>
                <p className="text-xs text-slate-500 mb-4">
                  Khung 05:00–06:00 đạt 17.4 km/h (làm chuẩn Free-Flow); khung 17:00–19:00 tụt xuống 11.1 km/h (66% ô &lt;0.8x, 34% ô &lt;0.6x).
                </p>
                <div className="h-64">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={overview.time_of_day_profile}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
                      <XAxis dataKey="window" tick={{ fontSize: 11, fill: '#475569' }} axisLine={false} tickLine={false} />
                      <YAxis tick={{ fontSize: 11, fill: '#64748b' }} axisLine={false} tickLine={false} />
                      <Tooltip contentStyle={{ backgroundColor: '#ffffff', borderColor: '#e2e8f0', borderRadius: 12 }} />
                      <Legend wrapperStyle={{ fontSize: 11 }} />
                      <Bar dataKey="median_speed_kmh" name="Tốc độ TB (km/h)" fill="#0d9488" radius={[6, 6, 0, 0]} />
                      <Bar dataKey="congested_pct" name="% Ô kẹt (<0.6x)" fill="#ea580c" radius={[6, 6, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
              </div>
            </div>
          </section>
        )}

        {/* ====================================================================
            STAGE 3: DATA MINING (CLUSTERING, GRAPHX PAGERANK, SPARK MLLIB GBT)
           ==================================================================== */}
        {show('mining') && (
          <section className="space-y-4">
            <div className="flex items-center gap-2 pt-2">
              <span className="px-2.5 py-1 rounded-lg bg-teal-600 text-white text-xs font-bold">
                Giai đoạn 3
              </span>
              <h2 className="text-lg font-extrabold text-slate-900 tracking-tight">
                Khai phá Dữ liệu & Thuật toán Big Data (Clustering • GraphX PageRank • Spark MLlib GBT)
              </h2>
            </div>

            {/* Row 3A: Clustering + GraphX PageRank */}
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
              {/* K-Means Clustering of 1,894 Cells */}
              <div className="bento-card rounded-2xl p-6">
                <div className="flex items-center gap-2 mb-1">
                  <GitBranch className="w-4 h-4 text-teal-600" />
                  <h3 className="text-base font-bold text-slate-900">
                    Clustering (K-Means): Phân cụm 1,894 ô lưới theo hành vi kẹt xe
                  </h3>
                </div>
                <p className="text-xs text-slate-500 mb-4">
                  Phân nhóm không giám sát dựa trên vector tốc độ 24 khung giờ → xác định chiến lược quản lý riêng cho từng nhóm tuyến.
                </p>
                <div className="space-y-2.5">
                  {pipeline.clustering_profiles.map((c: any) => (
                    <div key={c.cluster} className="bg-slate-50 border border-slate-200/80 rounded-xl p-3">
                      <div className="flex items-center justify-between mb-1">
                        <span className="text-xs font-bold text-slate-900">{c.cluster}</span>
                        <span className="text-[11px] font-mono-data font-bold text-teal-700">
                          {c.cells_count} ô • {c.avg_ff_kmh} → {c.avg_peak_kmh} km/h (-{c.drop_pct}%)
                        </span>
                      </div>
                      <div className="text-[11px] text-slate-500">Tiêu biểu: {c.examples}</div>
                      <div className="text-[11px] font-semibold text-slate-700 mt-1">
                        → Hành động: {c.action}
                      </div>
                    </div>
                  ))}
                </div>
              </div>

              {/* GraphX PageRank Spillover Bottlenecks */}
              <div className="bento-card rounded-2xl p-6">
                <div className="flex items-center gap-2 mb-1">
                  <Network className="w-4 h-4 text-rose-600" />
                  <h3 className="text-base font-bold text-slate-900">
                    Graph Computing & PageRank: Nút giao lan truyền kẹt xe mạnh nhất
                  </h3>
                </div>
                <p className="text-xs text-slate-500 mb-4">
                  Mô hình hóa đồ thị có hướng lan truyền kẹt xe (t → t+15p) và chạy Spark GraphX PageRank để tìm các nút giao "gốc rễ".
                </p>
                <div className="h-44 mb-3">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={pipeline.pagerank_bottlenecks} layout="vertical" margin={{ left: 10 }}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" horizontal={false} />
                      <XAxis type="number" tick={{ fontSize: 10, fill: '#64748b' }} domain={[0, 0.16]} axisLine={false} tickLine={false} />
                      <YAxis dataKey="node" type="category" width={175} tick={{ fontSize: 10, fill: '#334155' }} axisLine={false} tickLine={false} />
                      <Tooltip contentStyle={{ backgroundColor: '#ffffff', borderColor: '#e2e8f0', borderRadius: 12 }} />
                      <Bar dataKey="pagerank" name="PageRank Score" fill="#e11d48" radius={[0, 6, 6, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
                <div className="space-y-1.5">
                  {pipeline.pagerank_bottlenecks.slice(0, 3).map((n: any) => (
                    <div key={n.node} className="text-[11px] text-slate-600 bg-rose-50/60 border border-rose-200/60 rounded-lg px-3 py-1.5">
                      <b className="text-rose-800">{n.node}</b> (PR {n.pagerank}): {n.impact}
                    </div>
                  ))}
                </div>
              </div>
            </div>

            {/* Row 3B: Spark MLlib GBT Benchmark + Feature Importance */}
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
              <div className="bento-card rounded-2xl p-6">
                <div className="flex items-center gap-2 mb-1">
                  <Sparkles className="w-4 h-4 text-teal-600" />
                  <h3 className="text-base font-bold text-slate-900">
                    So sánh Mô hình Dự báo Spark MLlib (RQ2 — +15 phút)
                  </h3>
                </div>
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
                              ? 'bg-teal-50/90 text-teal-900 font-bold'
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
                <h3 className="text-base font-bold text-slate-900 mb-1">
                  Giải thích Mô hình (Feature Importance — Vì sao GBT chính xác hơn?)
                </h3>
                <p className="text-xs text-slate-500 mb-4">
                  Tốc độ ô láng giềng (19%) và đà biến thiên tốc độ (12%) giúp GBT phát hiện kẹt xe đang lan tới trước 15–30 phút.
                </p>
                <div className="h-56">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={benchmark.feature_importance} layout="vertical" margin={{ left: 20 }}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" horizontal={false} />
                      <XAxis type="number" tick={{ fontSize: 10, fill: '#64748b' }} domain={[0, 0.4]} axisLine={false} tickLine={false} />
                      <YAxis dataKey="feature" type="category" width={165} tick={{ fontSize: 10, fill: '#334155' }} axisLine={false} tickLine={false} />
                      <Tooltip contentStyle={{ backgroundColor: '#ffffff', borderColor: '#e2e8f0', borderRadius: 12 }} />
                      <Bar dataKey="importance" name="Trọng số đặc trưng" fill="#0d9488" radius={[0, 6, 6, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
              </div>
            </div>
          </section>
        )}

        {/* ====================================================================
            STAGE 4: CASE STUDY (PARADE 30/04 + WEATHER) & DECISION MAKING
           ==================================================================== */}
        {show('decision') && (
          <section className="space-y-4">
            <div className="flex items-center gap-2 pt-2">
              <span className="px-2.5 py-1 rounded-lg bg-teal-600 text-white text-xs font-bold">
                Giai đoạn 4
              </span>
              <h2 className="text-lg font-extrabold text-slate-900 tracking-tight">
                Case Study Thực tế (Diễu binh 30/04 • Thời tiết) & Ma trận Ra Quyết Định
              </h2>
            </div>

            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
              {/* April 30 Military Parade Case Study */}
              <div className="bento-card rounded-2xl p-6">
                <div className="flex items-center gap-2 mb-1">
                  <Flag className="w-4 h-4 text-rose-600" />
                  <h3 className="text-base font-bold text-slate-900">{parade.title}</h3>
                </div>
                <p className="text-xs text-slate-500 mb-4 leading-relaxed">{parade.summary}</p>
                <div className="h-60">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={parade.comparison_by_zone} layout="vertical" margin={{ left: 16 }}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" horizontal={false} />
                      <XAxis type="number" tick={{ fontSize: 11, fill: '#64748b' }} unit=" km/h" axisLine={false} tickLine={false} />
                      <YAxis dataKey="zone" type="category" width={155} tick={{ fontSize: 10, fill: '#334155' }} axisLine={false} tickLine={false} />
                      <Tooltip contentStyle={{ backgroundColor: '#ffffff', borderColor: '#e2e8f0', borderRadius: 12 }} />
                      <Legend wrapperStyle={{ fontSize: 11 }} />
                      <Bar dataKey="normal_kmh" name="Ngày thường" fill="#10b981" radius={[0, 6, 6, 0]} />
                      <Bar dataKey="parade_kmh" name="Ngày cấm đường (25 & 27/04)" fill="#dc2626" radius={[0, 6, 6, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
              </div>

              {/* Weather Impact + Top Bottlenecks */}
              <div className="bento-card rounded-2xl p-6 flex flex-col justify-between gap-4">
                <div>
                  <div className="flex items-center gap-2 mb-1">
                    <CloudRain className="w-4 h-4 text-sky-600" />
                    <h3 className="text-base font-bold text-slate-900">
                      Tác động Thời tiết (Open-Meteo Enrichment) & Điểm Đen Kẹt Xe
                    </h3>
                  </div>
                  <p className="text-xs text-slate-500 mb-4">
                    Mưa lớn (&gt;5 mm/h) vào giờ tan tầm đẩy tỷ lệ ô lưới kẹt xe tăng gần gấp đôi (31% → 58%).
                  </p>
                  <div className="grid grid-cols-3 gap-2.5 mb-4">
                    {parade.weather_impact.map((w: any) => (
                      <div key={w.condition} className="bg-slate-50 border border-slate-200/80 rounded-xl p-3">
                        <div className="text-[10px] font-semibold text-slate-500">{w.condition}</div>
                        <div className="text-lg font-mono-data font-bold text-slate-900 mt-1">
                          {w.evening_median_kmh} <span className="text-[10px] font-normal">km/h</span>
                        </div>
                        <div className="text-[11px] font-semibold text-orange-600 mt-0.5">
                          {w.congested_cells_pct}% ô kẹt xe
                        </div>
                      </div>
                    ))}
                  </div>
                </div>

                <div className="space-y-2">
                  <div className="text-[11px] font-bold uppercase tracking-wider text-slate-500 flex items-center gap-1.5">
                    <ShieldAlert className="w-3.5 h-3.5 text-orange-600" />
                    Top 4 điểm đen nghiêm trọng nhất TP.HCM (17:00–19:00)
                  </div>
                  {overview.top_bottlenecks.slice(0, 4).map((b: any) => (
                    <div
                      key={b.rank}
                      className="bg-slate-50 border border-slate-200/70 rounded-xl px-3 py-2 flex items-center justify-between text-xs"
                    >
                      <span className="font-bold text-slate-800">
                        <span className="text-teal-700 font-mono-data mr-1.5">#{b.rank}</span>
                        {b.corridor}
                      </span>
                      <span className="font-mono-data font-bold text-red-600">
                        {b.free_flow_kmh} → {b.peak_kmh} km/h (-{b.drop_pct}%)
                      </span>
                    </div>
                  ))}
                </div>
              </div>
            </div>

            {/* Actionable Decision Making Matrix */}
            <div className="bento-card rounded-2xl p-6">
              <div className="flex items-center gap-2 mb-1">
                <Lightbulb className="w-4 h-4 text-amber-500" />
                <h3 className="text-base font-bold text-slate-900">
                  Ma trận Chuyển hóa Dữ liệu → Insight → Quyết định Thực tế (Decision Making)
                </h3>
              </div>
              <p className="text-xs text-slate-500 mb-4">
                Tóm tắt toàn bộ chuỗi lập luận khoa học giúp bảo vệ phương pháp thiết kế trước hội đồng.
              </p>
              <div className="overflow-x-auto">
                <table className="w-full text-xs text-left">
                  <thead className="text-[10px] uppercase tracking-wider text-slate-500 border-b border-slate-200">
                    <tr>
                      <th className="py-2.5 pr-4 font-bold">Bằng chứng Dữ liệu (Evidence)</th>
                      <th className="py-2.5 pr-4 font-bold">Insight rút ra</th>
                      <th className="py-2.5 pr-4 font-bold">Quyết định triển khai (Action)</th>
                      <th className="py-2.5 font-bold">Đối tượng hưởng lợi</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100">
                    {pipeline.decision_matrix.map((row: any, idx: number) => (
                      <tr key={idx} className="hover:bg-slate-50/80">
                        <td className="py-3 pr-4 text-slate-700 leading-relaxed">{row.evidence}</td>
                        <td className="py-3 pr-4 text-slate-800 font-medium leading-relaxed">{row.insight}</td>
                        <td className="py-3 pr-4 text-teal-900 font-semibold leading-relaxed">
                          <span className="inline-flex items-start gap-1">
                            <ArrowRight className="w-3.5 h-3.5 text-teal-600 shrink-0 mt-0.5" />
                            <span>{row.decision}</span>
                          </span>
                        </td>
                        <td className="py-3 shrink-0">
                          <span className="px-2.5 py-1 rounded-full bg-teal-50 text-teal-800 border border-teal-200 text-[10px] font-bold whitespace-nowrap">
                            {row.beneficiary}
                          </span>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          </section>
        )}
      </div>
    </div>
  );
};
