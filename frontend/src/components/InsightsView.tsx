import React, { useEffect, useMemo, useState } from 'react';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { buildHotspotCellsGeoJSON, fetchAnalytics } from '../services/api';
import { ApiMeta, GridConfig } from '../types/traffic';
import { TrafficMap } from './TrafficMap';

type InsightTab = 'quality' | 'rq1' | 'rq3' | 'rq4' | 'rq2' | 'system';

interface InsightsViewProps {
  grid: GridConfig | null;
}

const CHART_HEIGHT = 260;
const TOP_TABLE_ROWS = 20;
const TOP_FEATURES_COUNT = 12;

function fmtInt(v: any): string {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return '—';
  return Number(v).toLocaleString('en-US', { maximumFractionDigits: 0 });
}

function fmtNum(v: any, digits = 2): string {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return '—';
  return Number(v).toFixed(digits);
}

function ProvenanceFooter({ meta }: { meta?: ApiMeta }) {
  if (!meta?.source) return null;
  return (
    <div className="text-[11px] text-slate-400 pt-3 border-t border-slate-200 flex flex-wrap gap-3">
      <span>
        Nguồn: <code>{meta.source.file}</code>
      </span>
      <span>
        git_sha: <code>{meta.source.git_sha}</code>
      </span>
      <span>
        config_hash: <code>{meta.source.config_hash}</code>
      </span>
    </div>
  );
}

export const InsightsView: React.FC<InsightsViewProps> = ({ grid }) => {
  const [subTab, setSubTab] = useState<InsightTab>('quality');
  const [cache, setCache] = useState<Record<string, any>>({});
  const [loading, setLoading] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const neededByTab: Record<InsightTab, string[]> = {
      quality: ['data-profile', 'etl-funnel', 'coverage'],
      rq1: ['rq1/time-of-day', 'rq1/sensitivity', 'rq1/top-cells'],
      rq3: ['rq3/hotspots'],
      rq4: ['rq4/events'],
      rq2: ['rq2/metrics', 'rq2/feature-importance'],
      system: ['streaming-metrics'],
    };
    const missing = neededByTab[subTab].filter((k) => !cache[k]);
    if (missing.length === 0) return;

    setLoading(true);
    setError(null);
    Promise.all(missing.map((k) => fetchAnalytics(k).then((res) => [k, res] as const)))
      .then((entries) => {
        setCache((prev) => {
          const next = { ...prev };
          for (const [k, v] of entries) next[k] = v;
          return next;
        });
      })
      .catch((err) => setError(String(err.message || err)))
      .finally(() => setLoading(false));
  }, [subTab, cache]);

  const tabs: Array<{ id: InsightTab; label: string }> = [
    { id: 'quality', label: 'Chất lượng dữ liệu' },
    { id: 'rq1', label: 'RQ1 · Ước lượng kẹt xe' },
    { id: 'rq3', label: 'RQ3 · Điểm nóng trễ bus' },
    { id: 'rq4', label: 'RQ4 · Tác động sự kiện' },
    { id: 'rq2', label: 'RQ2 · Dự báo ngắn hạn' },
    { id: 'system', label: 'Hiệu năng hệ thống' },
  ];

  const rq3HotspotsGeoJSON = useMemo(() => {
    const rq3 = cache['rq3/hotspots'];
    if (!rq3 || !grid) return null;
    return buildHotspotCellsGeoJSON(rq3.top_by_total_delay || [], grid);
  }, [cache, grid]);

  return (
    <div className="w-full h-full overflow-y-auto pt-24 pb-12 px-6">
      <div className="max-w-7xl mx-auto space-y-5">
        <div className="flex flex-wrap gap-2">
          {tabs.map((t) => (
            <button
              key={t.id}
              onClick={() => setSubTab(t.id)}
              className={`px-4 py-2 rounded-xl text-xs font-semibold transition border ${
                subTab === t.id
                  ? 'bg-teal-600 text-white border-teal-600 shadow-sm'
                  : 'bg-white text-slate-700 border-slate-200 hover:bg-slate-50'
              }`}
            >
              {t.label}
            </button>
          ))}
        </div>

        {loading && (
          <div className="bento-card rounded-2xl p-8 text-center text-sm text-slate-500">
            Đang tải dữ liệu từ API...
          </div>
        )}
        {error && (
          <div className="bento-card rounded-2xl p-6 text-sm text-red-700 bg-red-50 border border-red-200">
            Lỗi tải dữ liệu: {error}
          </div>
        )}

        {subTab === 'quality' && cache['etl-funnel'] && cache['data-profile'] && (
          <DataQualitySection
            profile={cache['data-profile']}
            funnel={cache['etl-funnel']}
            coverage={cache['coverage']}
          />
        )}

        {subTab === 'rq1' && cache['rq1/time-of-day'] && (
          <Rq1Section
            tod={cache['rq1/time-of-day']}
            sens={cache['rq1/sensitivity']}
            topCells={cache['rq1/top-cells']}
          />
        )}

        {subTab === 'rq3' && cache['rq3/hotspots'] && (
          <Rq3Section rq3={cache['rq3/hotspots']} geojson={rq3HotspotsGeoJSON} grid={grid} />
        )}

        {subTab === 'rq4' && cache['rq4/events'] && <Rq4Section rq4={cache['rq4/events']} />}

        {subTab === 'rq2' && cache['rq2/metrics'] && (
          <Rq2Section metrics={cache['rq2/metrics']} fi={cache['rq2/feature-importance']} />
        )}

        {subTab === 'system' && cache['streaming-metrics'] && (
          <SystemSection streaming={cache['streaming-metrics']} />
        )}
      </div>
    </div>
  );
};

function DataQualitySection({ profile, funnel, coverage }: any) {
  const ov = profile.data?.overview || {};
  const sum = funnel.data?.summary || {};
  const steps: any[] = funnel.data?.funnel || [];
  const cov15 = coverage?.data?.by_window_size?.['15m'] || {};

  return (
    <div className="space-y-5">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <KpiCard label="Tổng ping đầu vào" value={fmtInt(sum.rows_in)} sub={`${fmtInt(ov.total_shards)} shards`} />
        <KpiCard label="Ping sạch giữ lại" value={fmtInt(sum.rows_out)} sub={`${fmtNum(sum.retained_pct)}%`} />
        <KpiCard label="Bản ghi sửa đổi tọa độ" value={fmtInt(sum.swapped_coords_fixed)} sub="x=lng, y=lat" />
        <KpiCard label="Dung lượng Parquet sạch" value={`${fmtNum(sum.output_parquet_size_gb)} GB`} sub={`${fmtInt(sum.output_parquet_files)} files`} />
      </div>

      <div className="bento-card rounded-2xl p-5 space-y-4">
        <h2 className="text-sm font-bold text-slate-900">Phễu làm sạch ETL (Phase 2)</h2>
        <div style={{ width: '100%', height: CHART_HEIGHT }}>
          <ResponsiveContainer>
            <BarChart data={steps}>
              <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
              <XAxis dataKey="name" tick={{ fontSize: 11 }} />
              <YAxis tick={{ fontSize: 11 }} />
              <Tooltip />
              <Bar dataKey="rows_out" name="Rows out" fill="#0d9488" radius={[6, 6, 0, 0]} />
              <Bar dataKey="rows_dropped" name="Rows dropped" fill="#f97316" radius={[6, 6, 0, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left">
            <thead className="bg-slate-50 text-slate-600">
              <tr>
                <th className="p-2">Bước</th>
                <th className="p-2">Quy tắc</th>
                <th className="p-2 text-right">Rows in</th>
                <th className="p-2 text-right">Dropped</th>
                <th className="p-2 text-right">% Dropped</th>
                <th className="p-2 text-right">Rows out</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {steps.map((s) => (
                <tr key={s.step}>
                  <td className="p-2 font-semibold">{s.name}</td>
                  <td className="p-2 text-slate-600">{s.rule}</td>
                  <td className="p-2 text-right font-mono">{fmtInt(s.rows_in)}</td>
                  <td className="p-2 text-right font-mono text-orange-700">{fmtInt(s.rows_dropped)}</td>
                  <td className="p-2 text-right font-mono">{fmtNum(s.dropped_pct_of_in)}%</td>
                  <td className="p-2 text-right font-mono font-semibold">{fmtInt(s.rows_out)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {cov15.pct_ge2_buses_given_ge1_same_domain !== undefined && (
          <div className="text-xs text-slate-600 bg-slate-50 rounded-xl p-3">
            Độ phủ khung 15 phút (cùng miền ô v_ff, giờ phục vụ, ngày đủ, non-outage): tỷ lệ cell-window có ≥2 xe / ≥1 xe ={' '}
            <b>{fmtNum(cov15.pct_ge2_buses_given_ge1_same_domain)}%</b>; độ phủ theo bus-km có ≥2 xe ={' '}
            <b>{fmtNum(cov15.bus_km_share_ge2_buses_pct)}%</b>.
          </div>
        )}
        <ProvenanceFooter meta={funnel._meta} />
      </div>
    </div>
  );
}

function Rq1Section({ tod, sens, topCells }: any) {
  const byGrp = tod.data?.daytime_7_18h_summary_by_day_group || {};
  const wk = byGrp.weekday || {};
  const we = byGrp.weekend || {};
  const hol = byGrp.holiday || {};
  const byHour = tod.data?.by_day_group_and_hour || {};

  const hourlyData = useMemo(() => {
    const wkList: any[] = byHour.weekday || [];
    const weMap = new Map((byHour.weekend || []).map((r: any) => [r.hour_vn, r]));
    const holMap = new Map((byHour.holiday || []).map((r: any) => [r.hour_vn, r]));
    return wkList.map((r) => ({
      hour: `${r.hour_vn}h`,
      weekday_v: r.network_v_sm_kmh,
      weekend_v: (weMap.get(r.hour_vn) as any)?.network_v_sm_kmh ?? null,
      holiday_v: (holMap.get(r.hour_vn) as any)?.network_v_sm_kmh ?? null,
      weekday_cong: r.pct_congested_r_lt_0_6_slots,
    }));
  }, [byHour]);

  const rows: any[] = (topCells?.rows || []).slice(0, TOP_TABLE_ROWS);

  return (
    <div className="space-y-5">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <KpiCard label="Ngày thường (v_sm)" value={`${fmtNum(wk.network_v_sm_kmh)} km/h`} sub={`Kẹt slots: ${fmtNum(wk.pct_r_lt_0_6_slots)}% · bus-km: ${fmtNum(wk.pct_r_lt_0_6_bus_km)}%`} />
        <KpiCard label="Cuối tuần (v_sm)" value={`${fmtNum(we.network_v_sm_kmh)} km/h`} sub={`Kẹt slots: ${fmtNum(we.pct_r_lt_0_6_slots)}%`} />
        <KpiCard label="Ngày lễ (v_sm)" value={`${fmtNum(hol.network_v_sm_kmh)} km/h`} sub={`Kẹt slots: ${fmtNum(hol.pct_r_lt_0_6_slots)}%`} />
        <KpiCard label="Mẫu ngày thường" value={fmtInt(wk.n_cell_slots)} sub={`${fmtInt(wk.bus_km)} bus-km (loại ô terminal)`} />
      </div>

      <div className="bento-card rounded-2xl p-5 space-y-4">
        <h2 className="text-sm font-bold text-slate-900">Biến thiên tốc độ trung bình không gian (v_sm) theo giờ ICT</h2>
        <div style={{ width: '100%', height: CHART_HEIGHT }}>
          <ResponsiveContainer>
            <LineChart data={hourlyData}>
              <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
              <XAxis dataKey="hour" tick={{ fontSize: 11 }} />
              <YAxis tick={{ fontSize: 11 }} unit=" km/h" />
              <Tooltip />
              <Legend />
              <Line type="monotone" dataKey="weekday_v" name="Ngày thường" stroke="#0d9488" strokeWidth={2.2} dot={false} />
              <Line type="monotone" dataKey="weekend_v" name="Cuối tuần" stroke="#f59e0b" strokeWidth={2} dot={false} />
              <Line type="monotone" dataKey="holiday_v" name="Ngày lễ" stroke="#6366f1" strokeWidth={2} dot={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>
        <ProvenanceFooter meta={tod._meta} />
      </div>

      <div className="bento-card rounded-2xl p-5 space-y-3">
        <h2 className="text-sm font-bold text-slate-900">Top ô ùn tắc giờ cao điểm (rank_eligible, phi-terminal)</h2>
        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left">
            <thead className="bg-slate-50 text-slate-600">
              <tr>
                <th className="p-2">Cell ID</th>
                <th className="p-2">Địa điểm (OSM)</th>
                <th className="p-2">ff_source</th>
                <th className="p-2 text-right">n_peak_slots</th>
                <th className="p-2 text-right">v_ff (km/h)</th>
                <th className="p-2 text-right">v_sm cao điểm</th>
                <th className="p-2 text-right">% Kẹt (slots)</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {rows.map((r) => (
                <tr key={r.cell_id}>
                  <td className="p-2 font-mono">{r.cell_id}</td>
                  <td className="p-2">{r.cell_label || '—'}</td>
                  <td className="p-2 font-mono text-[11px]">{r.ff_source}</td>
                  <td className="p-2 text-right font-mono">{fmtInt(r.n_peak_slots)}</td>
                  <td className="p-2 text-right font-mono">{fmtNum(r.v_ff_kmh, 1)}</td>
                  <td className="p-2 text-right font-mono">{fmtNum(r.peak_v_sm_kmh, 1)}</td>
                  <td className="p-2 text-right font-mono font-semibold text-red-700">{fmtNum(r.pct_congested_r_lt_0_6_slots)}%</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {sens?.data && <ProvenanceFooter meta={sens._meta} />}
      </div>
    </div>
  );
}

function Rq3Section({ rq3, geojson, grid }: any) {
  const d3 = rq3.data?.delay_3way_typical_all_days || {};
  const ws = rq3.data?.weekly_stability || {};
  const rows: any[] = (rq3.top_by_total_delay || []).slice(0, TOP_TABLE_ROWS);

  return (
    <div className="space-y-5">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <KpiCard label="Tổng lượt xe buýt" value={fmtInt(d3.n_passes)} sub={`${fmtInt(d3.n_days)} ngày điển hình`} />
        <KpiCard label="Delay kẹp theo lượt (chính)" value={`${fmtInt(d3.delay_pass_clamped_bus_hours)} bus-h`} sub={`${fmtNum(d3.delay_share_of_operating_hours_pct)}% giờ vận hành`} />
        <KpiCard label="Không kẹp / Kẹp segment" value={`${fmtInt(d3.delay_unclamped_bus_hours)} / ${fmtInt(d3.delay_seg_clamped_bus_hours)}`} sub={`Chênh seg vs lượt: +${fmtNum(d3.pct_inflation_seg_vs_pass)}%`} />
        <KpiCard label="Ổn định theo tuần (Spearman)" value={fmtNum(ws.spearman_total_delay, 3)} sub={`n_passes: ${fmtNum(ws.spearman_n_passes_baseline, 3)} · delay/pass: ${fmtNum(ws.spearman_delay_per_pass, 3)}`} />
      </div>

      <div className="bento-card rounded-2xl p-5 space-y-3">
        <h2 className="text-sm font-bold text-slate-900">Bản đồ ô lưới Top điểm nóng trễ xe buýt (RQ3)</h2>
        <div className="w-full h-80 rounded-xl overflow-hidden border border-slate-200">
          <TrafficMap geojson={geojson} paradePolygon={grid?.parade_polygon} heightClass="w-full h-full" />
        </div>
      </div>

      <div className="bento-card rounded-2xl p-5 space-y-3">
        <h2 className="text-sm font-bold text-slate-900">Top điểm nóng theo tổng bus-hours trễ</h2>
        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left">
            <thead className="bg-slate-50 text-slate-600">
              <tr>
                <th className="p-2">Cell ID</th>
                <th className="p-2">Địa điểm (OSM)</th>
                <th className="p-2">ff_source</th>
                <th className="p-2 text-right">Số lượt (n_passes)</th>
                <th className="p-2 text-right">Tổng trễ (bus-h)</th>
                <th className="p-2 text-right">Trễ / lượt (s)</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {rows.map((r) => (
                <tr key={r.cell_id}>
                  <td className="p-2 font-mono">{r.cell_id}</td>
                  <td className="p-2">{r.cell_label || '—'}</td>
                  <td className="p-2 font-mono text-[11px]">{r.ff_source || '—'}</td>
                  <td className="p-2 text-right font-mono">{fmtInt(r.n_passes)}</td>
                  <td className="p-2 text-right font-mono font-semibold text-red-700">{fmtNum(r.total_delay_bus_h, 1)}</td>
                  <td className="p-2 text-right font-mono">{fmtNum(r.delay_per_pass_sec, 1)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <ProvenanceFooter meta={rq3._meta} />
      </div>
    </div>
  );
}

function Rq4Section({ rq4 }: any) {
  const det = rq4.data?.diversion_regime_detection || {};
  const effA = rq4.data?.effect_a_diversion_regime_05_20h_outage_free_descriptive || {};
  const events: any[] = rq4.data?.verified_parade_events || [];
  const series: any[] = rq4.diversion_regime_series || [];
  const lostCells: any[] = (rq4.detour_lost_cells || []).slice(0, TOP_TABLE_ROWS);
  const surgeCells: any[] = (rq4.detour_surge_cells || []).slice(0, TOP_TABLE_ROWS);

  return (
    <div className="space-y-5">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <KpiCard label="Chế độ phân luồng tự phát hiện" value={`${det.detected_regime_start} → ${det.detected_regime_end}`} sub={`${fmtInt(det.detected_n_days)} ngày liên tiếp`} />
        <KpiCard label="Tỷ trọng bus-km polygon" value={`${fmtNum(det.in_regime_polygon_share_pct_min)}–${fmtNum(det.in_regime_polygon_share_pct_max)}%`} sub={`Median toàn kỳ: ${fmtNum(det.all_full_days_median_polygon_share_pct)}%`} />
        <KpiCard label="Hiệu ứng (a) polygon / rest" value={`${fmtNum(effA.zones?.polygon?.delta_n_passes_rel_to_rest_pct)}%`} sub={`Vành đai / rest: ${fmtNum(effA.zones?.ring_1km?.delta_n_passes_rel_to_rest_pct)}%`} />
        <KpiCard label="DiD vành đai (a) 05–20h" value={`${fmtNum(effA.did_ring_vs_rest_v_sm_kmh?.point)} km/h`} sub="Ngày không outage" />
      </div>

      <div className="bento-card rounded-2xl p-5 space-y-3">
        <h2 className="text-sm font-bold text-slate-900">Chuỗi tỷ trọng bus-km trong polygon theo ngày (phát hiện chế độ phân luồng)</h2>
        <div style={{ width: '100%', height: CHART_HEIGHT }}>
          <ResponsiveContainer>
            <LineChart data={series}>
              <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
              <XAxis dataKey="date_vn" tick={{ fontSize: 10 }} />
              <YAxis tick={{ fontSize: 11 }} unit="%" />
              <Tooltip />
              <Line type="monotone" dataKey="polygon_bus_km_share_pct" name="Polygon share (%)" stroke="#7c3aed" strokeWidth={2} dot={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </div>

      <div className="bento-card rounded-2xl p-5 space-y-3">
        <h2 className="text-sm font-bold text-slate-900">Phân tách DiD (tổng = a + b) & Kiểm định Placebo (4 ngày cấm đường đã xác minh)</h2>
        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left">
            <thead className="bg-slate-50 text-slate-600">
              <tr>
                <th className="p-2">Ngày & Giai đoạn</th>
                <th className="p-2 text-right">DiD tổng (km/h)</th>
                <th className="p-2 text-right">Hiệu ứng (a)</th>
                <th className="p-2 text-right">Hiệu ứng (b)</th>
                <th className="p-2 text-right">Ô mất lượt</th>
                <th className="p-2 text-right">Placebo rank</th>
                <th className="p-2 text-right">p_min</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {events.map((ev) => {
                const pl = ev.placebo_test_clean_same_dow_all || {};
                return (
                  <tr key={ev.date}>
                    <td className="p-2 font-semibold">
                      {ev.date} · {ev.meta?.stage}
                    </td>
                    <td className="p-2 text-right font-mono font-bold text-red-700">
                      {fmtNum(ev.effect_total_a_plus_b_vs_clean_pre_regime?.did_ring_vs_rest_v_sm_kmh?.point)}
                    </td>
                    <td className="p-2 text-right font-mono">
                      {fmtNum(ev.effect_a_regime_in_event_window?.did_ring_vs_rest_v_sm_kmh?.point)}
                    </td>
                    <td className="p-2 text-right font-mono">
                      {fmtNum(ev.effect_b_incremental_closure_vs_regime_non_parade?.did_ring_vs_rest_v_sm_kmh?.point)}
                    </td>
                    <td className="p-2 text-right font-mono">
                      {fmtInt(ev.effect_total_a_plus_b_vs_clean_pre_regime?.detour_lost?.total)}
                    </td>
                    <td className="p-2 text-right font-mono">{pl.event_rank_most_negative_did || '—'}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(pl.min_achievable_p_value, 4)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
        <div className="text-xs text-amber-800 bg-amber-50 border border-amber-200 rounded-xl p-3">
          <b>Lưu ý suy luận placebo:</b> {rq4.data?.verified_parade_events?.[0]?.placebo_test_clean_same_dow_all?.non_independence_note}{' '}
          {rq4.data?.bootstrap_ci_caveat}
        </div>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
        <div className="bento-card rounded-2xl p-4 space-y-2">
          <h3 className="text-xs font-bold text-slate-900">Ô mất lượt (Detour Lost — mẫu đầu)</h3>
          <div className="overflow-x-auto max-h-60">
            <table className="w-full text-[11px] text-left">
              <thead className="bg-slate-50">
                <tr>
                  <th className="p-1.5">Ngày</th>
                  <th className="p-1.5">Cell</th>
                  <th className="p-1.5">Vùng</th>
                  <th className="p-1.5 text-right">Δ lượt (%)</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {lostCells.map((c, idx) => (
                  <tr key={`${c.event_date}-${c.cell_id}-${idx}`}>
                    <td className="p-1.5 font-mono">{c.event_date}</td>
                    <td className="p-1.5">{c.cell_label || c.cell_id}</td>
                    <td className="p-1.5">{c.zone}</td>
                    <td className="p-1.5 text-right font-mono text-red-700">{fmtNum(c.pct_change, 1)}%</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="bento-card rounded-2xl p-4 space-y-2">
          <h3 className="text-xs font-bold text-slate-900">Ô tăng đột biến (Detour Surge — mẫu đầu)</h3>
          <div className="overflow-x-auto max-h-60">
            <table className="w-full text-[11px] text-left">
              <thead className="bg-slate-50">
                <tr>
                  <th className="p-1.5">Ngày</th>
                  <th className="p-1.5">Cell</th>
                  <th className="p-1.5">Vùng</th>
                  <th className="p-1.5 text-right">Δ lượt (%)</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {surgeCells.map((c, idx) => (
                  <tr key={`${c.event_date}-${c.cell_id}-${idx}`}>
                    <td className="p-1.5 font-mono">{c.event_date}</td>
                    <td className="p-1.5">{c.cell_label || c.cell_id}</td>
                    <td className="p-1.5">{c.zone}</td>
                    <td className="p-1.5 text-right font-mono text-teal-700">+{fmtNum(c.pct_change, 1)}%</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>

      <ProvenanceFooter meta={rq4._meta} />
    </div>
  );
}

function Rq2Section({ metrics, fi }: any) {
  const h1 = metrics.data?.horizons?.h1_15m || {};
  const h2 = metrics.data?.horizons?.h2_30m || {};
  const modelKeys = ['persistence', 'historical', 'linear_regression', 'gbt'];
  const modelLabels: Record<string, string> = {
    persistence: 'Persistence',
    historical: 'Historical (slot đích)',
    linear_regression: 'Linear Regression',
    gbt: 'GBT (LODO)',
  };

  const pdr1 = h1.per_day_robustness || {};
  const pdr2 = h2.per_day_robustness || {};
  const fiList: any[] = (fi?.data?.h1_15m || fi?.data?.horizons?.h1_15m || []).slice(0, TOP_FEATURES_COUNT);

  return (
    <div className="space-y-5">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <KpiCard label="GBT MAE_r (+15m / +30m)" value={`${fmtNum(h1.overall_test?.gbt?.mae_r, 4)} / ${fmtNum(h2.overall_test?.gbt?.mae_r, 4)}`} sub="Tốt nhất toàn cục" />
        <KpiCard label="Historical slot đích (+15m / +30m)" value={`${fmtNum(h1.overall_test?.historical?.mae_r, 4)} / ${fmtNum(h2.overall_test?.historical?.mae_r, 4)}`} sub="Thắng ở tập Onset" />
        <KpiCard label="Độ vững theo ngày (+15m)" value={`${fmtInt(pdr1.gbt_beats_historical_days)}/${fmtInt(pdr1.n_test_days)} ngày`} sub={`Thắng Persistence: ${fmtInt(pdr1.gbt_beats_persistence_days)}/${fmtInt(pdr1.n_test_days)}`} />
        <KpiCard label="Độ vững theo ngày (+30m)" value={`${fmtInt(pdr2.gbt_beats_historical_days)}/${fmtInt(pdr2.n_test_days)} ngày`} sub={`Thắng Persistence: ${fmtInt(pdr2.gbt_beats_persistence_days)}/${fmtInt(pdr2.n_test_days)}`} />
      </div>

      <div className="bento-card rounded-2xl p-5 space-y-4">
        <h2 className="text-sm font-bold text-slate-900">So sánh mô hình trên tập Test (Toàn cục & Onset khởi phát kẹt)</h2>
        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left">
            <thead className="bg-slate-50 text-slate-600">
              <tr>
                <th className="p-2">Mô hình</th>
                <th className="p-2 text-right">MAE_r (+15m)</th>
                <th className="p-2 text-right">F1@τ_opt (+15m)</th>
                <th className="p-2 text-right">MAE_r (+30m)</th>
                <th className="p-2 text-right">F1@τ_opt (+30m)</th>
                <th className="p-2 text-right">Onset F1 (+15m)</th>
                <th className="p-2 text-right">Onset Recall (+15m)</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {modelKeys.map((k) => {
                const m1 = h1.overall_test?.[k] || {};
                const m2 = h2.overall_test?.[k] || {};
                const on1 = h1.onset_analysis?.from_non_congested_r_t_ge_0_6_classification?.[k] || {};
                return (
                  <tr key={k} className={k === 'gbt' ? 'bg-teal-50/60 font-semibold' : ''}>
                    <td className="p-2">{modelLabels[k]}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(m1.mae_r, 4)}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(m1.cls_tau_opt?.f1, 4)}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(m2.mae_r, 4)}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(m2.cls_tau_opt?.f1, 4)}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(on1.cls_tau_opt?.f1, 4)}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(on1.cls_tau_opt?.recall, 4)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
        <div className="text-xs text-slate-600 bg-slate-50 rounded-xl p-3">
          <b>Tóm tắt kết quả RQ2:</b> GBT đạt MAE toàn cục thấp nhất ở cả hai tầm dự báo và thắng Historical trên{' '}
          <b>{fmtInt(pdr1.gbt_beats_historical_days)}/{fmtInt(pdr1.n_test_days)}</b> ngày test; tuy nhiên ở tập{' '}
          <b>khởi phát kẹt (onset)</b>, baseline <b>Historical đặt đúng slot đích</b> đạt F1 và Recall cao hơn GBT.
        </div>

        {fiList.length > 0 && (
          <div style={{ width: '100%', height: CHART_HEIGHT }}>
            <ResponsiveContainer>
              <BarChart data={fiList} layout="vertical" margin={{ left: 90 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis type="number" tick={{ fontSize: 11 }} />
                <YAxis type="category" dataKey="feature" tick={{ fontSize: 11 }} width={120} />
                <Tooltip />
                <Bar dataKey="importance" name="Importance" fill="#0d9488" radius={[0, 6, 6, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        )}
        <ProvenanceFooter meta={metrics._meta} />
      </div>
    </div>
  );
}

function SystemSection({ streaming }: any) {
  const runs = streaming.data?.runs || {};
  const gates = streaming.data?.gates || {};
  const entries = Object.entries(runs) as Array<[string, any]>;

  return (
    <div className="space-y-5">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <KpiCard label="Khớp dòng 100%" value={gates.all_runs_input_rows_equal_producer_sent ? 'PASS' : 'FAIL'} sub="Spark input == Kafka sent" />
        <KpiCard label="Ổn định wall-clock ≥ 30m" value={`${fmtNum(gates.max_wall_runtime_s, 1)} s`} sub={gates.wall_clock_30min_stability_pass ? 'PASS' : 'FAIL'} />
        <KpiCard label="Thông lượng cực đại (Producer)" value={`${fmtInt(runs.max_capacity_speed0?.producer?.throughput_msgs_per_sec)} msgs/s`} sub={`Spark max: ${fmtInt(runs.max_capacity_speed0?.spark_streaming?.max_processed_rows_per_sec)} rows/s`} />
        <KpiCard label="Kappa Batch–Stream (01/04)" value={fmtNum(runs.normal_01_04_07_10?.batch_vs_stream_all_non_dwell?.filtered_ge_150m?.cohens_kappa_binary, 4)} sub={`MAE_r: ${fmtNum(runs.normal_01_04_07_10?.batch_vs_stream_all_non_dwell?.filtered_ge_150m?.mae_r, 4)}`} />
      </div>

      <div className="bento-card rounded-2xl p-5 space-y-4">
        <h2 className="text-sm font-bold text-slate-900">Hiệu năng Streaming & Đối chiếu nhất quán Lambda (all_non_dwell, ≥ 150 m)</h2>
        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left">
            <thead className="bg-slate-50 text-slate-600">
              <tr>
                <th className="p-2">Lượt chạy</th>
                <th className="p-2 text-right">Pings</th>
                <th className="p-2 text-right">Wall (s)</th>
                <th className="p-2 text-right">Latency p50/p95 (ms)</th>
                <th className="p-2 text-right">State max (MB)</th>
                <th className="p-2 text-right">MAE_r</th>
                <th className="p-2 text-right">Bias_v (km/h)</th>
                <th className="p-2 text-right">Trùng / Trivial (%)</th>
                <th className="p-2 text-right">Kappa bin</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {entries.map(([label, r]) => {
                const sp = r.spark_streaming || {};
                const lat = sp.ingest_to_serving_latency_post_commit_ms || {};
                const st = sp.state_store_telemetry || {};
                const cmp = r.batch_vs_stream_all_non_dwell?.filtered_ge_150m || {};
                return (
                  <tr key={label}>
                    <td className="p-2 font-mono font-semibold">{label}</td>
                    <td className="p-2 text-right font-mono">{fmtInt(sp.total_input_rows)}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(sp.wall_runtime_s, 1)}</td>
                    <td className="p-2 text-right font-mono">
                      {fmtInt(lat.p50_ms)} / {fmtInt(lat.p95_ms)}
                    </td>
                    <td className="p-2 text-right font-mono">{fmtNum(st.memory_mb_max, 2)}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(cmp.mae_r, 4)}</td>
                    <td className="p-2 text-right font-mono">{fmtNum(cmp.bias_v_kmh_stream_minus_batch, 2)}</td>
                    <td className="p-2 text-right font-mono">
                      {fmtNum(cmp.binary_congested_agreement_pct)}% / {fmtNum(cmp.trivial_never_congested_agreement_pct)}%
                    </td>
                    <td className="p-2 text-right font-mono font-bold text-teal-700">
                      {fmtNum(cmp.cohens_kappa_binary, 4)}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
        <ProvenanceFooter meta={streaming._meta} />
      </div>
    </div>
  );
}

function KpiCard({ label, value, sub }: { label: string; value: string; sub?: string }) {
  return (
    <div className="bento-card rounded-2xl p-4 space-y-1">
      <div className="text-[11px] font-semibold text-slate-500">{label}</div>
      <div className="text-lg font-extrabold text-slate-900 leading-tight">{value}</div>
      {sub && <div className="text-[11px] text-slate-500">{sub}</div>}
    </div>
  );
}
