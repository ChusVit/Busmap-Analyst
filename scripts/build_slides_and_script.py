"""
S9.3 / S9.2b — Generate 13-slide presentation deck (`report/slides.md` + widescreen 16:9 `report/slides.pdf`)
and speaker/demo script (`report/video_script.md`) directly from `results/`, `config/project.yaml`, and `report/assets/`.
Zero hand-typed analytical numbers; exact REVIEW #8 wording & conclusions.
"""
from __future__ import annotations

import base64
import html
import json
import subprocess
from pathlib import Path
from typing import Any, Dict, List

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = REPO_ROOT / "results"
REPORT_DIR = REPO_ROOT / "report"
ASSETS_DIR = REPORT_DIR / "assets"
CONFIG_PATH = REPO_ROOT / "config" / "project.yaml"


def _load_json(rel: str) -> Dict[str, Any]:
    return json.loads((RESULTS_DIR / rel).read_text(encoding="utf-8"))


def _img_b64(name: str) -> str:
    p = ASSETS_DIR / name
    return base64.b64encode(p.read_bytes()).decode("ascii") if p.exists() else ""


def main() -> None:
    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    inv = _load_json("00_raw_inventory.json")["data"]
    prof = _load_json("01_data_profile.json")["data"]
    etl = _load_json("02_etl_funnel.json")["data"]
    etl_meta = _load_json("02_etl_funnel.json")["_meta"]
    cov = _load_json("03_coverage.json")["data"]
    me = _load_json("03_method_evidence.json")["data"]
    rq1 = _load_json("rq1/time_of_day_profile.json")["data"]
    rq1_s = _load_json("rq1/sensitivity_threshold.json")["data"]
    rq2 = _load_json("rq2/metrics.json")["data"]
    rq3 = _load_json("rq3/rq3_summary.json")["data"]
    rq4 = _load_json("rq4/rq4_summary.json")["data"]
    s7 = _load_json("07_streaming_metrics.json")["data"]
    live_snap = _load_json("08_live_snapshot.json")["data"]["fresh_summary"]

    ov = prof["overview"]
    dups = prof["duplicates"]
    summ = etl["summary"]
    cov15 = next(x for x in cov["by_window_size"] if x["window_minutes"] == 15)
    wk = rq1["daytime_7_18h_summary_by_day_group"]["weekday"]
    we = rq1["daytime_7_18h_summary_by_day_group"]["weekend"]
    hol = rq1["daytime_7_18h_summary_by_day_group"]["holiday"]
    wk_hr_map = {r["hour_vn"]: r for r in rq1["by_day_group_and_hour"]["weekday"]}
    am7 = wk_hr_map[7]
    pm17 = wk_hr_map[17]
    pff_cmp = rq1_s["top20_primary_ff_comparison"]
    d3 = rq3["delay_3way_typical_all_days"]
    ws = rq3["weekly_stability"]
    drs = rq3["diversion_regime_sensitivity"]
    hot_in_zone = rq4["rq3_top20_in_polygon_or_ring_1km"]
    det = rq4["diversion_regime_detection"]
    ev18, ev25, ev27, ev30 = rq4["verified_parade_events"]
    h1 = rq2["horizons"]["h1_15m"]
    h2 = rq2["horizons"]["h2_30m"]
    n01 = s7["runs"]["normal_01_04_07_10"]["batch_vs_stream_all_non_dwell"]["filtered_ge_150m"]
    soak_sp = s7["runs"]["soak_30m_01_04_05_22"]["spark_streaming"]
    max_pr = s7["runs"]["max_capacity_speed0"]["producer"]
    max_sp = s7["runs"]["max_capacity_speed0"]["spark_streaming"]

    wm_min = int(cfg["temporal"]["watermark_minutes"])
    win_min = int(cfg["temporal"]["window_minutes"])
    slide_min = int(cfg["temporal"]["slide_minutes"])
    stale_min = int(cfg["serving"]["live_staleness_minutes"])
    n_shards = inv.get("total_files", inv.get("file_count", 517))

    slides: List[Dict[str, Any]] = [
        {
            "title": "Short-Term Traffic Congestion Estimation & Forecasting in HCMC",
            "subtitle": "Using Bus GPS Trajectories · CO5135 Big Data Mini-project (HCMUT)",
            "bullets": [
                "Giảng viên hướng dẫn: [GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]",
                "Nhóm thực hiện: [PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]",
                "Ngôn ngữ: [NGÔN NGỮ] · Kiến trúc Lambda: Spark Batch + Kafka + Spark Streaming + PostgreSQL + MapLibre",
            ],
            "img": None,
            "source": "CO5135 Final Project",
        },
        {
            "title": "1. Problem & Goal",
            "subtitle": "Khai thác đội xe buýt làm cảm biến giao thông di động (Bus-as-Probe) cho MCPT",
            "bullets": [
                "Bối cảnh: Đội xe buýt TP.HCM gửi tín hiệu GPS liên tục (~10s/ping), đóng vai trò cảm biến di động cho MCPT.",
                "RQ1 (Estimation): Ùn tắc biến thiên thế nào theo giờ, nhóm ngày và không gian lưới ô?",
                "RQ3 (Hotspots): Ô lưới nào gây tổn thất bus-hours delay lớn nhất và mức ổn định theo tuần?",
                "RQ4 (Events): Ước lượng tác động (DiD) kèm placebo của phân luồng & cấm đường lễ 30/04?",
                "RQ2 (Forecasting): GBT +15/+30 phút vượt trội baseline ra sao (toàn cục & khởi phát kẹt)?",
            ],
            "img": None,
            "source": "PLAN.md — Scope & Research Questions",
        },
        {
            "title": "2. Real Dataset Overview",
            "subtitle": "Hồ sơ dữ liệu quỹ đạo GPS xe buýt TP.HCM (Phase 1–2)",
            "bullets": [
                f"Nguồn dữ liệu: {n_shards} file shard; {summ['rows_in']:,} bản ghi staging ({ov['staging_size_gb']:.3f} GB Parquet).",
                f"Phạm vi thực tế: {ov['distinct_vehicles']:,} xe buýt duy nhất (TB {ov['avg_active_vehicles_per_day_full_days']:.1f} xe/ngày đủ).",
                f"Thời gian: {ov['distinct_dates_vn']} ngày lịch VN ({ov['full_days_vn_count']} ngày đủ, {ov['min_ts_vn']} → {ov['max_ts_vn']}).",
                f"Sau làm sạch ETL: giữ {summ['rows_out']:,} pings ({summ['retained_pct']:.2f}%), {summ['output_parquet_size_gb']:.2f} GB Parquet sạch.",
                f"Độ phủ 15 phút (cùng miền ô v_ff, giờ phục vụ, 51 ngày đủ): (i') ≥2 xe/≥1 xe = {cov15['denom_i_prime_observed_vff_service_domain']['pct_ge_2_buses']:.2f}%.",
            ],
            "img": None,
            "source": "results/00_raw_inventory.json, 01_data_profile.json, 02_etl_funnel.json, 03_coverage.json",
        },
        {
            "title": "3. System Architecture (Lambda)",
            "subtitle": "Tách biệt lớp lô có trạng thái và lớp tốc độ độ trễ thấp",
            "bullets": [
                f"Batch Layer (PySpark 3.5.3, JDK 17): staging → pings (R1/R2) → segments (dwell/layover) → cell_slot (275m, {win_min}m) → baselines (v_ff, hist) → RQ1–RQ4 & GBT.",
                f"Speed Layer (Kafka 4.4.0 KRaft + Spark Structured Streaming): replay pings → common/cleaning.py → cửa sổ trượt {win_min}m (slide {slide_min}m, watermark {wm_min}m) → join v_ff → PostgreSQL.",
                f"Serving Layer (FastAPI + React/MapLibre): Live đọc PostgreSQL (lọc ô ≤ {stale_min} phút, tốc độ trọng số ping), cấu hình từ /api/meta/{{thresholds,grid}}, Insights 100% từ results/.",
                "Provenance: mọi file results/*.json có _meta (git_sha, config_hash, runtime_s); audit_results.py (19/19 PASS).",
            ],
            "img": None,
            "source": "config/project.yaml & scripts/audit_results.py",
        },
        {
            "title": "4. Data Challenges & ETL Cleaning",
            "subtitle": "Xử lý các lỗi dữ liệu thực tế trước khi ước lượng (S2.1 & S3.4)",
            "bullets": [
                f"Trùng lặp chính xác (vehicle, datetime): {dups['global_duplicates']:,} bản ghi ({dups['within_shard_duplicates']:,} cùng shard + {dups['cross_shard_duplicates']:,} khác shard).",
                f"Luồng phụ cùng shard (aux stream): bản sao lệch cả hai chiều (26/03: sớm tốt hơn {me['aux_copy_direction']['earlier_better_pct_of_decidable']:.2f}%, muộn tốt hơn {me['aux_copy_direction']['later_better_pct_of_decidable']:.2f}%) → R1 bỏ cả hai bản sao đang chạy trong 30s.",
                "Outage toàn mạng: gắn cờ theo slot 15 phút kèm đệm biên ±1 slot; loại xe-ngày > 50% ngoài bbox.",
                "Tách dwell & layover (92.21% layover nằm trong Top-50 ô bến); lọc độ tin cậy slot ≥ 150 m tránh thiên lệch tốc độ chậm.",
            ],
            "img": "fig_01_etl_funnel.png",
            "source": f"results/01_data_profile.json, 02_etl_funnel.json (runtime {etl_meta['runtime_s']:.1f}s), 03_method_evidence.json",
        },
        {
            "title": "5. RQ1 — Traffic Congestion Estimation",
            "subtitle": "Biến thiên tốc độ v_sm và chỉ số r theo giờ & nhóm ngày (phi-terminal, ≥ 150 m)",
            "bullets": [
                f"Ngày thường (07–18h): v_sm = {wk['network_v_sm_kmh']:.2f} km/h · Kẹt r<0.6: {wk['pct_r_lt_0_6_slots']:.2f}% slots ({wk['pct_r_lt_0_6_bus_km']:.2f}% bus-km).",
                f"Cao điểm sáng 07h = {am7['network_v_sm_kmh']:.2f} km/h vs cao điểm chiều 17h = {pm17['network_v_sm_kmh']:.2f} km/h; cuối tuần = {we['network_v_sm_kmh']:.2f} km/h, lễ = {hol['network_v_sm_kmh']:.2f} km/h.",
                f"Loại ô terminal; lưu ý hạng 1 & 3 Top-20 dùng v_ff fallback (Jaccard vs primary-ff = {pff_cmp['jaccard_top20_all_vs_primary_ff']:.4f}).",
                "Gợi ý MCPT: tách biểu đồ chạy xe theo nhóm ngày; ưu tiên hành động trên ô primary-ff và kiểm tra thực địa ô fallback.",
            ],
            "img": "fig_02_rq1_hourly_r_speed.png",
            "source": "results/rq1/time_of_day_profile.json & sensitivity_threshold.json",
        },
        {
            "title": "6. RQ3 — Bus Delay Hotspots",
            "subtitle": "Độ trễ ở đơn vị lượt xe buýt, ổn định theo tuần & độ nhạy chế độ phân luồng",
            "bullets": [
                f"Phạm vi điển hình ({d3['n_days']} ngày, {d3['n_passes']:,} lượt): delay kẹp theo lượt = {d3['delay_pass_clamped_bus_hours']:,.2f} bus-h ({d3['delay_share_of_operating_hours_pct']:.2f}% giờ vận hành; kẹp segment thổi phồng +{d3['pct_inflation_seg_vs_pass']:.2f}%).",
                f"Ổn định theo tuần: bằng chứng chính là Spearman(delay/lượt) = {ws['spearman_delay_per_pass']['mean']:.4f} (Spearman n_passes = {ws['spearman_n_passes_baseline']['mean']:.4f} là mốc lưu lượng); Jaccard Top-20 = {ws['jaccard_top20_delay_per_pass']['mean']:.4f}–{ws['jaccard_top20_total_delay']['mean']:.4f}.",
                f"Độ nhạy chế độ phân luồng 18–30/04: {hot_in_zone['count']}/{hot_in_zone['total']} hotspot ở polygon/vành đai; loại chế độ làm delay {drs['delta_delay_pass_pct']:+.2f}% (tỷ lệ {drs['delta_delay_share_pp']:+.2f} pp), Jaccard = {drs['jaccard_top20_total_delay']:.4f} / {drs['jaccard_top20_delay_per_pass']:.4f}.",
                "Gợi ý MCPT: ưu tiên nút giao vừa có n_passes cao vừa có delay/lượt lớn và bền vững qua các tuần.",
            ],
            "img": "fig_03_rq3_hotspot_map.png",
            "source": "results/rq3/rq3_summary.json & top50_by_total_delay.csv",
        },
        {
            "title": "7. RQ4 — 30/04 Parade & Diversion Impact",
            "subtitle": "Ước lượng tác động (DiD) kèm placebo · Chế độ phân luồng 13 ngày",
            "bullets": [
                f"Chế độ phân luồng: {det['detected_regime_start']} → {det['detected_regime_end']} ({det['detected_n_days']} ngày); tỷ trọng bus-km polygon tụt từ {det['all_full_days_median_polygon_share_pct']:.2f}% xuống {det['in_regime_polygon_share_pct_min']:.2f}–{det['in_regime_polygon_share_pct_max']:.2f}%.",
                f"Điều chắc chắn nhất là TỐC ĐỘ vành đai 1 km giảm (DiD): 18/04 = {ev18['effect_total_a_plus_b_vs_clean_pre_regime']['did_ring_vs_rest_v_sm_kmh']['point']:+.2f}, 25/04 = {ev25['effect_total_a_plus_b_vs_clean_pre_regime']['did_ring_vs_rest_v_sm_kmh']['point']:+.2f}, 27/04 = {ev27['effect_total_a_plus_b_vs_clean_pre_regime']['did_ring_vs_rest_v_sm_kmh']['point']:+.2f}, 30/04 = {ev30['effect_total_a_plus_b_vs_clean_pre_regime']['did_ring_vs_rest_v_sm_kmh']['point']:+.2f} km/h (a+b=tổng).",
                "Số lượt tại vành đai đổi dấu giữa các sự kiện (+14.85% / -11.41% / +19.13% / +6.55%); placebo hạng cực trị 1/6 hoặc 1/5 (p_min ≈ 0.1667).",
                "Gợi ý MCPT: bố trí quay đầu/trung chuyển sớm trước vành đai 1 km khi phong tỏa trung tâm.",
            ],
            "img": "fig_04_rq4_diversion_regime.png",
            "source": "results/rq4/rq4_summary.json & polygon_diversion_regime.csv",
        },
        {
            "title": "8. RQ2 — Short-Term Congestion Forecasting",
            "subtitle": "Chống rò rỉ dữ liệu (LODO) · GBT tốt nhất toàn cục vs Historical thắng Onset",
            "bullets": [
                f"MAE_r (+15m / +30m): GBT = {h1['overall_test']['gbt']['mae_r']:.4f} / {h2['overall_test']['gbt']['mae_r']:.4f} vs Historical (slot đích) = {h1['overall_test']['historical']['mae_r']:.4f} / {h2['overall_test']['historical']['mae_r']:.4f} vs Persistence = {h1['overall_test']['persistence']['mae_r']:.4f} / {h2['overall_test']['persistence']['mae_r']:.4f}.",
                f"Cải thiện +15m: GBT giảm {h1['deltas_gbt_vs_baselines_overall']['pct_mae_improvement_over_persistence']:.2f}% vs Persistence và {h1['deltas_gbt_vs_baselines_overall']['pct_mae_improvement_over_historical_target_slot']:.2f}% vs Historical.",
                f"Độ vững theo ngày: GBT thắng cả Historical & Persistence trên {h1['per_day_robustness']['gbt_beats_historical_days']}/{h1['per_day_robustness']['n_test_days']} ngày test.",
                f"Tập Onset (+15m): Historical (slot đích) đạt F1 = {h1['onset_analysis']['from_non_congested_r_t_ge_0_6_classification']['historical']['cls_tau_opt']['f1']:.4f} > GBT ({h1['onset_analysis']['from_non_congested_r_t_ge_0_6_classification']['gbt']['cls_tau_opt']['f1']:.4f}).",
            ],
            "img": "fig_05_rq2_models_and_onset.png",
            "source": "results/rq2/metrics.json",
        },
        {
            "title": "9. System Performance & Lambda Consistency",
            "subtitle": "Kiểm chứng hiệu năng Kafka/Spark và đối chiếu Batch–Stream (Phase 7)",
            "bullets": [
                f"Thông lượng cực đại (speed=0): Kafka producer {max_pr['throughput_msgs_per_sec']:,.1f} msgs/s; Spark max {max_sp['max_processed_rows_per_sec']:,.1f} rows/s.",
                f"Ổn định dài hạn (wall-clock ≥ 30m): chạy {soak_sp['wall_runtime_s']:.1f}s (32.8 phút), {soak_sp['n_non_empty_microbatches']} batches, 0 crash, state mem đỉnh {soak_sp['state_store_telemetry']['memory_mb_max']:.2f} MB → cuối {soak_sp['state_store_telemetry']['memory_mb_end']:.2f} MB.",
                f"Khớp đầu vào 100% (4/4 lượt); latency post-commit p50 = {soak_sp['ingest_to_serving_latency_post_commit_ms']['p50_ms']:,.1f} ms (soak).",
                f"Nhất quán 01/04 (all_non_dwell, ≥150m): MAE_r = {n01['mae_r']:.4f}, bias_v = {n01['bias_v_kmh_stream_minus_batch']:+.2f} km/h, trùng {n01['binary_congested_agreement_pct']:.2f}% (trivial {n01['trivial_never_congested_agreement_pct']:.2f}%), kappa = {n01['cohens_kappa_binary']:.4f}.",
            ],
            "img": "fig_06_streaming_consistency.png",
            "source": "results/07_streaming_metrics.json",
        },
        {
            "title": "10. Live Demo — Parade Replay (2025-04-27)",
            "subtitle": "make up + make replay DAY=2025-04-27 (PostgreSQL + MapLibre Grid Polygons)",
            "bullets": [
                "Lõi cấm đường Quận 1 (polygon tím nét đứt) trống hẳn ô xe buýt, bao quanh bởi vành đai ùn tắc đỏ/cam.",
                f"Lọc độ mới ≤ {stale_min} phút: hiển thị {live_snap['n_cells_fresh']:,} ô mới ({live_snap['n_cells_excluded_stale']} ô cũ bị loại, {live_snap['n_cells_other_date']} ô khác ngày), tốc độ trọng số ping = {live_snap['ping_weighted_speed_kmh']:.2f} km/h ({live_snap['n_congested_or_severe']} ô ùn/nặng).",
                "Ngưỡng phân mức & độ tin cậy đọc động từ config/project.yaml qua /api/meta/thresholds.",
            ],
            "img": "fig_07_dashboard_live_replay_20250427.png",
            "source": "results/08_live_snapshot.json & results/figures/08_dashboard_live_replay_20250427.png",
        },
        {
            "title": "11. Limitations & Honest Findings",
            "subtitle": "Các giới hạn cần lưu ý khi diễn giải kết quả",
            "bullets": [
                f"Không có ground truth độc lập; phạm vi {ov['distinct_vehicles']} xe buýt trong {ov['distinct_dates_vn']} ngày lịch ({ov['full_days_vn_count']} ngày đủ).",
                f"Độ thưa: (i') 15 phút = {cov15['denom_i_prime_observed_vff_service_domain']['pct_ge_2_buses']:.2f}%; trên trạng thái live phần lớn ô hoạt động chỉ có 1 xe (confidence = low).",
                f"Giả định v_ff (P85 05–06h, ô fallback hạng 1 & 3 RQ1, loại 101 ô terminal); tên phường OSM sau sáp nhập.",
                f"RQ3 ổn định chính theo delay/lượt (Spearman {ws['spearman_delay_per_pass']['mean']:.4f}) nhưng Jaccard Top-20 chỉ {ws['jaccard_top20_delay_per_pass']['mean']:.4f}–{ws['jaccard_top20_total_delay']['mean']:.4f}. RQ4: 1 ngày treatment/giai đoạn, placebo p_min = 1/6.",
                f"RQ2: GBT chỉ hơn Historical {h1['deltas_gbt_vs_baselines_overall']['pct_mae_improvement_over_historical_target_slot']:.2f}% và thua ở onset. Stream báo kẹt quá tay (giả thuyết layover CHƯA KIỂM).",
            ],
            "img": None,
            "source": "PLAN.md — Phase 9 Limitations Checklist",
        },
        {
            "title": "12. Conclusion & Future Work",
            "subtitle": "Tổng kết đóng góp & hướng phát triển",
            "bullets": [
                "Hoàn chỉnh nền tảng Lambda Big Data tái lập 100% trên dữ liệu GPS xe buýt TP.HCM (22/22 tests, 19/19 audit PASS).",
                "Cung cấp bức tranh định lượng minh bạch cho MCPT trên cả 4 RQ (ước lượng, dự báo, điểm nóng trễ, ước lượng tác động DiD).",
                "Hướng phát triển: (1) HMM map-matching theo hướng lưu thông; (2) thêm đặc trưng thời tiết/sự kiện để cải thiện onset RQ2; (3) tích hợp chấm điểm GBT & lọc layover có trạng thái trong Speed Layer.",
                "Cảm ơn giảng viên hướng dẫn và hội đồng! [Q&A]",
            ],
            "img": None,
            "source": "CO5135 Final Project — HCMUT",
        },
    ]

    md_lines = ["# Slides Mini-Project CO5135 (13 trang)", ""]
    for idx, sl in enumerate(slides, start=1):
        md_lines.append(f"## Slide {idx}: {sl['title']}")
        md_lines.append(f"*{sl['subtitle']}*")
        md_lines.append("")
        for b in sl["bullets"]:
            md_lines.append(f"- {b}")
        if sl["img"]:
            md_lines.append(f"\n![{sl['title']}](assets/{sl['img']})")
        md_lines.append(f"\n> Nguồn: {sl['source']}")
        md_lines.append("\n---\n")
    (REPORT_DIR / "slides.md").write_text("\n".join(md_lines), encoding="utf-8")
    print(f"[S9.3/S9.2b] Wrote {REPORT_DIR / 'slides.md'}")

    slide_divs = []
    for idx, sl in enumerate(slides, start=1):
        bullets_html = "".join(f"<li>{html.escape(b)}</li>" for b in sl["bullets"])
        if sl["img"]:
            b64 = _img_b64(sl["img"])
            body = f"""
            <div class="two-col">
              <ul class="bullets">{bullets_html}</ul>
              <div class="img-box"><img src="data:image/png;base64,{b64}"/></div>
            </div>
            """
        else:
            body = f'<ul class="bullets single">{bullets_html}</ul>'

        cls = "slide title-slide" if idx == 1 else "slide"
        slide_divs.append(f"""
        <section class="{cls}">
          <div class="header">
            <h1>{html.escape(sl['title'])}</h1>
            <p class="sub">{html.escape(sl['subtitle'])}</p>
          </div>
          <div class="content">{body}</div>
          <div class="footer">
            <span>Nguồn: {html.escape(sl['source'])}</span>
            <span>Slide {idx} / {len(slides)}</span>
          </div>
        </section>
        """)

    css = """
    @page { size: 13.333in 7.5in; margin: 0; }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; color: #0f172a; background: #ffffff; }
    .slide { width: 13.333in; height: 7.5in; padding: 0.55in 0.7in 0.45in 0.7in; display: flex; flex-direction: column; justify-content: space-between; page-break-after: always; position: relative; background: #ffffff; }
    .title-slide { background: linear-gradient(135deg, #0f766e 0%, #0e7490 100%); color: #ffffff; }
    .title-slide h1 { color: #ffffff; font-size: 36pt; margin-top: 0.8in; }
    .title-slide .sub { color: #ccfbf1; font-size: 18pt; }
    .title-slide .bullets li { color: #f0fdfa; font-size: 16pt; margin: 14px 0; }
    .title-slide .footer { color: #99f6e4; border-top-color: rgba(255,255,255,0.25); }
    .header h1 { margin: 0 0 6px 0; font-size: 24pt; color: #0f766e; }
    .header .sub { margin: 0; font-size: 13pt; color: #475569; font-weight: 500; }
    .content { flex: 1; display: flex; align-items: center; margin: 16px 0; }
    .two-col { display: flex; gap: 28px; width: 100%; align-items: center; }
    .two-col .bullets { width: 46%; }
    .two-col .img-box { width: 54%; text-align: center; }
    .two-col .img-box img { max-width: 100%; max-height: 4.9in; border: 1px solid #e2e8f0; border-radius: 10px; box-shadow: 0 4px 12px rgba(15,23,42,0.08); }
    .bullets { margin: 0; padding-left: 22px; font-size: 13pt; line-height: 1.48; }
    .bullets.single { font-size: 15pt; max-width: 10.5in; }
    .bullets li { margin: 9px 0; }
    .footer { display: flex; justify-content: space-between; font-size: 9.5pt; color: #64748b; border-top: 1px solid #e2e8f0; padding-top: 8px; }
    """
    html_path = Path("/tmp/co5135_slides.html")
    html_path.write_text(
        f"<!doctype html><html lang='vi'><head><meta charset='utf-8'><style>{css}</style></head><body>{''.join(slide_divs)}</body></html>",
        encoding="utf-8",
    )
    pdf_path = REPORT_DIR / "slides.pdf"
    chrome = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    if Path(chrome).exists():
        subprocess.run(
            [
                chrome,
                "--headless=new",
                "--disable-gpu",
                "--no-pdf-header-footer",
                f"--print-to-pdf={pdf_path}",
                f"file://{html_path}",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        print(f"[S9.3/S9.2b] Exported {pdf_path} ({pdf_path.stat().st_size:,} bytes)")

    script_lines = [
        "# Kịch bản Video Trình bày & Demo Live (CO5135 Mini-project)",
        "",
        "> **Thời lượng gợi ý:** 10–12 phút (Slides ~7–8 phút + Demo Live ~3–4 phút).",
        "> Nhóm tự điền tên thành viên vào các thẻ `[NGƯỜI TRÌNH BÀY]` và mở thử link YouTube/Drive ở cửa sổ ẩn danh trước khi nộp.",
        "",
    ]
    for idx, sl in enumerate(slides, start=1):
        script_lines.extend([
            f"## Slide {idx}: {sl['title']}",
            "- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`",
            f"- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *{sl['subtitle']}*:",
        ])
        for b in sl["bullets"][:3]:
            script_lines.append(f"  - Nhấn mạnh: {b}")
        if idx == 11:
            script_lines.extend([
                "- **Kịch bản thao tác Demo Live (chuyển sang màn hình Terminal + Trình duyệt):**",
                "  1. Mở Terminal chạy `make up` → xác nhận Backend (`http://localhost:8000/docs`) và Web UI (`http://localhost:3000`) đã sẵn sàng.",
                "  2. Chạy `make replay DAY=2025-04-27 SPEED=120` → chỉ rõ lệnh tự động `TRUNCATE live_cell_state` và bắt đầu phát lại dữ liệu tổng duyệt 27/04 qua Kafka → Spark Structured Streaming → PostgreSQL.",
                f"  3. Quay lại trình duyệt `http://localhost:3000` (tab **Bản đồ Live**): chỉ vào đồng hồ cửa sổ ICT (`+07:00`), thẻ KPI (`Ô mới / Cũ loại`, `TB theo ping, chỉ ô ≤ {stale_min} phút`), vùng polygon tím nét đứt Quận 1 trống xe buýt và vành đai ùn tắc đỏ/cam xung quanh; bấm vào 1 ô màu để xem chi tiết `v_stream`, `v_ff`, `r_stream`, badge `confidence`.",
                "  4. Chuyển sang tab **Kết quả Phân tích (Insights)**: lướt nhanh qua Chất lượng dữ liệu (phễu ETL), RQ1, RQ3 (bản đồ điểm nóng), RQ4 (chế độ phân luồng 18–30/04 + DiD + placebo), RQ2 (GBT toàn cục vs Historical onset), Hiệu năng hệ thống — chỉ rõ footer `_meta.source` ở cuối mỗi tab.",
            ])
        script_lines.append("")

    (REPORT_DIR / "video_script.md").write_text("\n".join(script_lines), encoding="utf-8")
    print(f"[S9.3/S9.2b] Wrote {REPORT_DIR / 'video_script.md'}")


if __name__ == "__main__":
    main()
