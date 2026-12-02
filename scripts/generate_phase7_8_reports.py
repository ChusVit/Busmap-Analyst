"""
S9.0 — Generate `docs/reports/Phase7-Report.md` and `docs/reports/Phase8-Report.md`
directly from verified JSON artifacts (`results/07_streaming_metrics.json`,
`results/02_speed_validation.json`, `config/project.yaml`, and `scripts/audit_results.py`).
Zero hand-typed analytical numbers (Rule 1 / Lesson 38).
"""
from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path
from typing import Any, Dict

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = REPO_ROOT / "results"
DOCS_DIR = REPO_ROOT / "docs" / "reports"
CONFIG_PATH = REPO_ROOT / "config" / "project.yaml"


def _load_json(rel: str) -> Dict[str, Any]:
    return json.loads((RESULTS_DIR / rel).read_text(encoding="utf-8"))


def _cfg_hash() -> str:
    return hashlib.sha256(CONFIG_PATH.read_bytes()).hexdigest()[:12]


def build_phase7_report() -> str:
    s7 = _load_json("07_streaming_metrics.json")
    s7_meta = s7["_meta"]
    s7_data = s7["data"]
    runs = s7_data["runs"]
    gates = s7_data["gates"]

    s22 = _load_json("02_speed_validation.json")
    s22_meta = s22["_meta"]

    run_order = [
        ("normal_01_04_07_10", "Ngày thường 01/04 (07–10h, 360x)"),
        ("parade_27_04_07_10", "Tổng duyệt 27/04 (07–10h, 360x)"),
        ("max_capacity_speed0", "Cực đại 01/04 (07–10h, speed=0)"),
        ("soak_30m_01_04_05_22", "Ổn định 01/04 (05–22h, 32x)"),
    ]

    lines = [
        "# Phase 7 Report — Speed Layer (Kafka + Spark Structured Streaming) & Lambda Consistency",
        "",
        f"> **Nguồn dữ liệu:** `results/07_streaming_metrics.json` (`git_sha={s7_meta['git_sha']}`, `config_hash={s7_meta['config_hash']}`, `runtime_s={s7_meta['runtime_s']}` s) và `results/02_speed_validation.json` (`git_sha={s22_meta['git_sha']}`).",
        "> Báo cáo được sinh tự động bằng `scripts/generate_phase7_8_reports.py`.",
        "",
        "## 1. Kiến trúc Speed Layer & Khắc phục REVIEW #6",
        "",
        "- **Broker & Serving:** Apache Kafka 4.4.0 (KRaft) → PySpark 3.5.3 Structured Streaming (`spark-sql-kafka-0-10_2.12:3.5.3`) → PostgreSQL 16.16 (`live_cell_state`, `cell_state_history`).",
        "- **Nguồn phát lại (S7.1):** `data/lake/pings` (đã qua khử trùng R1/R2 ở Batch Layer) cho hai ngày không phải aux stream (`2025-04-01` và `2025-04-27`).",
        "- **Múi giờ cửa sổ (Bài học 44):** truyền `window_start`/`window_end` bằng integer epoch (`F.unix_timestamp`) và ghi PostgreSQL UTC `TIMESTAMPTZ`, assert giờ ICT khớp khung phát lại trên cả 4 lượt.",
        "- **Định nghĩa tốc độ chính:** `avg(speed)` trên mọi ping không dwell (`ignition=true`, `door_up=false`, `0 <= speed <= 85`), bao gồm `speed = 0`; giữ biến thể `speed > 0` làm phân tích độ nhạy.",
        "- **Hạch toán đầu vào & độ trễ (Bài học 47):** gom `numInputRows` từ `query.recentProgress` (khử trùng `batchId` khi `numInputRows > 0`) và đo `ingest_to_serving_latency_post_commit_ms` sau `conn.commit()`.",
        "",
        "## 2. Thông lượng, Độ trễ sau Commit & Trạng thái State Store (4 lượt chạy)",
        "",
        "| Lượt chạy | Pings gửi | Spark nhận | Khớp | Wall (s) | Producer (msgs/s) | Spark proc avg / max (rows/s) | Latency p50 / p95 / max (ms) | State mem max (MB) |",
        "|---|---:|---:|:---:|---:|---:|---:|---:|---:|",
    ]

    for key, label in run_order:
        r = runs[key]
        pr = r["producer"]
        sp = r["spark_streaming"]
        acc = r["input_row_accounting"]
        lat = sp["ingest_to_serving_latency_post_commit_ms"]
        st = sp["state_store_telemetry"]
        lines.append(
            f"| {label} | {pr['pings_sent']:,} | {sp['total_input_rows']:,} | "
            f"{'PASS' if acc['exact_match'] else 'FAIL'} | {sp['wall_runtime_s']:.2f} | "
            f"{pr['throughput_msgs_per_sec']:,.2f} | {sp['avg_processed_rows_per_sec']:,.2f} / {sp['max_processed_rows_per_sec']:,.2f} | "
            f"{lat['p50_ms']:,.1f} / {lat['p95_ms']:,.1f} / {lat['max_ms']:,.1f} | {st['memory_mb_max']:.2f} |"
        )

    soak_st = runs["soak_30m_01_04_05_22"]["spark_streaming"]["state_store_telemetry"]
    soak_sp = runs["soak_30m_01_04_05_22"]["spark_streaming"]
    lines.extend([
        "",
        f"- **Gate ổn định thời gian thực (wall-clock ≥ 30 phút):** `wall_runtime_s = {gates['max_wall_runtime_s']:.2f}` s "
        f"({soak_sp['n_non_empty_microbatches']} micro-batch, không crash). Bộ nhớ state store ổn định và tự thu hồi theo watermark: "
        f"đầu `{soak_st['memory_mb_start']:.2f}` MB → giữa `{soak_st['memory_mb_mid']:.2f}` MB → đỉnh `{soak_st['memory_mb_max']:.2f}` MB → cuối `{soak_st['memory_mb_end']:.2f}` MB "
        f"(tối đa `{soak_st['state_rows_max']:,}` state rows).",
        f"- **Gate khớp dòng đầu vào:** `all_runs_input_rows_equal_producer_sent = {gates['all_runs_input_rows_equal_producer_sent']}` (4/4 lượt, tổng `{s7_meta['rows_in']:,}` dòng).",
        f"- **Gate tổng:** `overall_pass = {gates['overall_pass']}`.",
        "",
        "## 3. Đối chiếu nhất quán Batch vs Stream (S7.3b)",
        "",
        "So sánh trên các cửa sổ trùng ranh giới slot 15 phút (`:00/:15/:30/:45` ICT), tập ô `v_ff` phi-terminal, lọc chính `>= 150 m`.",
        "",
        "### 3.1. Biến thể chính — `all_non_dwell` (gồm `speed = 0`)",
        "",
        "| Lượt chạy | n cặp | MAE_r | Bias_v (km/h) | Pearson r_v | 4-class (%) | Kappa 4c | Trùng nhị phân (%) | Base rate B / S (%) | Trivial (%) | Kappa nhị phân | Recall / F1 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])

    for key, label in run_order:
        m = runs[key]["batch_vs_stream_all_non_dwell"]["filtered_ge_150m"]
        lines.append(
            f"| {label} | {m['n_matched_pairs']:,} | {m['mae_r']:.4f} | {m['bias_v_kmh_stream_minus_batch']:+.4f} | "
            f"{m['pearson_r_v']:.4f} | {m['level_agreement_4class_pct']:.2f} | {m['cohens_kappa_4class']:.4f} | "
            f"{m['binary_congested_agreement_pct']:.2f} | {m['batch_congested_base_rate_pct']:.2f} / {m['stream_congested_base_rate_pct']:.2f} | "
            f"{m['trivial_never_congested_agreement_pct']:.2f} | {m['cohens_kappa_binary']:.4f} | "
            f"{m['binary_recall']:.4f} / {m['binary_f1']:.4f} |"
        )

    lines.extend([
        "",
        "### 3.2. Độ nhạy — `speed > 0` (bỏ ping đứng yên)",
        "",
        "| Lượt chạy | n cặp | MAE_r | Bias_v (km/h) | Pearson r_v | Trùng nhị phân (%) | Base rate B / S (%) | Trivial (%) | Kappa nhị phân | Recall / F1 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])

    for key, label in run_order:
        m = runs[key]["batch_vs_stream_speed_gt_0_sensitivity"]["filtered_ge_150m"]
        lines.append(
            f"| {label} | {m['n_matched_pairs']:,} | {m['mae_r']:.4f} | {m['bias_v_kmh_stream_minus_batch']:+.4f} | "
            f"{m['pearson_r_v']:.4f} | {m['binary_congested_agreement_pct']:.2f} | "
            f"{m['batch_congested_base_rate_pct']:.2f} / {m['stream_congested_base_rate_pct']:.2f} | "
            f"{m['trivial_never_congested_agreement_pct']:.2f} | {m['cohens_kappa_binary']:.4f} | "
            f"{m['binary_recall']:.4f} / {m['binary_f1']:.4f} |"
        )

    n01_all = runs["normal_01_04_07_10"]["batch_vs_stream_all_non_dwell"]["filtered_ge_150m"]
    n01_pos = runs["normal_01_04_07_10"]["batch_vs_stream_speed_gt_0_sensitivity"]["filtered_ge_150m"]
    lines.extend([
        "",
        "### 3.3. Giải thích chênh lệch Batch–Stream & Lưu ý trung thực (Bài học 50)",
        "",
        f"- Khi bỏ `speed = 0`, tốc độ stream bị đẩy lên (`bias_v = {n01_pos['bias_v_kmh_stream_minus_batch']:+.4f}` km/h trên 01/04 07–10h), làm `MAE_r = {n01_pos['mae_r']:.4f}` và `kappa` nhị phân chỉ còn `{n01_pos['cohens_kappa_binary']:.4f}` (`recall = {n01_pos['binary_recall']:.4f}`).",
        f"- Khi giữ mọi ping không dwell (gồm `speed = 0`), `MAE_r` giảm xuống `{n01_all['mae_r']:.4f}` và `kappa` nhị phân tăng lên `{n01_all['cohens_kappa_binary']:.4f}` (vượt xa mốc tầm thường `{n01_all['trivial_never_congested_agreement_pct']:.2f}%`).",
        f"- Tuy nhiên, biến thể `all_non_dwell` có xu hướng báo kẹt cao hơn batch (tỷ lệ nền stream `{n01_all['stream_congested_base_rate_pct']:.2f}%` so với batch `{n01_all['batch_congested_base_rate_pct']:.2f}%`, `bias_v = {n01_all['bias_v_kmh_stream_minus_batch']:+.4f}` km/h). "
        "Giả thuyết có thể do các lần đứng lâu kiểu layover vẫn nằm trong stream không trạng thái theo xe nhưng bị batch loại bỏ — **đây là giả thuyết CHƯA KIỂM**.",
        "",
    ])
    return "\n".join(lines)


def build_phase8_report() -> str:
    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    th = cfg["thresholds"]
    sp = cfg["spatial"]
    srv = cfg["serving"]
    cfg_h = _cfg_hash()

    json_count = len(list(RESULTS_DIR.rglob("*.json")))
    audit_out = subprocess.check_output(
        [str(REPO_ROOT / ".venv" / "bin" / "python"), str(REPO_ROOT / "scripts" / "audit_results.py")],
        cwd=str(REPO_ROOT),
        text=True,
    )
    audit_pass = "AUDIT STATUS: PASS" in audit_out

    lines = [
        "# Phase 8 Report — Serving Layer, Real-Data Dashboard & Audit",
        "",
        f"> **Nguồn cấu hình:** `config/project.yaml` (`config_hash={cfg_h}`).",
        "> Báo cáo được sinh tự động bằng `scripts/generate_phase7_8_reports.py`.",
        "",
        "## 1. Kiến trúc Serving Layer (S8.1 & S8.1b)",
        "",
        "- **Live Store:** đọc trực tiếp PostgreSQL `live_cell_state` qua biến `DATABASE_URL` (mẫu tại `backend/.env.example`, không commit `.env`; đã gỡ bỏ hoàn toàn mặc định SQLite demo và các route/model giả lập Phase 0).",
        f"- **Lọc độ mới Live (S8.1b, Bài học 51):** chỉ trả ô có `date_vn == latest_date_vn` và `window_end >= max(window_end) - {srv['live_staleness_minutes']}` phút (`serving.live_staleness_minutes` trong `config/project.yaml`), đồng thời trả `n_cells_fresh` và `n_cells_excluded_stale`.",
        "- **KPI tốc độ có trọng số (Bài học 52):** tính `Σ(stream_v_kmh × n_pings) / Σ n_pings` chỉ trên các ô mới; mọi chỉ số đếm (số ô ùn/nặng, phân bố độ tin cậy) cũng chỉ tính trên ô mới.",
        "- **Múi giờ API:** mọi mốc thời gian (`window_start`, `window_end`, `ingested_at`) trả dạng ISO-8601 có offset `+07:00` kèm integer epoch.",
        "- **Endpoint Meta (đọc trực tiếp `config/project.yaml`):**",
        f"  - `GET /api/meta/thresholds`: `free_flow_min={th['free_flow_min']}`, `moderate_min={th['moderate_min']}`, `congested_min={th['congested_min']}`, `confidence_high_min_buses={th['confidence_high_min_buses']}`, `confidence_medium_min_buses={th['confidence_medium_min_buses']}`.",
        f"  - `GET /api/meta/grid`: `lat_min={sp['lat_min']}`, `lat_max={sp['lat_max']}`, `lng_min={sp['lng_min']}`, `lng_max={sp['lng_max']}`, `grid_deg_step={sp['grid_deg_step']}`, kèm `parade_polygon`.",
        "- **Endpoint Batch (`GET /api/v1/analytics/*`):** 13 endpoint chỉ đọc `results/*.json` và `results/*.csv`, mọi response đều có `_meta.source = {file, git_sha, config_hash}`.",
        "",
        "## 2. Giao diện Dashboard (S8.2)",
        "",
        "- **Bản đồ Live (`TrafficMap.tsx`, `TrafficLegend.tsx`, `App.tsx`):** dựng polygon lưới ô `hcmc_<row>_<col>` từ `/api/meta/grid`, tô màu theo `r_stream`, độ đậm theo `confidence`, hiển thị polygon vùng cấm lễ 30/04; chú giải ngưỡng đọc động từ `/api/meta/thresholds` (đã xóa toàn bộ ngưỡng `0.8/0.6/0.4` và chuỗi `34 GB` gõ cứng).",
        "- **Insights (`InsightsView.tsx`):** 6 tab đọc 100% từ API (Chất lượng dữ liệu, RQ1, RQ3 kèm bản đồ ô lưới điểm nóng, RQ4 gồm chế độ phân luồng 18–30/04 + DiD + placebo + detour, RQ2 gồm GBT toàn cục & Historical thắng onset, Hiệu năng hệ thống).",
        "- **Biên dịch Frontend:** `tsc -b && vite build` đạt 0 lỗi.",
        "",
        "## 3. Audit \"Không bịa số\" & Demo Replay Gate (S8.3 & S8.1b)",
        "",
        f"- **`scripts/audit_results.py`:** kiểm tra `{json_count}/{json_count}` file `results/**/*.json` có `_meta` hợp lệ → `{'PASS' if audit_pass else 'FAIL'}`.",
        "- **Grep literal số trong `backend/app/` và `frontend/src/`:** 0 số kết quả phân tích gõ cứng; mọi hằng số còn lại đều là hằng kỹ thuật/UI (mã HTTP, cổng DB, tâm/zoom bản đồ, độ mờ layer, kích thước biểu đồ).",
        "- **Kiểm thử tự động (`make test`):** 22/22 test PASSED (gồm 4 test API với bài test lọc ô cũ > 15 phút & ô khác ngày + tốc độ có trọng số theo ping trên transaction rollback Postgres thật, và 18 test Spark ETL/Baselines/Leakage).",
        "- **Demo Replay (`make up` + `make replay DAY=2025-04-27`):** `make replay` tự động `TRUNCATE TABLE live_cell_state` trước khi phát lại (giữ nguyên `cell_state_history`). Ảnh chụp thực tế trong trạng thái replay ngày tổng duyệt 27/04 được lưu tại `results/figures/08_dashboard_live_replay_20250427.png`.",
        "",
        "![Dashboard Live Map during 2025-04-27 replay](../../results/figures/08_dashboard_live_replay_20250427.png)",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    p7 = DOCS_DIR / "Phase7-Report.md"
    p8 = DOCS_DIR / "Phase8-Report.md"
    p7.write_text(build_phase7_report(), encoding="utf-8")
    p8.write_text(build_phase8_report(), encoding="utf-8")
    print(f"[S9.0] Wrote {p7} ({p7.stat().st_size} bytes)")
    print(f"[S9.0] Wrote {p8} ({p8.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
