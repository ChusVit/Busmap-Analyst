# Phase 8 Report — Serving Layer, Real-Data Dashboard & Audit

> **Nguồn cấu hình:** `config/project.yaml` (`config_hash=62a0aebfbde6`).
> Báo cáo được sinh tự động bằng `scripts/generate_phase7_8_reports.py`.

## 1. Kiến trúc Serving Layer (S8.1 & S8.1b)

- **Live Store:** đọc trực tiếp PostgreSQL `live_cell_state` qua biến `DATABASE_URL` (mẫu tại `backend/.env.example`, không commit `.env`; đã gỡ bỏ hoàn toàn mặc định SQLite demo và các route/model giả lập Phase 0).
- **Lọc độ mới Live (S8.1b, Bài học 51):** chỉ trả ô có `date_vn == latest_date_vn` và `window_end >= max(window_end) - 15` phút (`serving.live_staleness_minutes` trong `config/project.yaml`), đồng thời trả `n_cells_fresh` và `n_cells_excluded_stale`.
- **KPI tốc độ có trọng số (Bài học 52):** tính `Σ(stream_v_kmh × n_pings) / Σ n_pings` chỉ trên các ô mới; mọi chỉ số đếm (số ô ùn/nặng, phân bố độ tin cậy) cũng chỉ tính trên ô mới.
- **Múi giờ API:** mọi mốc thời gian (`window_start`, `window_end`, `ingested_at`) trả dạng ISO-8601 có offset `+07:00` kèm integer epoch.
- **Endpoint Meta (đọc trực tiếp `config/project.yaml`):**
  - `GET /api/meta/thresholds`: `free_flow_min=0.8`, `moderate_min=0.6`, `congested_min=0.4`, `confidence_high_min_buses=3`, `confidence_medium_min_buses=2`.
  - `GET /api/meta/grid`: `lat_min=10.35`, `lat_max=11.16`, `lng_min=106.35`, `lng_max=107.02`, `grid_deg_step=0.0025`, kèm `parade_polygon`.
- **Endpoint Batch (`GET /api/v1/analytics/*`):** 13 endpoint chỉ đọc `results/*.json` và `results/*.csv`, mọi response đều có `_meta.source = {file, git_sha, config_hash}`.

## 2. Giao diện Dashboard (S8.2)

- **Bản đồ Live (`TrafficMap.tsx`, `TrafficLegend.tsx`, `App.tsx`):** dựng polygon lưới ô `hcmc_<row>_<col>` từ `/api/meta/grid`, tô màu theo `r_stream`, độ đậm theo `confidence`, hiển thị polygon vùng cấm lễ 30/04; chú giải ngưỡng đọc động từ `/api/meta/thresholds` (đã xóa toàn bộ ngưỡng `0.8/0.6/0.4` và chuỗi `34 GB` gõ cứng).
- **Insights (`InsightsView.tsx`):** 6 tab đọc 100% từ API (Chất lượng dữ liệu, RQ1, RQ3 kèm bản đồ ô lưới điểm nóng, RQ4 gồm chế độ phân luồng 18–30/04 + DiD + placebo + detour, RQ2 gồm GBT toàn cục & Historical thắng onset, Hiệu năng hệ thống).
- **Biên dịch Frontend:** `tsc -b && vite build` đạt 0 lỗi.

## 3. Audit "Không bịa số" & Demo Replay Gate (S8.3 & S8.1b)

- **`scripts/audit_results.py`:** kiểm tra `19/19` file `results/**/*.json` có `_meta` hợp lệ → `PASS`.
- **Grep literal số trong `backend/app/` và `frontend/src/`:** 0 số kết quả phân tích gõ cứng; mọi hằng số còn lại đều là hằng kỹ thuật/UI (mã HTTP, cổng DB, tâm/zoom bản đồ, độ mờ layer, kích thước biểu đồ).
- **Kiểm thử tự động (`make test`):** 22/22 test PASSED (gồm 4 test API với bài test lọc ô cũ > 15 phút & ô khác ngày + tốc độ có trọng số theo ping trên transaction rollback Postgres thật, và 18 test Spark ETL/Baselines/Leakage).
- **Demo Replay (`make up` + `make replay DAY=2025-04-27`):** `make replay` tự động `TRUNCATE TABLE live_cell_state` trước khi phát lại (giữ nguyên `cell_state_history`). Ảnh chụp thực tế trong trạng thái replay ngày tổng duyệt 27/04 được lưu tại `results/figures/08_dashboard_live_replay_20250427.png`.

![Dashboard Live Map during 2025-04-27 replay](../../results/figures/08_dashboard_live_replay_20250427.png)
