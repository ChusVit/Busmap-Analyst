# Phase 2 Report — ETL, Segment Construction & Unit Tests (S2.1–S2.3)

> **Provenance:** Mọi con số trong báo cáo này được chép trực tiếp từ `results/02_etl_funnel.json` (`_meta.git_sha = bb00948`, `_meta.config_hash = 76efe60cddb3`, `runtime_s = 609.98`) và `results/02_speed_validation.json` (`_meta.git_sha = 0ab97e1`, `_meta.config_hash = 76efe60cddb3`, `runtime_s = 214.96`). Cả hai pipeline được chạy liên tục với `caffeinate -i` trên tree git sạch.

---

## 1. S2.1 — Batch ETL (`data/lake/staging/` → `data/lake/pings/`)

- **Script:** `pipelines/batch/02_etl.py` (gọi các hàm Spark dùng chung từ `pipelines/common/cleaning.py`, đọc toàn bộ tham số từ `config/project.yaml`).
- **Output:** `data/lake/pings/` (`53` partition `date_vn`, `53` file Snappy Parquet, `1.253 GB`).
- **Ngữ nghĩa protobuf3:** thiếu `speed` → `0.0`, thiếu `ignition` / `door_up` / `door_down` / `aircon` / `sos` / `working` → `False`.
- **Hướng tọa độ:** chuẩn dữ liệu thật là `x = lng, y = lat` (`swapped_coords_fixed = 0`).

### 1.1 Cleaning Funnel (đối soát chính xác từng bước)

| Step | Quy tắc | `rows_in` | `rows_dropped` | `rows_out` | `% của in` |
|---:|---|---:|---:|---:|---:|
| 1 | `exact_dedup` toàn cục `(vehicle, datetime)` (làm tròn 6 chữ số → max non-null → min `shard_id`) | 103,022,631 | 4,683,352 | 98,339,279 | 4.5459% |
| 2 | `drop_absurd_coords` (null hoặc `\|x\| > 180` hoặc `\|y\| > 90`) | 98,339,279 | 9 | 98,339,270 | 0.000009% |
| 3 | `drop_vehicle_days_outside_bbox` (`65` xe-ngày > `50%` ngoài bbox, tính trước lọc bbox) | 98,339,270 | 208,050 | 98,131,220 | 0.2019% |
| 4 | `filter_bbox` (`lat ∈ [10.35, 11.16]`, `lng ∈ [106.35, 107.02]`) | 98,131,220 | 2,831 | 98,128,389 | 0.0027% |
| 5a | **R1** `drop_r1_moving_dup_fix`: nhóm `(vehicle, round(lat,5), round(lng,5), speed > 0)`, bỏ **tất cả** bản sao cách `≤ 30 s` | 98,128,389 | 2,911,079 | 95,217,310 | 2.8257% |
| 5b | **R2** `drop_r2_near_dup`: trên phần còn lại, bỏ ping `i` nếu `0 < dt ≤ 9 s` và (`round(5)` trùng hoặc `dist < 5.0 m`) | 95,217,310 | 2,169,747 | 93,047,563 | 2.1061% |
| 6 | `filter_speed` (`speed_kmh ∈ [0.0, 85.0]`) | 93,047,563 | 57 | 93,047,506 | 0.000055% |
| **Tổng** | **`in − Σ loại = out` (khớp bản ghi đọc lại trên đĩa)** | **103,022,631** | **9,975,125** | **93,047,506** | **9.6825% loại / 90.3175% giữ** |

### 1.2 Kiểm chứng xử lý bản sao fix (R1 + R2) và cờ `is_aux_stream_vd`

- **Gate G2 (`%` cặp `0 < dt ≤ 60 s` có tốc độ ngầm định `> 85 km/h`, ngưỡng sau lọc `≤ 0.15%`):**
  - `2025-03-22` (ngày chuẩn đối chứng): `0.0747%` → `0.0293%` (không tăng).
  - `2025-03-26`: `0.7849%` → `0.1210%` (`dt > 60 s`: `2.9318%` → `4.0191%`).
  - `2025-03-29`: `0.7507%` → `0.1063%`.
  - `2025-04-18`: `0.5443%` → `0.0949%`.
- **Cờ `is_aux_stream_vd` (`r1_dropped / pre_r1_rows > 10%`) và Ngày aux (`≥ 20` xe-ngày bị cờ):**
  - Ngày thường có `7–11` xe-ngày bị cờ (`22/03: 7`, `01/04: 11`, `05/04: 9`); ngày aux có `105–107` xe-ngày (`26/03: 107`, `29/03: 105`, `18/04: 106`).
  - **12 ngày aux:** `2025-03-24..2025-03-31`, `2025-04-14`, `2025-04-18`, `2025-04-21`, `2025-04-25`.
  - **Gate G3:** trên `41` ngày không phải ngày aux, `max(r1_dropped_pct) = 1.8317% ≤ 2.0%` (`PASS`).
- **Cờ `is_outage_slot` (join `results/01_outage_slots.csv`):** tổng `832,898` ping (`0.8951%` của `out`) trên `9` ngày (`03-20`, `03-26`, `04-13`, `04-21`, `04-22`, `04-23`, `04-24`, `04-30`, `05-05`).

---

## 2. S2.2 — Xây dựng Segment & Kiểm chứng Tốc độ (`data/lake/segments/`)

- **Script:** `pipelines/batch/02_segments.py` (import `cell_id_expr`, `haversine_m_expr`, `flag_dwell_seg`, `flag_layover` từ `pipelines/common/cleaning.py`).
- **Output:** `data/lake/segments/` (`53` partition `date_vn`, `53` file Snappy Parquet, `2.5816 GB`).
- **Xử lý theo lô ngày:** tách chạy theo từng lô `6` ngày `date_vn` để tránh OOM do nhiều `WindowExec` lồng nhau; cách chia này **tương đương về logic (mọi window chia theo `vehicle, date_vn`)**.

### 2.1 Thống kê Segment

| Chỉ số | Giá trị | Tỷ lệ |
|---|---:|---:|
| Ping đầu vào (`pings_in`) | 93,047,506 | — |
| Tổng cặp ping liên tiếp (`total_raw_consecutive_pairs`) | 93,023,431 | 100.00% |
| Loại do `dt > 60 s` | 3,375,998 | 3.6292% |
| Loại do `v_seg > 85 km/h` (trong `0 < dt ≤ 60 s`) | 41,750 | 0.0449% |
| **Segment hợp lệ (`valid_segments`)** | **89,605,683** | **96.3259%** |
| Số ô lưới trung điểm phân biệt (`distinct_midpoint_cells`) | 4,940 | — |
| `is_dwell_seg` (cửa mở hoặc `ignition=False` ở một trong hai đầu) | 25,610,286 | 28.5811% của valid |
| `is_layover` (`v_seg < 1 km/h` liên tục `> 300 s`) | 33,296,347 | 37.1587% của valid |
| Giao giữa dwell & layover | 20,825,841 | — |
| **Segment chạy (`moving = ~dwell & ~layover`)** | **51,524,891** | **57.5018% của valid** |
| Segment thuộc `is_outage_slot` | 800,216 | 0.8930% của valid |

### 2.2 Kiểm chứng Tốc độ (`v_seg` vs `speed` báo cáo trên segment moving)

| Biến thể đối chiếu | Số segment (`n`) | Pearson `r` | MAE (km/h) | RMSE (km/h) | Bias `v_seg − reported` (km/h) |
|---|---:|---:|---:|---:|---:|
| `v_seg` vs `reported_avg` — **toàn bộ moving** | 51,524,891 | **0.9452** | 2.7284 | 4.2461 | **+0.8492** |
| `v_seg` vs `reported_avg` — **chỉ `reported_avg > 0`** | 45,713,356 | **0.9298** | 2.9957 | 4.4344 | +0.8776 |
| `v_seg` vs `reported_avg` — **bỏ outage & bỏ aux** | 48,936,079 | **0.9504** | 2.6491 | 4.0397 | +0.8596 |
| `v_seg` vs `reported_avg` — bỏ outage | 51,101,244 | 0.9454 | 2.7240 | 4.2377 | +0.8518 |
| `v_seg` vs `reported_end` — toàn bộ moving | 51,524,891 | 0.9160 | 3.3651 | 5.3854 | +0.8185 |
| `v_seg` vs `reported_start` — toàn bộ moving | 51,524,891 | 0.8359 | 5.0875 | 7.4837 | +0.8799 |

- **Sai lệch hệ thống:** `v_seg` cao hơn tốc độ báo cáo trung bình **`+0.8492 km/h`** (`+0.85 km/h`).
- **Tốc độ space-mean toàn mạng trên segment moving:** **`18.3823 km/h`** (`p25 = 7.234`, `p50 = 17.832`, `p75 = 26.824`, `p95 = 39.803 km/h`; `dt p50 = 10 s`, `dist p50 = 57.78 m`).

---

## 3. S2.3 — Unit Tests & Hồi quy (`tests/test_cleaning_and_etl.py`)

- **Single source of truth:** mọi quy tắc (`normalize_coords_cols`, `haversine_m_expr`, `cell_id_expr`, `slot_cols`/`add_vn_time_cols`, `dedup_exact_global`, `flag_r1_moving_dup_fix`, `flag_r2_near_dup`, `flag_dwell_seg`, `flag_layover`) có duy nhất một bản cài đặt Spark trong `pipelines/common/cleaning.py`, được import trực tiếp bởi `02_etl.py`, `02_segments.py` và `tests/test_cleaning_and_etl.py`.
- **Kết quả `pytest tests/ -v`:** **9/9 PASSED** (`4.62s`), bao gồm test biên ô `cell_id`, mốc nửa đêm ICT (`23:59:59` / `00:00:00`), `dwell_seg` (cửa mở đầu đoạn & tắt máy cuối đoạn), 3 run `layover` (`310 s` → `True`, `290 s` → `False`, `200 s + gap + 200 s` → `False`), `dedup`, `R1` (bỏ cả hai bản sao đang chạy; không đụng `speed = 0`), và `R2` (`dt ≤ 9 s`).
- **Kiểm tra hồi quy sau refactor:** chạy lại `02_etl.py` và `02_segments.py` trên tree sạch (`bb00948` → `0ab97e1`) tái lập chính xác tuyệt đối mọi con số cũ (`rows_out = 93,047,506`, `valid = 89,605,683`, `dwell = 25,610,286`, `layover = 33,296,347`, `moving = 51,524,891`, `r_avg_all = 0.9452`).
