# Phase 7 Report — Speed Layer (Kafka + Spark Structured Streaming) & Lambda Consistency

> **Nguồn dữ liệu:** `results/07_streaming_metrics.json` (`git_sha=4ec6719-dirty`, `config_hash=0cbf5948ed8c`, `runtime_s=4.16` s) và `results/02_speed_validation.json` (`git_sha=d227e5d`).
> Báo cáo được sinh tự động bằng `scripts/generate_phase7_8_reports.py`.

## 1. Kiến trúc Speed Layer & Khắc phục REVIEW #6

- **Broker & Serving:** Apache Kafka 4.4.0 (KRaft) → PySpark 3.5.3 Structured Streaming (`spark-sql-kafka-0-10_2.12:3.5.3`) → PostgreSQL 16.16 (`live_cell_state`, `cell_state_history`).
- **Nguồn phát lại (S7.1):** `data/lake/pings` (đã qua khử trùng R1/R2 ở Batch Layer) cho hai ngày không phải aux stream (`2025-04-01` và `2025-04-27`).
- **Múi giờ cửa sổ (Bài học 44):** truyền `window_start`/`window_end` bằng integer epoch (`F.unix_timestamp`) và ghi PostgreSQL UTC `TIMESTAMPTZ`, assert giờ ICT khớp khung phát lại trên cả 4 lượt.
- **Định nghĩa tốc độ chính:** `avg(speed)` trên mọi ping không dwell (`ignition=true`, `door_up=false`, `0 <= speed <= 85`), bao gồm `speed = 0`; giữ biến thể `speed > 0` làm phân tích độ nhạy.
- **Hạch toán đầu vào & độ trễ (Bài học 47):** gom `numInputRows` từ `query.recentProgress` (khử trùng `batchId` khi `numInputRows > 0`) và đo `ingest_to_serving_latency_post_commit_ms` sau `conn.commit()`.

## 2. Thông lượng, Độ trễ sau Commit & Trạng thái State Store (4 lượt chạy)

| Lượt chạy | Pings gửi | Spark nhận | Khớp | Wall (s) | Producer (msgs/s) | Spark proc avg / max (rows/s) | Latency p50 / p95 / max (ms) | State mem max (MB) |
|---|---:|---:|:---:|---:|---:|---:|---:|---:|
| Ngày thường 01/04 (07–10h, 360x) | 301,776 | 301,776 | PASS | 84.18 | 10,059.20 | 19,361.63 / 23,616.18 | 2,467.0 / 4,192.0 / 4,739.0 | 27.47 |
| Tổng duyệt 27/04 (07–10h, 360x) | 296,060 | 296,060 | PASS | 87.89 | 9,868.67 | 20,616.10 / 25,629.47 | 2,329.0 / 4,084.0 / 4,673.0 | 26.19 |
| Cực đại 01/04 (07–10h, speed=0) | 301,776 | 301,776 | PASS | 71.04 | 34,253.80 | 28,992.57 / 39,403.79 | 4,405.0 / 6,523.0 / 7,154.0 | 67.38 |
| Ổn định 01/04 (05–22h, 32x) | 1,633,936 | 1,633,936 | PASS | 1968.98 | 854.35 | 3,489.52 / 4,350.25 | 1,630.0 / 3,517.0 / 4,093.0 | 11.12 |

- **Gate ổn định thời gian thực (wall-clock ≥ 30 phút):** `wall_runtime_s = 1968.98` s (639 micro-batch, không crash). Bộ nhớ state store ổn định và tự thu hồi theo watermark: đầu `0.58` MB → giữa `9.57` MB → đỉnh `11.12` MB → cuối `2.12` MB (tối đa `23,484` state rows).
- **Gate khớp dòng đầu vào:** `all_runs_input_rows_equal_producer_sent = True` (4/4 lượt, tổng `2,533,548` dòng).
- **Gate tổng:** `overall_pass = True`.

## 3. Đối chiếu nhất quán Batch vs Stream (S7.3b)

So sánh trên các cửa sổ trùng ranh giới slot 15 phút (`:00/:15/:30/:45` ICT), tập ô `v_ff` phi-terminal, lọc chính `>= 150 m`.

### 3.1. Biến thể chính — `all_non_dwell` (gồm `speed = 0`)

| Lượt chạy | n cặp | MAE_r | Bias_v (km/h) | Pearson r_v | 4-class (%) | Kappa 4c | Trùng nhị phân (%) | Base rate B / S (%) | Trivial (%) | Kappa nhị phân | Recall / F1 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Ngày thường 01/04 (07–10h, 360x) | 15,695 | 0.0816 | -0.7738 | 0.9445 | 71.48 | 0.5863 | 88.54 | 23.92 / 30.11 | 76.08 | 0.7109 | 0.8900 / 0.7880 |
| Tổng duyệt 27/04 (07–10h, 360x) | 14,963 | 0.0827 | -0.6701 | 0.9388 | 73.86 | 0.5606 | 91.51 | 12.78 / 17.33 | 87.22 | 0.6695 | 0.8458 / 0.7182 |
| Cực đại 01/04 (07–10h, speed=0) | 15,695 | 0.0816 | -0.7738 | 0.9445 | 71.48 | 0.5863 | 88.54 | 23.92 / 30.11 | 76.08 | 0.7109 | 0.8900 / 0.7880 |
| Ổn định 01/04 (05–22h, 32x) | 84,026 | 0.0839 | -0.7913 | 0.9370 | 71.10 | 0.5682 | 88.54 | 20.26 / 26.69 | 79.74 | 0.6830 | 0.8758 / 0.7560 |

### 3.2. Độ nhạy — `speed > 0` (bỏ ping đứng yên)

| Lượt chạy | n cặp | MAE_r | Bias_v (km/h) | Pearson r_v | Trùng nhị phân (%) | Base rate B / S (%) | Trivial (%) | Kappa nhị phân | Recall / F1 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Ngày thường 01/04 (07–10h, 360x) | 15,682 | 0.1091 | +1.0574 | 0.9099 | 84.08 | 23.89 / 15.59 | 76.11 | 0.5031 | 0.4932 / 0.5969 |
| Tổng duyệt 27/04 (07–10h, 360x) | 14,953 | 0.1073 | +0.8088 | 0.9041 | 89.98 | 12.77 / 8.51 | 87.23 | 0.4757 | 0.4411 / 0.5292 |
| Cực đại 01/04 (07–10h, speed=0) | 15,682 | 0.1091 | +1.0574 | 0.9099 | 84.08 | 23.89 / 15.59 | 76.11 | 0.5031 | 0.4932 / 0.5969 |
| Ổn định 01/04 (05–22h, 32x) | 83,932 | 0.1081 | +0.8958 | 0.9037 | 85.51 | 20.23 / 13.57 | 79.77 | 0.4881 | 0.4772 / 0.5712 |

### 3.3. Giải thích chênh lệch Batch–Stream & Lưu ý trung thực (Bài học 50)

- Khi bỏ `speed = 0`, tốc độ stream bị đẩy lên (`bias_v = +1.0574` km/h trên 01/04 07–10h), làm `MAE_r = 0.1091` và `kappa` nhị phân chỉ còn `0.5031` (`recall = 0.4932`).
- Khi giữ mọi ping không dwell (gồm `speed = 0`), `MAE_r` giảm xuống `0.0816` và `kappa` nhị phân tăng lên `0.7109` (vượt xa mốc tầm thường `76.08%`).
- Tuy nhiên, biến thể `all_non_dwell` có xu hướng báo kẹt cao hơn batch (tỷ lệ nền stream `30.11%` so với batch `23.92%`, `bias_v = -0.7738` km/h). Giả thuyết có thể do các lần đứng lâu kiểu layover vẫn nằm trong stream không trạng thái theo xe nhưng bị batch loại bỏ — **đây là giả thuyết CHƯA KIỂM**.
