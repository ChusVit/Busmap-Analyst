# Phase 1 Report — S1.0, S1.1c & S1.2 (Gửi REVIEW #2d)

- **Dự án:** CO5135 Big Data — Short-Term Traffic Congestion Estimation and Forecasting in HCMC Using Bus GPS Trajectories
- **Repo:** `hcmc-traffic-platform` (nhánh `main`)
- **Trạng thái:** S1.0 ĐẠT; S1.1c đã thêm `outage_guard_slots = 1`, cột `flag_reason ∈ {ratio, guard}` vào `results/01_outage_slots.csv` và chạy lại trên tree sạch (`git_sha = 83fa881`, đạt 3/3 mốc tự kiểm); đã hoàn tất **S1.2** (`notebooks/01_data_profile.ipynb`, 6 hình PNG vào `results/figures/`). Chưa làm S2.1.

---

## STEP REPORT — S1.0 (Refresh resume trên working tree sạch)

- **STATUS:** PASS
- **COMMITS:** `0835112` (staging lần đầu), `4e01739` (refresh resume trên tree sạch)
- **FILE KẾT QUẢ:** `results/01_staging_counts.json` (`_meta.git_sha = 12fbf71`, `_meta.config_hash = ddca2f8491ef`)

### Lệnh đã chạy & Output thật
```text
$ cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
$ JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
  PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH" \
  .venv/bin/python pipelines/batch/00_stage_raw.py

[S1.0] Staging 517 JSON array shards -> /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/data/lake/staging
[S1.0] Progress: 517/517 shards (0.1s)
[S1.0] Done in 3.48s | JSON=103,022,631 | PyArrow=103,022,631 | Spark=103,022,631 | Staging=1.357 GB
[S1.0] Wrote /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_staging_counts.json
```

### Gate S1.0
- [x] `total_json_elements == total_parquet_rows == spark_verified_rows == 103022631` (`exact_match: true`)
- [x] `_meta.git_sha = 12fbf71` (không `-dirty`), dung lượng staging `1.357 GB` (từ `32.455 GB` JSON), chạy lần đầu `62.79s`, resume kiểm chứng `3.48s`.

---

## STEP REPORT — S1.1c (Bản vá đệm ±1 guard slot theo REVIEW #2c)

- **STATUS:** PASS (3/3 mốc tự kiểm khớp chính xác)
- **COMMITS:**
  - `83fa881` — `S1.1c: add ±outage_guard_slots padding, flag_reason column, and ratio/guard counts per episode`
  - `85420fa` — `S1.1c: update 01_data_profile.json and 01_outage_slots.csv with ±1 guard slots (232 slots: 214 ratio + 18 guard)`
- **FILE KẾT QUẢ:**
  - `results/01_data_profile.json` (`_meta.git_sha = 83fa881`, `_meta.config_hash = e66176f12138`, `_meta.runtime_s = 1947.19`)
  - `results/01_outage_slots.csv` (`232` slot outage = `214` `ratio` + `18` `guard`, `9` episode)
  - `results/01_shard_time_ranges.csv` (`517` shard)

### Lệnh đã chạy & Output thật
```text
$ cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
$ JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
  PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH" \
  .venv/bin/python pipelines/batch/01_profile_raw.py

[S1.1] Pass 1: Overall stats, protobuf field semantics, coordinate orientation...
[S1.1] Total rows = 103,022,631, distinct vehicles = 528
[S1.1] Pass 1b: Out-of-bbox per-vehicle breakdown & stratified sampling...
[S1.1] Pass 2: Hour histograms (UTC vs VN), raw daily coverage, shard time ranges...
[S1.1] Pass 3: Exact duplicates & rounded payload conflicts (per-field + distance m)...
[S1.1] Pass 4: Vehicle mapping cross-check...
[S1.1] Materializing deterministic global exact-deduped staging to temp Parquet...
[S1.1] Pass 5: dt, speed-missing movement (5 & 10 km/h / 30m), and near-duplicate measurement...
[S1.1] Pass 6: Deduped 15-min slot outage detection & minute-level parade verification...
[S1.1] Done in 1947.19s -> /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_data_profile.json, /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_outage_slots.csv, /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_shard_time_ranges.csv
```

---

### 1. Tổng quan & Đối chiếu Milestone 1 (mọi số copy nguyên văn từ `01_data_profile.json`)

| Chỉ số | Kết quả S1.1 (`01_data_profile.json`) | Milestone 1 | Ghi chú |
|---|---|---|---|
| Tổng bản ghi raw (`total_rows_raw`) | `103,022,631` | `103M records` | Khớp trong ±5% |
| Tổng bản ghi sau dedup exact (`total_rows_dedup`) | `98,339,279` | — | Giảm `4,683,352` dòng trùng (`4.5459%`) |
| Số xe duy nhất (`distinct_vehicles`) | `528` | `528 vehicles` | Khớp |
| Số ngày theo giờ VN (`distinct_dates_vn`) | `53` (`51` ngày đầy đủ + 2 ngày biên `2025-03-20`, `2025-05-11`) | `50 days` | Dữ liệu cắt theo ngày UTC (`52` ngày UTC tròn) |
| Số tuyến chuẩn hóa (`distinct_route_codes_normalized`) | `31` (raw: `33`, biến thể số 0 đầu: `["01", "03"]`) | `31 routes` | Khớp sau chuẩn hóa |
| TB dòng dedup / ngày đầy đủ (`avg_rows_per_day_dedup_full_days`) | `1,890,544.4` | — | Loại 2 ngày biên `2025-03-20` & `2025-05-11` |
| TB xe hoạt động / ngày đầy đủ (`avg_active_vehicles_per_day_full_days`) | `455.9` | — | Loại 2 ngày biên |
| Biên thời gian UTC (`min_ts_utc` → `max_ts_utc`) | `2025-03-20 00:00:00` → `2025-05-10 23:59:59` | — | — |
| Biên thời gian VN (`min_ts_vn` → `max_ts_vn`) | `2025-03-20 07:00:00` → `2025-05-11 06:59:59` | — | — |

### 2. Phân bố giờ (UTC vs VN)

- `hour_histogram_vn` (UTC+7): thấp nhất lúc `02:00` (`1,728,859`), tăng lên `3,099,532` lúc `04:00` và `4,971,926` lúc `05:00`, duy trì `5,148,124`–`6,313,178` trong khung `06:00`–`19:00`, giảm dần về `2,186,020` lúc `23:00`.
- Phân bố này phù hợp với khung giờ vận hành xe buýt TP.HCM (bắt đầu khoảng 04:30–05:30, thưa ban đêm), nhất quán với giả định `datetime` là Unix epoch UTC và múi giờ hiển thị là `Asia/Ho_Chi_Minh`.

### 3. Trùng lặp exact `(vehicle, datetime)` & Xung đột payload sau `round(x,6), round(y,6)`

| Chỉ số | Giá trị (`01_data_profile.json`) |
|---|---|
| `within_shard_duplicates` | `1,712,559` (`1.6623%`) |
| `cross_shard_duplicates` | `2,970,793` (`2.8836%`) |
| `global_duplicates` | `4,683,352` (`4.5459%`) |
| `duplicate_key_groups` | `3,307,296` |
| `any_field_conflict_groups` (sau `round(x,6), round(y,6)`) | `35,896` (`1.0854%` nhóm trùng) |

**Phân rã xung đột theo từng trường (`payload_conflicts_after_round6.by_field`):**
- `ignition`: `20,320` nhóm (`0.6144%`)
- `speed`: `14,266` nhóm (`0.4313%`)
- `x_y_rounded`: `4,090` nhóm (`0.1237%`)
- `door_up`: `721` nhóm (`0.0218%`)
- `door_down`: `4` nhóm (`0.0001%`)

**Phân phối khoảng cách (m) giữa các điểm xung đột `x_y_rounded` (`4,090` nhóm):**
- `p50_m = 113.46 m`, `p95_m = 2104.94 m`, `p99_m = 11027.98 m`, `max_m = 14775.06 m`.

### 4. Đo lường Near-duplicate (CHỈ ĐO, chưa lọc)

- Định nghĩa (từ `config/project.yaml`): sau dedup exact toàn cục, cùng `vehicle`, `0 < dt <= 9s`, và (`round(x,5), round(y,5)` trùng nhau HOẶC khoảng cách `< 5.0 m`).
- Tổng số ping near-duplicate: `3,056,363` (`3.108%` trên `98,339,279` dòng dedup), trong đó **`93.76%` (~94%) nằm trong cùng shard** (`2,865,721 / 3,056,363`), chỉ `190,642` (`6.24%`) là xuyên shard.
- **Nguyên nhân (đối chiếu từ `results/01_data_profile.json` và `results/03_method_evidence.json` [`aux_copy_direction`]):** Không phải do shard chồng thời gian (`93.76%` cùng shard trên toàn tập; riêng `26/03` là `99.38%` cùng shard, còn `18/04` có `75.94%` xuyên shard), mà do luồng ping phụ chứa bản sao fix với timestamp lệch.
- Biến động theo ngày (`near_duplicates_measurement_only.by_date_vn`):
  - Ngày bình thường: khoảng `1.00%`–`1.67%` (vd. `2025-04-01`: `1.4249%`, `2025-04-15`: `1.3272%`).
  - Các ngày xuất hiện luồng ping phụ ở mức cao: `2025-03-25` (`10.5155%`), `2025-03-26` (`11.0692%`), `2025-03-27` (`10.7371%`), `2025-03-28` (`10.8488%`), `2025-03-29` (`10.7389%`), `2025-03-30` (`10.7741%`), `2025-04-14` (`6.5732%`), `2025-04-18` (`7.0058%`), `2025-04-21` (`5.3903%`), `2025-04-25` (`5.854%`).
- **Quy tắc xử lý:** Gộp (drop) các ping near-duplicate ở **S2.1** theo `PLAN.md` (bỏ ping `i` nếu `0 < dt <= near_dup_max_dt_sec` và vị trí trùng làm tròn 5 chữ số hoặc cách `< near_dup_max_dist_m`).

### 5. Ngữ nghĩa trường Protobuf & Kiểm tra chuyển động khi thiếu `speed`

- Trên `103,022,631` bản ghi, mọi trường đều có `zero_or_false_when_present_count = 0` (`0.0%`), phù hợp với cơ chế lược bỏ giá trị mặc định của protobuf3: `ignition` thiếu `20.3248%` (mặc định `False`), `speed` thiếu `52.2226%` (mặc định `0`), `door_up` thiếu `88.1304%`, `door_down` thiếu `91.371%`, `heading` thiếu `89.3358%`, `aircon` thiếu `28.7001%`, `driver` thiếu `45.9495%`, `working` thiếu `99.8191%`, `sos` thiếu `100.0%`.
- **Kiểm tra chuyển động trên `48,199,684` đoạn hợp lệ thiếu `speed` (`0 < dt <= 60s`, cả 2 đầu trong bbox):**
  - `v_gps > 5 km/h`: `2,087,878` (`4.3317%`)
  - `v_gps >= 10 km/h`: `1,048,226` (`2.1748%`)
  - `dist >= 30 m`: `1,303,335` (`2.704%`)
  - `v_gps >= 10 km/h` HOẶC `dist >= 30 m`: `1,384,427` (`2.8723%`)

### 6. Định hướng tọa độ & Chi tiết 8 xe ngoài bbox TP.HCM

- `x_lng_y_lat_standard`: `102,786,157` (`99.7705%`); `x_lat_y_lng_swapped`: `0` (`0.0%`); `neither_or_outside_bbox`: `236,474` (`0.2295%`); `absurd_coord_count_gt180_or_gt90`: `10`; `zero_zero_count`: `0`; `null_coord_count`: `0`.
- **Phân tích theo từng xe ngoài bbox (`outside_bbox_by_vehicle`, lấy mẫu phân tầng `3` dòng/xe trong `outside_bbox_stratified_samples`):**

| Vehicle (rút gọn 8 ký tự đầu) | `out_pings` | `total_vehicle_pings` | `out_pct` | `absurd_pings` | `min_x..max_x` (hợp lệ) | `min_y..max_y` (hợp lệ) |
|---|---|---|---|---|---|---|
| `5fb36955` | `79,936` | `112,303` | `71.1789%` | `0` | `103.842499..109.372124` | `10.783729..22.590853` |
| `514fee15` | `75,038` | `126,173` | `59.4723%` | `0` | `103.84243..109.372154` | `10.783875..22.590826` |
| `2b2137ac` | `36,678` | `252,932` | `14.5011%` | `0` | `105.558415..109.37247` | `10.856093..21.579035` |
| `fef9a4aa` | `17,826` | `17,826` | `100.0%` | `0` | `105.26467..105.306722` | `19.292648..19.348707` |
| `f0f4c951` | `17,713` | `17,713` | `100.0%` | `0` | `105.27774..105.327472` | `21.554912..21.590038` |
| `2ab23af5` | `6,367` | `6,367` | `100.0%` | `0` | `105.668998..105.795745` | `21.317565..21.403862` |
| `ad0bbe1b` | `2,906` | `257,688` | `1.1277%` | `0` | `107.020748..107.270973` | `10.387062..10.688445` |
| `1c9782b5` | `10` | `255,496` | `0.0039%` | `10` | `null` (`max_abs_x = 1.0653236e14`) | `null` (`max_abs_y = 1.094439e14`) |

### 7. Khoảng lấy mẫu `dt`, Vận tốc, Cửa, Máy & Mapping xe–tuyến

- `sampling_interval_dt_sec` (`98,338,751` đoạn): `p5 = 9.0s`, `p50 = 10.0s`, `p95 = 31.0s`, `gt_60s_pct = 3.252%`, `gt_300s_pct = 0.0407%`.
- `speed_door_ignition`: `speed_eq_0_or_missing_pct = 52.2226%`, `speed_gt_85_pct = 0.0001%`, `speed_lt_0_pct = 0.0%`, `positive_speed_p5_p50_p95 = [4.0, 20.0, 42.0]`, `door_up_or_down_true_pct = 11.8696%`, `ignition_false_or_missing_pct = 20.3248%`.
- `vehicle_route_mapping_audit`: `csv_rows = 1547`, `distinct_vehicles_in_csv = 967`, `vehicles_with_multiple_routes_raw = 264`, `vehicles_with_multiple_routes_normalized = 258`, `distinct_route_codes_raw = 33`, `distinct_route_codes_normalized = 31`, `leading_zero_route_variants = ["01", "03"]`, `pings_with_vehicle_in_mapping_pct = 100.0%`.
- `shard_time_summary` (`results/01_shard_time_ranges.csv`): `517` shard, `51` shard kéo dài `> 24h` (dài nhất `sub_raw_764`: `547.05` giờ).

### 8. Phát hiện Outage mức slot 15 phút + đệm ±1 guard slot (`results/01_outage_slots.csv` — `232` slot = `214` `ratio` + `18` `guard`, `9` episode)

Quy tắc từ `config/project.yaml` (`temporal.window_minutes = 15`, `profiling.outage_relative_ratio = 0.50`, `profiling.outage_guard_slots = 1`): đánh dấu slot `ratio` nếu `pings_dedup < 0.50 * med_pings` **HOẶC** `active_vehicles < 0.50 * med_veh` (median cùng slot-of-day & `day_type` trên các ngày sạch `train/val`), sau đó đệm thêm `±1` slot `guard` (chỉ trong vùng có dữ liệu).

**Bảng `outage_episodes` (copy nguyên văn từ `results/01_data_profile.json`):**

| # | `start` | `last_slot_start` | `end` | `slot_count` | `ratio_slot_count` | `guard_slot_count` | `min_ratio_pings` | `min_ratio_veh` |
|---|---|---|---|---|---|---|---|---|
| 1 | `2025-03-20 12:00` | `2025-03-20 12:30` | `2025-03-20 12:45` | `3` | `1` | `2` | `0.4` | `0.9885` |
| 2 | `2025-03-26 18:15` | `2025-03-26 19:30` | `2025-03-26 19:45` | `6` | `4` | `2` | `0.5516` | `0.4434` |
| 3 | `2025-03-26 20:15` | `2025-03-26 20:45` | `2025-03-26 21:00` | `3` | `1` | `2` | `0.5512` | `0.4444` |
| 4 | `2025-04-13 13:45` | `2025-04-13 14:30` | `2025-04-13 14:45` | `4` | `2` | `2` | `0.0102` | `0.287` |
| 5 | `2025-04-21 10:45` | `2025-04-22 08:15` | `2025-04-22 08:30` | `87` | `85` | `2` | `0.2183` | `0.2795` |
| 6 | `2025-04-22 16:15` | `2025-04-23 01:45` | `2025-04-23 02:00` | `39` | `37` | `2` | `0.0012` | `0.0023` |
| 7 | `2025-04-24 12:00` | `2025-04-24 22:30` | `2025-04-24 22:45` | `43` | `41` | `2` | `0.0012` | `0.0023` |
| 8 | `2025-04-30 07:45` | `2025-04-30 17:15` | `2025-04-30 17:30` | `39` | `37` | `2` | `0.0012` | `0.0023` |
| 9 | `2025-05-05 10:30` | `2025-05-05 12:15` | `2025-05-05 12:30` | `8` | `6` | `2` | `0.0033` | `0.0069` |

**Outage xuất hiện ngay trong tập train (`2025-03-20`, `2025-03-26`, `2025-04-13` — lấy trực tiếp từ `results/01_outage_slots.csv`):**
- `2025-03-20`: `12:00–12:45` (`3` slot: `12:15` là `ratio` với `10,239` vs `25,597.0` pings, `ratio_pings = 0.4`, `431` xe; `12:00` và `12:30` là `guard`).
- `2025-03-26`: 2 episode buổi tối — `18:15–19:45` (`6` slot: `4` slot `ratio` `18:30–19:15` chỉ còn `191–193` vs `427–433` xe, `min_ratio_veh = 0.4434`; `2` slot `guard` ở `18:15`, `19:30`) và `20:15–21:00` (`3` slot: `1` slot `ratio` `20:30` còn `180` vs `405` xe, `ratio_veh = 0.4444`; `2` slot `guard` ở `20:15` `ratio_pings = 0.5821` và `20:45` `ratio_pings = 0.7711`).
- `2025-04-13`: `13:45–14:45` (`4` slot: `14:00` `ratio_pings = 0.2185` với `5,431` vs `24,854.5` pings và `14:15` `ratio_pings = 0.0102`, `ratio_veh = 0.287` với `253` pings / `124` xe; `13:45` và `14:30` là `guard`).
- **Hệ quả cho Phase 3 (S3):** Các bảng baseline và free-flow (`v_ff`, historical profile) ở **S3 bắt buộc phải lọc theo cờ outage** (`is_outage_slot == False`), không chỉ riêng tập test.

**Tự kiểm 3 mốc bắt buộc của REVIEW #2c:**
- [x] Episode `21/04` bắt đầu **`2025-04-21 10:45`** (`guard`: `15,436` vs `25,694.0` pings, `ratio_pings = 0.6008`; tổng `87` slot = `85` ratio + `2` guard).
- [x] Episode `30/04` bắt đầu **`2025-04-30 07:45`** (tổng `39` slot = `37` ratio + `2` guard, kéo dài đến hết slot `17:15`).
- [x] `30/04` `effective_window_after_slot_mask_ict` = **`03:00`–`07:44`** (`18` slot outage bị loại, `share_ratio_drop_pct = 98.46%`).

### 9. Kiểm chứng ngày cấm đường diễu binh (mask theo tập slot đã đệm ±1 guard)

| Ngày | Giai đoạn | Khung ICT chính thức | Khung thực tế sau mask (`effective_window_after_slot_mask_ict`) | Số slot outage loại | `citywide_completeness_ratio` | Tỷ trọng polygon (Sự kiện vs Đối chứng) | `share_ratio_drop_pct` | `status` |
|---|---|---|---|---|---|---|---|---|
| `2025-04-18` | Hợp luyện lần 1 | `18:00`–`23:59` | `18:00`–`23:59` | `0` | `0.999` | `0.842%` vs `3.1427%` | `73.21%` | `verified_by_data` |
| `2025-04-22` | Hợp luyện lần 2 | `17:30`–`23:59` | `null` | `26` | `0.0024` | `null` vs `null` | `null` | `unverifiable_data_outage` |
| `2025-04-25` | Sơ duyệt cấp Nhà nước | `15:30`–`23:59` | `15:30`–`23:59` | `0` | `1.0039` | `0.7067%` vs `3.9182%` | `81.96%` | `verified_by_data` |
| `2025-04-27` | Tổng duyệt cấp Nhà nước | `03:00`–`13:00` | `03:00`–`13:00` | `0` | `0.9819` | `0.5202%` vs `3.5563%` | `85.37%` | `verified_by_data` |
| `2025-04-30` | Lễ kỷ niệm & Diễu binh chính thức | `03:00`–`12:00` | `03:00`–`07:44` | `18` | `0.4532` | `0.0391%` vs `2.5302%` | `98.46%` | `verified_by_data` |

---

### Gate S1.1c
- [x] `103,022,631` bản ghi (Milestone: `103M`), `528` xe (Milestone: `528`), `31` tuyến chuẩn hóa (Milestone: `31`). **Milestone ghi 50 ngày; dữ liệu có 52 ngày UTC (lệch 4%, trong ±5%); report dùng 52.**
- [x] `hour_histogram_vn` phù hợp khung giờ hoạt động xe buýt TP.HCM (~04:30–05:30 bắt đầu, thưa ban đêm).
- [x] Đệm `±1` guard slot (`232` slot = `214` `ratio` + `18` `guard`), `_meta.git_sha` sạch (`83fa881`), đạt 3/3 mốc tự kiểm S1.1c.
- [x] Chưa làm **S2.1**, chưa sửa `pipelines/common/cleaning.py`.

---

## STEP REPORT — S1.2 (Notebook vẽ hình `notebooks/01_data_profile.ipynb`)

- **STATUS:** PASS
- **FILE MỚI:** `notebooks/01_data_profile.ipynb` và 6 hình PNG trong `results/figures/`:
  1. `results/figures/01a_daily_coverage_raw_vs_dedup.png` (`175K`) — Số dòng mỗi ngày (`rows_raw` vs `rows_dedup`), tô nền các ngày có outage episode. Nguồn: `results/01_data_profile.json [data.daily_coverage_vn, data.overview]` & `results/01_outage_slots.csv`.
  2. `results/figures/01b_hour_histogram_utc_vs_ict.png` (`76K`) — Histogram giờ UTC vs ICT (2 panel). Nguồn: `results/01_data_profile.json [data.hour_histogram_utc, data.hour_histogram_vn]`.
  3. `results/figures/01c_near_duplicate_rate_by_day.png` (`86K`) — `near_dup_pct` theo ngày. Nguồn: `results/01_data_profile.json [data.near_duplicates_measurement_only]`.
  4. `results/figures/01d_outage_timeline_slots.png` (`130K`) — Timeline outage trục ngày × giờ (slot 15 phút), tô theo `flag_reason` (`ratio` vs `guard`). Nguồn: `results/01_outage_slots.csv` & `results/01_data_profile.json [data.outage_detection_relative, data.daily_coverage_vn]`.
  5. `results/figures/01e_parade_closure_verification.png` (`127K`) — Tỷ trọng polygon event vs control, ghi `status`, `% giảm`, và khung thực tế sau mask. Nguồn: `results/01_data_profile.json [data.parade_closure_verification]`.
  6. `results/figures/01f_outside_bbox_vehicles.png` (`183K`) — Biểu đồ `out_pct` + bảng 8 xe ngoài bbox. Nguồn: `results/01_data_profile.json [data.coordinates.outside_bbox_by_vehicle]`.

### Lệnh đã chạy & Output thật ("Restart & Run All" từ kernel sạch)
```text
$ cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
$ .venv/bin/jupyter nbconvert --to notebook --execute --inplace notebooks/01_data_profile.ipynb && ls -lh results/figures/01*.png

[NbConvertApp] Converting notebook notebooks/01_data_profile.ipynb to notebook
[NbConvertApp] Writing 22805 bytes to notebooks/01_data_profile.ipynb
-rw-r--r--@ 1 huynhxuanquocviet  staff   175K Dec  2 09:30 results/figures/01a_daily_coverage_raw_vs_dedup.png
-rw-r--r--@ 1 huynhxuanquocviet  staff    76K Dec  2 09:30 results/figures/01b_hour_histogram_utc_vs_ict.png
-rw-r--r--@ 1 huynhxuanquocviet  staff    86K Dec  2 09:30 results/figures/01c_near_duplicate_rate_by_day.png
-rw-r--r--@ 1 huynhxuanquocviet  staff   130K Dec  2 09:30 results/figures/01d_outage_timeline_slots.png
-rw-r--r--@ 1 huynhxuanquocviet  staff   127K Dec  2 09:30 results/figures/01e_parade_closure_verification.png
-rw-r--r--@ 1 huynhxuanquocviet  staff   183K Dec  2 09:30 results/figures/01f_outside_bbox_vehicles.png
```

### Gate S1.2
- [x] Notebook chạy sạch từ kernel mới (`jupyter nbconvert --execute`, exit code 0).
- [x] Đủ `6` hình PNG trong `results/figures/`, đã kiểm tra trực quan từng hình (không chồng chữ, không cắt nhãn, đủ chú thích nguồn file/khóa JSON và `git_sha = 83fa881`).
- [x] Chỉ đọc `results/01_data_profile.json` và `results/01_outage_slots.csv`, không đọc `data/lake/staging/`, không gõ tay bất kỳ số phân tích nào trong cell.
- [x] Chưa làm **S2.1**.
