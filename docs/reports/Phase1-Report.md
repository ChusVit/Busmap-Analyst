# Phase 1 Report — S1.0 & S1.1 (Bản sửa gửi REVIEW #2b)

- **Dự án:** CO5135 Big Data — Short-Term Traffic Congestion Estimation and Forecasting in HCMC Using Bus GPS Trajectories
- **Repo:** `hcmc-traffic-platform` (nhánh `main`)
- **Trạng thái:** S1.0 ĐẠT (đã chạy lại resume trên tree sạch để lấy `git_sha` sạch); S1.1 đã sửa đủ 11/11 mục từ REVIEW #2 và chạy lại toàn bộ trên 103,022,631 bản ghi. Dừng tại **🔍 REVIEW #2b** (chưa sửa `pipelines/common/cleaning.py`, chưa làm S2.1).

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

## STEP REPORT — S1.1 (Bản sửa theo REVIEW #2)

- **STATUS:** PASS (chờ REVIEW #2b xác nhận)
- **COMMITS:**
  - `12fbf71` — cập nhật `PLAN.md`, thêm khối `profiling:` vào `config/project.yaml`, sửa URL bài viết cấm đường ngày `22/04` (`muctim.tuoitre.vn`), chuyển `Phase*-Report.md` vào `docs/reports/`
  - `2f8645b`, `6469837`, `8078909` — cập nhật `pipelines/batch/01_profile_raw.py` (đủ 8/8 mục code REVIEW #2, không hardcode, sửa cột `route_no`, ghi JSON trước CSV để `git_sha` sạch)
  - `2846986` — cập nhật `results/01_data_profile.json`, `results/01_outage_hours.csv`, `results/01_shard_time_ranges.csv`
- **FILE KẾT QUẢ:**
  - `results/01_data_profile.json` (`_meta.git_sha = 8078909`, `_meta.config_hash = ddca2f8491ef`, `_meta.runtime_s = 1200.95`)
  - `results/01_outage_hours.csv` (`49` giờ outage)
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
[S1.1] Pass 6: Deduped minute-level citywide & polygon counts (outage + parade verification)...
[S1.1] Done in 1200.95s -> /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_data_profile.json, /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_outage_hours.csv, /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_shard_time_ranges.csv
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
- Tổng số ping near-duplicate: `3,056,363` (`3.108%` trên `98,339,279` dòng dedup), gồm `2,865,721` trong cùng shard và `190,642` xuyên shard.
- Biến động mạnh theo ngày (`near_duplicates_measurement_only.by_date_vn`):
  - Ngày bình thường: khoảng `1.00%`–`1.67%` (vd. `2025-04-01`: `1.4249%`, `2025-04-15`: `1.3272%`).
  - Các ngày có shard chồng thời gian lớn tăng vọt: `2025-03-25` (`10.5155%`), `2025-03-26` (`11.0692%`), `2025-03-27` (`10.7371%`), `2025-03-28` (`10.8488%`), `2025-03-29` (`10.7389%`), `2025-03-30` (`10.7741%`), `2025-04-14` (`6.5732%`), `2025-04-18` (`7.0058%`), `2025-04-25` (`5.854%`), `2025-04-21` (`5.3903%`).
- Top 5 cặp shard chồng thời gian có nhiều near-duplicate xuyên shard nhất (`top_20_cross_shard_pairs`):
  - `sub_raw_384`–`sub_raw_413`: `8,391`
  - `sub_raw_411`–`sub_raw_414`: `7,717`
  - `sub_raw_436`–`sub_raw_454`: `5,461`
  - `sub_raw_438`–`sub_raw_454`: `5,453`
  - `sub_raw_339`–`sub_raw_344`: `5,400`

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

### 8. Phát hiện Outage tương đối (`results/01_outage_hours.csv` — `49` giờ outage)

Quy tắc từ `config/project.yaml`: `pings_dedup(date_vn, hour_vn) < 0.50 * median(cùng hour_vn & day_type trên các ngày sạch train/val)`. Đã bắt đầy đủ các đợt gián đoạn:
- **`2025-04-21` từ 11h đến 23h** (13 giờ: `ratio_to_median` từ `0.359` lúc 11h giảm xuống `0.2221`–`0.234` trong khung 12h–20h) và kéo sang **`2025-04-22` 00h–01h, 04h–07h** (6 giờ: `0.2349`–`0.4737`).
- **`2025-04-22` 17h–23h** (7 giờ: `0.0012`–`0.0085`) và **`2025-04-23` 00h–01h** (2 giờ: `0.0076`, `0.3091`).
- **`2025-04-24` 12h–22h** (11 giờ: `0.2108` lúc 12h, `0.0012`–`0.0056` lúc 13h–21h, `0.4926` lúc 22h).
- **`2025-04-30` 08h–16h** (9 giờ: `0.1351` lúc 08h, `0.0018`–`0.0021` lúc 09h–16h).
- **`2025-05-05` 11h** (1 giờ: `500` vs `104,612.0`, `ratio = 0.0048`).

### 9. Kiểm chứng ngày cấm đường diễu binh (chỉ số tỷ trọng trên dữ liệu dedup, lọc theo phút, loại giờ outage)

Công thức: `share_ratio_drop_pct = 100 * (1 - (poly_ev / city_ev) / (poly_ctrl / city_ctrl))` sau khi loại các giờ outage khỏi cả event và control (đối chứng: cùng thứ trong tuần trên tập `train+val` sạch từ `config/project.yaml`).

| Ngày | Giai đoạn | Khung ICT | Giờ outage đã loại | Độ phủ toàn TP (`citywide_completeness_ratio`) | Tỷ trọng polygon (Sự kiện vs Đối chứng) | `share_ratio_drop_pct` | `status` |
|---|---|---|---|---|---|---|---|
| `2025-04-18` | Hợp luyện lần 1 | `18:00`–`23:59` | `[]` | `0.999` | `0.842%` vs `3.1427%` | `73.21%` | `verified_by_data` |
| `2025-04-22` | Hợp luyện lần 2 | `17:30`–`23:59` | `[17, 18, 19, 20, 21, 22, 23]` | `0.0024` | `null` vs `null` | `null` | `unverifiable_data_outage` |
| `2025-04-25` | Sơ duyệt cấp Nhà nước | `15:30`–`23:59` | `[]` | `1.0039` | `0.7067%` vs `3.9182%` | `81.96%` | `verified_by_data` |
| `2025-04-27` | Tổng duyệt cấp Nhà nước | `03:00`–`13:00` | `[]` | `0.9819` | `0.5202%` vs `3.5563%` | `85.37%` | `verified_by_data` |
| `2025-04-30` | Lễ kỷ niệm & Diễu binh chính thức | `03:00`–`12:00` | `[8, 9, 10, 11, 12]` | `0.4532` | `0.0379%` vs `2.629%` | `98.56%` | `verified_by_data` |
| `2025-04-30` | Lễ kỷ niệm & Diễu binh chính thức (khung sạch trước outage) | `03:00`–`09:00` | `[8, 9]` | `0.7333` | `0.0379%` vs `2.629%` | `98.56%` | `verified_by_data` |

---

### Gate S1.1
- [x] Khớp Milestone 1 (`103,022,631` vs `103M`, `528` vs `528`, `31` tuyến chuẩn hóa vs `31`, giải thích `53` ngày VN / `52` ngày UTC vs `50 days`).
- [x] `hour_histogram_vn` phù hợp khung giờ hoạt động xe buýt TP.HCM (~04:30–05:30 bắt đầu, thưa ban đêm).
- [x] Đủ 8/8 chỉnh sửa code + 3/3 chỉnh sửa báo cáo/provenance của REVIEW #2 (`git_sha` sạch cho cả S1.0 `12fbf71` và S1.1 `8078909`).
- [x] Chưa sửa `pipelines/common/cleaning.py`, chưa làm S2.1.

### Vấn đề / Đề xuất mở cho REVIEW #2b
1. **Quy tắc xử lý near-duplicate ở S2.1:** Kết quả đo cho thấy `3,056,363` ping (`3.108%`) có `0 < dt <= 9s` và trùng/cách `< 5m`, tập trung cao ở giai đoạn `25–30/03` (`10.5%–11.1%`) và các ngày `14/04`, `18/04`, `25/04` (`5.9%–7.0%`). Chờ reviewer chốt quy tắc lọc (hoặc giữ nguyên và xử lý ở tầng segment S2.2) trước khi viết S2.1.
2. Sau khi được duyệt **REVIEW #2b**, bước tiếp theo là **S1.2** (`notebooks/01_data_profile.ipynb` vẽ hình từ `01_data_profile.json` vào `results/figures/`) rồi sang **S2.1** (`cleaning.py` + `02_etl.py`).
