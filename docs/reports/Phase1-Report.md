# Phase 1 Report — S1.0 & S1.1 (Gửi REVIEW #2)

- **Dự án:** CO5135 Big Data Mini-project — HCMC Bus GPS Traffic Analysis & Anomaly Detection
- **Repo:** `hcmc-traffic-platform` (nhánh `main`)
- **Trạng thái:** Hoàn tất 5 điều kiện REVIEW #1 + hoàn tất **S1.0** và **S1.1**. Dừng tại **🔍 REVIEW #2** (chưa sửa `pipelines/common/cleaning.py`, chưa chạy S1.2 / S2.1).

---

## 0. Tổng hợp xử lý 5 điều kiện của REVIEW #1

| # | Yêu cầu REVIEW #1 | Trạng thái | Commit |
|---|---|---|---|
| 1 | Commit `PLAN.md` + `GEMINI.md` | **DONE** | `f461133` |
| 2 | Cập nhật `config/project.yaml`: splits S6.2 (`train` 20/03–13/04, `val` 14–17/04, `test` 18/04–10/05 kèm danh sách `test_event` / `test_holiday` / `test_normal`), ghi chú biên dữ liệu UTC (`20/03 07:00 → 11/05 06:59` ICT), thay link trang chủ VOV/SGGP bằng URL bài viết cụ thể cho từng ngày cấm đường | **DONE** | `156fa4d` |
| 3 | `pipelines/common/results.py`: gắn hậu tố `"-dirty"` vào `git_sha` nếu `git status --porcelain` không rỗng | **DONE** | `156fa4d` |
| 4 | Sửa `Phase0-Report.md`: ghi rõ `inventory_raw.py` chỉ đọc 200 bản ghi đầu của 1 file; bỏ claim chưa kiểm chứng "tránh trùng lặp" của `sample.json` | **DONE** | `156fa4d` |
| 5 | Frontend: chạy `npm ci && npm run build` và lưu log thật | **DONE** | `4fa4ba4` |

### Log thật Frontend (`npm ci && npm run build`)

```text
$ PATH="/Applications/Docker.app/Contents/Resources/bin:$PATH" docker run --rm \
    -v "/Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/frontend:/app" \
    -w /app node:20-alpine sh -c "npm ci && npm run build"

added 212 packages, and audited 213 packages in 3s
32 packages are looking for funding
found 0 vulnerabilities

> frontend@0.0.0 build
> tsc -b && vite build

vite v5.4.21 building for production...
transforming...
✓ 1583 modules transformed.
rendering chunks...
computing gzip size...
dist/index.html                   0.86 kB │ gzip:   0.49 kB
dist/assets/index-Q4HmlWWM.css   77.74 kB │ gzip:  12.71 kB
dist/assets/index-bCHqplec.js   965.26 kB │ gzip: 277.67 kB
✓ built in 2.06s
```

---

## STEP REPORT — S1.0: Lossless Staging Parquet (`data/lake/staging/`)

- **Commit:** `0835112` — `S1.0: stage 517 raw JSON shards into lossless Parquet (103,022,631 rows)`
- **File mới:** `pipelines/batch/00_stage_raw.py`, `results/01_staging_counts.json`, cập nhật `.gitignore` (`*.tsbuildinfo`)
- **Nguyên tắc lossless:** Không lọc bất kỳ dòng nào; giữ nguyên `null` khi field bị lược bỏ trong JSON (không gán mặc định); gắn thêm `shard_id` (vd. `sub_raw_100`) để theo dõi nguồn shard; lưu nén Snappy theo schema cố định 15 cột.

### Lệnh đã chạy & Log thật

```text
$ cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
$ JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
  PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH" \
  .venv/bin/python pipelines/batch/00_stage_raw.py

[S1.0] Staging 517 JSON array shards -> /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/data/lake/staging
[S1.0] Progress: 517/517 shards (59.2s)
[S1.0] Done in 62.79s | JSON=103,022,631 | PyArrow=103,022,631 | Spark=103,022,631 | Staging=1.357 GB
[S1.0] Wrote /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_staging_counts.json
```

### Kết quả chính (`results/01_staging_counts.json`)

| Chỉ số | Giá trị đo thực tế |
|---|---|
| Số shard raw (`sub_raw_*.json`) | **517** |
| Tổng phần tử JSON đếm trực tiếp | **103,022,631** |
| Tổng dòng Parquet (PyArrow) | **103,022,631** |
| Tổng dòng đọc kiểm chứng bằng PySpark | **103,022,631** |
| Khớp tuyệt đối 3 tầng (`exact_match`) | **true** (sai lệch = 0) |
| Dung lượng raw JSON → Staging Parquet (Snappy) | **32.455 GB → 1.357 GB** (nén **23.9×**) |
| Thời gian chạy toàn bộ | **62.79 giây** |

*(Lưu ý minh bạch: `_meta.git_sha` của `01_staging_counts.json` là `4fa4ba4-dirty` vì script `00_stage_raw.py` và `01_profile_raw.py` chưa commit tại thời điểm chạy S1.0. Toàn bộ S1.1 sau đó đã chạy trên working tree sạch với `git_sha = f2b80dd`.)*

### Gate S1.0

- [x] `total_json_elements == total_parquet_rows == spark_verified_rows == 103,022,631` (**PASS**)
- [x] Không mất dữ liệu, giữ nguyên `null` của protobuf, gắn `shard_id` (**PASS**)
- [x] `results/01_staging_counts.json` có đầy đủ `_meta` provenance (**PASS**)

---

## STEP REPORT — S1.1: Profiling toàn bộ dữ liệu Raw (`01_profile_raw.py`)

- **Commits:**
  - `29e5627` — `S1.1: add full raw profiling script on staged Parquet`
  - `cde368c` — `S1.1: avoid Python worker in Pass 4 and pin PYSPARK_PYTHON`
  - `f2b80dd` — `S1.1: format min/max timestamps from epoch in UTC/ICT and quantify citywide outage confounder on parade dates`
  - `e68c57e` — `S1.1: profile full 103,022,631-row staged bus GPS dataset`
- **File kết quả:** `results/01_data_profile.json` (`_meta.git_sha = f2b80dd`, clean), `results/01_shard_time_ranges.csv` (517 dòng).
- **Chưa sửa `pipelines/common/cleaning.py`** (đúng yêu cầu REVIEW #1 — để sang S2.1).

### Lệnh đã chạy & Log thật

```text
$ cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
$ JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
  PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH" \
  .venv/bin/python pipelines/batch/01_profile_raw.py

[S1.1] Pass 1: Overall stats, protobuf field semantics, coordinate orientation...
[S1.1] Total rows = 103,022,631, distinct vehicles = 528
[S1.1] Pass 2: Hour histograms (UTC vs VN), daily coverage, shard time ranges...
[S1.1] Pass 3: Within-shard, cross-shard & global (vehicle, datetime) duplicates + payload conflicts...
[S1.1] Pass 4: Vehicle mapping cross-check...
[S1.1] Pass 5: Sampling interval (dt) & moving >5 km/h among speed-missing pings...
[S1.1] Pass 6: Verifying parade closure dates inside District 1 polygon...
[S1.1] Done in 588.84s -> /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_data_profile.json & /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/01_shard_time_ranges.csv
```

---

### 1. Tổng quan & Đối chiếu với Milestone 1

| Chỉ số | Kết quả S1.1 (toàn bộ 517 shards) | Milestone 1 | Nhận xét |
|---|---|---|---|
| Tổng bản ghi raw | **103,022,631** | ~103M | Khớp (< 0.1%) |
| Số xe duy nhất (`vehicle`) | **528** | 528 | Khớp tuyệt đối |
| Số ngày theo giờ VN (`date_vn`) | **53** (`2025-03-20` → `2025-05-11`) | ~52 | 51 ngày đầy đủ + 2 ngày biên (20/03 từ 07:00 ICT; 11/05 đến 06:59 ICT) |
| Biên thời gian UTC | `2025-03-20 00:00:00` → `2025-05-10 23:59:59` | — | Đúng 52 ngày UTC tròn (`00:00:00` → `23:59:59`) |
| Biên thời gian VN (ICT, UTC+7) | `2025-03-20 07:00:00` → `2025-05-11 06:59:59` | — | Khớp biên UTC+7 |
| Trung bình dòng/ngày VN | **1,943,823.2** | ~2.0M | 53 ngày gồm 2 ngày biên một phần |
| Trung bình xe hoạt động/ngày | **455.5** | — | Ổn định 425–475 xe/ngày |

### 2. Phân bố giờ (UTC vs VN) & Kiểm chứng múi giờ

- **Giờ VN (`hour_histogram_vn`, UTC+7):** Thấp nhất lúc **02:00** (`1,728,859` pings), bắt đầu tăng mạnh lúc **04:00** (`3,099,532`) và **05:00** (`4,971,926`), duy trì cao nguyên **5.15M–6.31M pings/giờ** từ **06:00 đến 19:00**, rồi giảm dần từ **20:00** (`4,179,099`) về **23:00** (`2,186,020`).
- **Kết luận:** Xác nhận 100% epoch `datetime` là **UTC**, chuyển sang `Asia/Ho_Chi_Minh` (UTC+7) khớp hoàn toàn với khung giờ hoạt động xe buýt TP.HCM (~04:30–21:30).

### 3. Trùng lặp toàn cục `(vehicle, datetime)` & Xung đột payload

| Chỉ số | Số lượng | Tỷ lệ |
|---|---|---|
| Tổng bản ghi staging | **103,022,631** | 100.0000% |
| Trùng lặp **trong cùng shard** (`within_shard_duplicates`) | **1,712,559** | **1.6623%** |
| Trùng lặp **xuyên shard** (`cross_shard_duplicates`) | **2,970,793** | **2.8836%** |
| **Tổng trùng lặp toàn cục** (`global_duplicates`) | **4,683,352** | **4.5459%** |
| Bản ghi duy nhất toàn cục (`global_unique_rows`) | **98,339,279** | **95.4541%** |
| Số nhóm key `(vehicle, datetime)` bị trùng | **3,307,296** | 100% nhóm trùng |
| Số nhóm trùng có **payload xung đột** (`x, y, speed, ignition, door_up, door_down` khác nhau) | **990,654** | **29.9536%** nhóm trùng |

**Hàm ý cho S2.1:** Bắt buộc dedup **toàn cục** theo `(vehicle, datetime)` (vì 63.4% bản ghi trùng là xuyên shard), và cần quy tắc tie-break xác định (deterministic) cho ~30% nhóm trùng có xung đột payload (vd. ưu tiên bản ghi có tọa độ hợp lệ trong bbox, đầy đủ field `speed`/`ignition`, và giá trị mới nhất/nhất quán).

### 4. Ngữ nghĩa trường Protobuf3 (lược bỏ giá trị mặc định)

Trong toàn bộ **103,022,631** bản ghi, **mọi trường đều có `zero_or_false_when_present = 0` (0.0000%)**. Điều này chứng minh tuyệt đối dữ liệu xuất từ protobuf3 có cơ chế lược bỏ trường mang giá trị mặc định (`0`, `False`, `""`):

| Trường | Có mặt (%) | Thiếu / mặc định (%) | Giá trị `0`/`False`/`""` khi có mặt | Ý nghĩa khi thiếu |
|---|---|---|---|---|
| `msgType`, `vehicle`, `datetime`, `x`, `y` | 100.0000% | 0.0000% | 0 | Luôn hiện diện |
| `ignition` | 79.6752% | 20.3248% | 0 | `ignition = False` (tắt máy) |
| `aircon` | 71.2999% | 28.7001% | 0 | `aircon = False` |
| `driver` | 54.0505% | 45.9495% | 0 | `driver = ""` |
| `speed` | 47.7774% | 52.2226% | 0 | `speed = 0` (đứng yên hoặc lỗi cảm biến) |
| `door_up` | 11.8696% | 88.1304% | 0 | `door_up = False` |
| `heading` | 10.6642% | 89.3358% | 0 | `heading = 0` |
| `door_down` | 8.6290% | 91.3710% | 0 | `door_down = False` |
| `working` | 0.1809% | 99.8191% | 0 | `working = False` |
| `sos` | 0.0000% | 100.0000% | 0 | `sos = False` |

- **Kiểm tra xe đang chạy trong nhóm thiếu `speed` (`dt ≤ 60s`, tọa độ trong bbox):** Trong `48,202,219` đoạn hợp lệ thiếu `speed`, có **2,088,145 đoạn (4.3321%)** có vận tốc GPS Haversine **> 5 km/h** (và ≤ 85 km/h). Như vậy ~95.67% bản ghi thiếu `speed` thực sự đứng yên (`0 km/h`), còn 4.33% là xe đang di chuyển nhưng thiếu tín hiệu `speed` → S2.1 sẽ phân biệt rõ `speed = 0` khi đứng yên và gắn cờ/tính `v_gps` cho 4.33% còn lại.

### 5. Định hướng tọa độ (`x`, `y`) & Dữ liệu ngoài bbox TP.HCM

| Nhóm tọa độ | Số bản ghi | Tỷ lệ |
|---|---|---|
| Chuẩn `x = lng` (106.35–107.05), `y = lat` (10.35–11.20) | **102,786,157** | **99.7705%** |
| Bị đảo `x = lat`, `y = lng` | **0** | **0.0000%** |
| Ngoài bbox TP.HCM (`neither_or_outside_bbox`) | **236,474** | **0.2295%** |
| Tọa độ `(0, 0)` hoặc `null` | **0** | **0.0000%** |

- **Kết luận chất lượng dữ liệu:** Không có bất kỳ ping nào bị "nhiễu đảo tọa độ" (`0/103,022,631`). Trong dữ liệu thật, `x = lng`, `y = lat` là quy ước nhất quán 100%; chỉ có Bảng 3 trong tài liệu PDF mô tả ngược nhãn `x`/`y`.
- **Phát hiện từ 20 mẫu ngoài bbox (`neither_samples_20`):** Toàn bộ 20 mẫu đều có `x ≈ 103.84–103.98`, `y ≈ 22.47–22.59` (khu vực **Lào Cai / Sa Pa**, miền Bắc Việt Nam) với vận tốc 12–25 km/h và `ignition = True` (từ các xe như `5fb36955...`, `514fee15...`). Đây là xe nằm ngoài TP.HCM trong cùng hệ thống giám sát, cần lọc theo bbox TP.HCM ở S2.1.

### 6. Khoảng lấy mẫu (`dt`), Vận tốc, Cửa, Máy & Mapping xe–tuyến

- **Khoảng lấy mẫu `dt` (trên `98,338,751` đoạn sau global dedup):** `p5 = 9s`, `p50 = 10s`, `p95 = 31s`; `dt > 60s`: **3.2520%**, `dt > 300s`: **0.0407%**.
- **Vận tốc dương hợp lệ (`0 < speed ≤ 85`):** `p5 = 4.0 km/h`, `p50 = 20.0 km/h`, `p95 = 42.0 km/h`; `speed > 85 km/h`: **0.0001%**; `speed < 0`: **0.0%**.
- **Trạng thái cửa & máy:** `door_up | door_down = True`: **11.8696%**; `ignition = False` (thiếu): **20.3248%**.
- **Audit `vehicle_route_mapping.csv`:** `1,547` dòng dữ liệu, `967` xe duy nhất (`528` xe xuất hiện trong GPS; **100.0000%** của 103,022,631 pings đều khớp xe trong file mapping!). Có `264` xe ánh xạ nhiều tuyến dạng raw (`258` xe sau khi chuẩn hóa bỏ số `0` đầu ở `'01'`, `'03'`; tổng `33` mã tuyến raw → `31` mã tuyến chuẩn hóa).
- **Shard chồng lấn thời gian (`results/01_shard_time_ranges.csv`):** `51/517` shard kéo dài **> 24 giờ**; dài nhất là `sub_raw_764` (`547.05` giờ: `2025-04-07` → `2025-04-30`), `sub_raw_554` (`292.73` giờ), `sub_raw_629` (`223.0` giờ).

### 7. Khoảng trống dữ liệu (`service_gap_hours_lt_1000_pings`, 05:00–21:00 VN) & Kiểm chứng ngày cấm đường diễu binh 30/04

#### Các khoảng gián đoạn thu thập toàn thành phố phát hiện được:
- **Biên dữ liệu:** `2025-03-20` (05h–06h: 0 pings, dữ liệu bắt đầu 07:00 ICT) và `2025-05-11` (07h–21h: 0 pings, dữ liệu kết thúc 06:59 ICT).
- **Gián đoạn thu thập giữa kỳ (outages):**
  - `2025-04-22` lúc **17:00–21:00 ICT** (`124–257` pings/giờ toàn TP)
  - `2025-04-24` lúc **13:00–21:00 ICT** (`122–428` pings/giờ toàn TP)
  - `2025-04-30` lúc **09:00–16:00 ICT** (`175–267` pings/giờ toàn TP)
  - `2025-05-05` lúc **11:00 ICT** (`873` pings)

#### Kiểm chứng 5 ngày cấm đường diễu binh trong polygon Quận 1 (so với cùng thứ trong tuần giai đoạn 20/03–17/04, trừ 07/04):

| Ngày | Giai đoạn | Khung giờ ICT | Pings trong polygon (Sự kiện vs TB đối chứng) | Giảm trong polygon | Giảm toàn TP (cùng khung giờ) | Đánh giá dữ liệu |
|---|---|---|---|---|---|---|
| `2025-04-18` | Hợp luyện lần 1 | 18:00–23:59 | `3,896` vs `14,557.0` | **-73.24%** | -1.38% | **`verified_by_data`** |
| `2025-04-22` | Hợp luyện lần 2 | 17:30–23:59 | `0` vs `21,192.0` | **-100.00%** | **-99.78%** *(outage 17h–21h)* | **`verified_with_citywide_outage_caveat`** |
| `2025-04-25` | Sơ duyệt cấp Nhà nước | 15:30–23:59 | `6,878` vs `31,355.0` | **-78.06%** | -2.60% | **`verified_by_data`** |
| `2025-04-27` | Tổng duyệt cấp Nhà nước | 03:00–13:00 | `5,993` vs `36,310.0` | **-83.49%** | -3.24% | **`verified_by_data`** |
| `2025-04-30` | Lễ kỷ niệm & Diễu binh | 03:00–12:00 | `137` vs `34,931.0` | **-99.61%** | **-62.23%** *(outage 09h–16h)* | **`verified_with_citywide_outage_caveat`** |

**Nhận xét khoa học quan trọng:** 3 ngày `18/04`, `25/04`, `27/04` có độ phủ toàn thành phố bình thường (giảm toàn TP chỉ 1.38%–3.24%) nhưng lượng ping trong polygon Quận 1 giảm mạnh **73.24%–83.49%**, xác nhận rõ tín hiệu cấm đường diễu binh. Riêng `22/04` và `30/04` chịu ảnh hưởng đồng thời của sự cố gián đoạn thu thập dữ liệu toàn thành phố (outage) — khi đánh giá anomaly/forecast ở Phase 4–6 (S6.2) cần tách bạch rõ 2 ngày này để tránh nhầm lẫn outage với traffic drop!

---

### Gate S1.1

- [x] Khớp tổng số dòng (`103,022,631`), số xe (`528`), số ngày (`53` ngày VN / `52` ngày UTC) với Milestone 1 (**PASS**)
- [x] `hour_histogram_vn` (UTC+7) xác nhận xe buýt bắt đầu chạy ~04:00–05:00 và thưa vào ban đêm (**PASS**)
- [x] Đầy đủ toàn bộ metric yêu cầu trong `PLAN.md` S1.1 + `results/01_shard_time_ranges.csv` (**PASS**)
- [x] `_meta.git_sha` sạch (`f2b80dd`), không fabricated numbers, không sửa `cleaning.py` (**PASS**)

---

## Đề xuất mở cho REVIEW #2 (trước khi sang S1.2 & S2.1)

1. **Outage ngày `22/04` (17h–21h), `24/04` (13h–21h), `30/04` (09h–16h):** Ở Phase 4–6 (đánh giá anomaly & forecast), đề xuất gắn cờ `data_outage_hour` trong Silver/Gold để tách biệt ngày sự kiện sạch (`18/04`, `25/04`, `27/04`) khỏi khung giờ bị outage (`22/04`, `24/04`, `30/04`).
2. **Xung đột payload trên 29.95% nhóm trùng lặp `(vehicle, datetime)`:** Ở S2.1, đề xuất quy tắc tie-break deterministic: ưu tiên dòng có tọa độ trong bbox TP.HCM → có `speed` không null → có `ignition = True` → `shard_id` mới nhất.
3. Sẵn sàng sang **S1.2** (GTFS/OSM road network) và **S2.1** (`cleaning.py` + `02_etl.py`) ngay sau khi được duyệt **REVIEW #2**.
