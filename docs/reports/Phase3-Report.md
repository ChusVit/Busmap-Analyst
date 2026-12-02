# Phase 3 Report — Cell × 15-min Aggregation, Train-Only Baselines & Coverage (S3.1–S3.3)

> **Provenance:** Mọi con số trong báo cáo này được chép trực tiếp từ:
> - `results/03_cell_slot_summary.json` (`_meta.git_sha = 6d50120`, `runtime_s = 23.77`)
> - `results/04_baselines_summary.json` (`_meta.git_sha = 9c22d6e`, `config_hash = a319f051131a`, `runtime_s = 17.33`)
> - `results/03_coverage.json` (`_meta.git_sha = a453432`, `config_hash = a319f051131a`, `runtime_s = 70.84`)
> - `results/03_method_evidence.json` (`_meta.git_sha = 00a6788`, `config_hash = a319f051131a`, `runtime_s = 42.29`)

---

## 1. S3.1 — Bảng tổng hợp `cell × 15-min` (`data/lake/cell_slot/`)

- **Đầu vào:** `51,524,891` segment moving (`~is_dwell_seg & ~is_layover`) từ `data/lake/segments/`.
- **Đầu ra:** `5,251,362` dòng `(cell_id, date_vn, slot_15m)` trên `4,789` ô phân biệt và `53` ngày VN (`0.1264 GB` Snappy Parquet).
- **Tốc độ space-mean toàn mạng (`Σdist / Σdt`):** **`18.3823 km/h`** (khớp S2.2).
  *(Lưu ý: trung bình không trọng số theo cell-slot là `23.9627 km/h`, `p50 = 22.833 km/h`, bị các ô ngoại thành ít xe kéo lên; tốc độ toàn thành phố dùng `Σdist / Σdt = 18.3823 km/h`.)*
- **Outage & Aux:** `63,523` cell-slot (`1.2096%`) thuộc `is_outage_slot`; `589,592` cell-slot (`11.2274%`) có chứa segment thuộc `is_aux_stream_vd`.

---

## 2. S3.2b — Free-Flow (`v_ff`) & Historical Profile (CHỈ trên tập TRAIN)

### 2.1 Chống leakage & Ngưỡng độ tin cậy theo quãng đường
- **Chống leakage:** lọc partition `date_vn <= 2025-04-13` ngay khi đọc và `assert max(date_vn) <= train_end` (`train_days_used = 25`: `2025-03-20..2025-04-13`, `rows_in = 2,606,547`). Unit test `tests/test_baselines.py` xác nhận chặn ngày `2025-04-14` (`13/13 PASSED`).
- **Định nghĩa `v_ff(cell)`:** P85 của `v_sm` cell-slot (cùng mức tổng hợp với tử số `v_sm` trong `r = v_sm / v_ff`) trên tập train, `weekday`, `hour_vn ∈ [5, 6]`, `NOT is_outage_slot`, và **`total_dist_m >= 150 m`** (ngưỡng quãng đường không phụ thuộc tốc độ; thay cho ngưỡng `total_dt_sec >= 60 s` vốn ưu tiên slot chậm). Ô có `< 20` cell-slot chuyển sang fallback (`hour_vn ∈ [5, 6, 21, 22]`, mọi `day_type`); vẫn thiếu thì để `null` (`ff_source = "none"`), **không** điền median toàn thành phố.

### 2.2 Kết quả `v_ff` & Historical Profile (`min_cell_slot_dist_m = 150 m`)

- **Số ô có `v_ff`:** **`1,934` ô** trong tổng `4,097` ô train (Milestone 1: `1,894` ô):
  - `free_flow_hours`: `1,764` ô (`p50 = 29.863 km/h`)
  - `fallback_hours`: `170` ô (`p50 = 36.814 km/h`)
  - `none`: `2,163` ô
- **Phân phối `v_ff` (`1,934` ô):** `p5 = 17.445`, `p25 = 24.336`, **`p50 = 30.298`**, `p75 = 37.709`, `p95 = 50.309`, `mean = 31.523 km/h`.
- **Độ phủ ban ngày có trọng số (`hour_vn ∈ [7, 18]`, mọi ngày, `NOT is_outage_slot`):**
  - Trên toàn bộ cell-slot ban ngày: **`99.3080%` bus-km** (`2,613,434.82 / 2,631,645.87 bus-km`) và **`96.8759%` cell-slot** (`3,514,987 / 3,628,339`).
  - Trên cell-slot `≥ 150 m`: **`99.5146%` bus-km** và **`98.7830%` cell-slot**.
- **Historical profile `(cell_id, day_type, slot_15m)` (`min_profile_days = 3`):** `301,127 / 381,226` nhóm hợp lệ (`80,099` nhóm `< 3` ngày gán `null`), phủ `2,261` ô (`p5 = 10.431`, `p50 = 23.153`, `p95 = 42.773 km/h`).

### 2.3 Độ nhạy theo `min_cell_slot_dist_m ∈ {0, 150, 250}` và Tác động của Slot mỏng (`< 150 m`)

| Ngưỡng `total_dist_m` | Số ô có `v_ff` | `v_ff p50` (km/h) | `v_ff p50` trên cùng `1,780` ô (km/h) | Ban ngày `r < 0.4` (weekday, train, non-outage) | Ban ngày `r < 0.6` (weekday, train, non-outage) |
|---:|---:|---:|---:|---:|---:|
| `0 m` | 2,063 | 30.193 | 29.974 | **7.5943%** | 24.3303% |
| `150 m` | 1,934 | 30.298 | **30.000** (tỷ số median = `1.0000`) | **5.9681%** | 22.6513% |
| `250 m` | 1,780 | 29.958 | 29.958 (tỷ số median = `1.0000`) | **5.2714%** | 21.5829% |

- **Lưu ý quan trọng về tác động của lọc `≥ 150 m`:**
  - Trên cùng `1,780` ô, `v_ff` gần như bất biến giữa `0 m`, `150 m` và `250 m` (`tỷ số median = 1.0000`).
  - Tuy nhiên, lọc `≥ 150 m` làm tỷ lệ cell-slot ban ngày có `r < 0.4` giảm từ **`7.5943%` (`~7.6%`) xuống `5.9681%` (`~6.0%`)** (và tiếp tục xuống `5.2714%` ở `250 m`).
  - **Lý do đã đo được (`results/03_method_evidence.json` [`data.thin_slot_bias`]):** các slot mỏng (`< 150 m`) thiên chậm, không chỉ nhiễu — so cặp trong cùng ô và cùng khung giờ (`n = 27,124` cặp), tỷ số trung vị `v(mỏng) / v(dày) = 0.8617` (chậm hơn **`13.83%`**), và tỷ lệ `r < 0.4` ở slot mỏng là **`26.7629%`** so với **`5.9681%`** ở slot `≥ 150 m` (đuôi nhanh `r > 1.2` là `2.4317%` so với `1.4089%`).
  - **Giả thuyết (CHƯA KIỂM trực tiếp):** slot mỏng chỉ chứa trung bình `2.139` segment (`27.56 s`, từ `results/03_method_evidence.json`), có thể thường rơi vào lúc xe vào hoặc rời điểm dừng. Vì tác động này có hệ thống, S4.1 báo cáo thêm độ nhạy `0 m` so với `150 m`.

---

## 3. S3.3b — Độ phủ & Độ nhiễu theo kích thước cửa sổ `5 / 15 / 30` phút

Đầu vào: `51,101,244` segment moving, `NOT is_outage_slot`.

| Cửa sổ | **(i)** `≥ 2` xe / quan sát *(mọi ô, mọi giờ 00–24h, 53 ngày, non-outage)* | **(i')** `≥ 2` xe / quan sát *(cùng miền với ii: `1,934` ô có `v_ff`, `05–22h`, `51` ngày đủ, non-outage)* | **(ii)** `≥ 2` xe / toàn lưới *(cùng miền: `1,934` ô có `v_ff` × cửa sổ `05–22h`, `51` ngày đủ, non-outage)* | Trọng số `bus-km` `≥ 2` xe *(mọi ô, mọi giờ, 53 ngày, moving & non-outage)* | Nhiễu `median \|Δv_sm\|` *(cặp liền kề, cả hai `≥ 150 m`)* |
|---:|---:|---:|---:|---:|---:|
| **5 phút** | 38.3740% | **39.6342%** | 19.1862% | 61.3752% | 4.6982 km/h (`std = 8.6447`) |
| **15 phút** | 71.0957% | **74.6405%** | 54.8129% | **90.2511%** | **3.4265 km/h** (`std = 6.6149`) |
| **30 phút** | 82.3360% | **87.3693%** | 70.8183% | 96.5930% | 2.8279 km/h (`std = 5.7535`) |

- **Đối chiếu Milestone 1 (`24%` cho 5 phút, `64%` cho 15 phút):** mẫu số của Milestone: **không rõ**.
- **Cơ sở chọn cửa sổ 15 phút:** tỷ trọng `bus-km` có `≥ 2` xe tăng mạnh từ `61.38%` (5 phút) lên **`90.25%`** (15 phút), đồng thời nhiễu giữa hai cửa sổ liền kề giảm từ `4.70` xuống **`3.43 km/h`**, trong khi vẫn giữ độ phân giải thời gian gấp đôi cửa sổ 30 phút (vốn chỉ tăng thêm `+6.34` điểm % `bus-km`). Không sử dụng "responsiveness score".
