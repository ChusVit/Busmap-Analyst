# Phase 4 Report — RQ1 Congestion Estimation, Indirect Validation & Cell Naming

**Phạm vi:** S4.1b/S4.1c (`pipelines/batch/05_rq1_estimation.py`), S4.2 (kiểm chứng gián tiếp), S4.3 (`pipelines/enrichment/geocode_top_cells.py`).  
**Nguồn số liệu duy nhất:** `results/rq1/time_of_day_profile.json`, `results/rq1/sensitivity_threshold.json`, `results/rq1/dwell_filter_effect.json`, `results/rq1/validation_s42.json`, `results/rq1/congestion_by_cell.csv`, `results/rq1/top20_congested_cells.csv`, `results/rq1/top20_congested_cells_primary_ff.csv`, `results/cell_names.csv`, `results/02_speed_validation.json` (tất cả JSON sinh từ commit `ab7dd0c`, `config_hash = 7634969d4674`, bao gồm mọi hiệu số `delta_*`).

---

## 1. Phạm vi phân tích & Loại trừ ô bến/bãi (`is_terminal_cell`)

Theo `config/project.yaml`, miền dữ liệu chính của RQ1 gồm các cell-slot 15 phút thỏa mãn đồng thời:
- Có baseline `v_ff` từ Phase 3 (`1,934` ô) và **không phải ô bến/bãi** (`is_terminal_cell = false`);
- `total_dist_m >= 150` m (`thresholds.min_cell_slot_dist_m`);
- `NOT is_outage_slot` (loại 232 slot mất tín hiệu) và `NOT is_parade_window` (loại các khung cấm đường diễu binh khỏi profile điển hình).

**Định nghĩa `is_terminal_cell` (tính từ `data/lake/segments/`, mọi ngày, `NOT is_outage_slot`):**
- Ô có tỷ trọng thời gian `dwell + layover` trên tổng thời gian segment hợp lệ `> 0.5` (`thresholds.terminal_cell_dwell_share`).
- Trong `1,934` ô có `v_ff`, có **`101` ô bị gắn cờ `is_terminal_cell = true`** và **`1,833` ô non-terminal** được giữ cho số liệu chính (`results/rq1/sensitivity_threshold.json`).

**Kiểm tra biên cực trị (`sanity_bounds`, `results/rq1/sensitivity_threshold.json`):**

| Đại lượng | Toàn bộ 1,934 ô có `v_ff` (min – max) | 1,833 ô non-terminal (min – max) |
|---|---|---|
| `v_ff_kmh` | `2.225` – `68.973` km/h | `7.606` – `68.973` km/h |
| `dwell_layover_share` | `0.0000` – `0.9912` | `0.0000` – `0.4942` |

Sau khi loại `101` ô terminal, còn lại đúng **4 ô non-terminal có `v_ff < 10 km/h`** (`results/rq1/sensitivity_threshold.json`):

| `cell_id` | `v_ff_kmh` | `dwell_layover_share` | `bus_km` (tổng non-outage) |
|---|---:|---:|---:|
| `hcmc_166_136` | `7.606` | `0.0763` | `1,277.92` |
| `hcmc_98_157` | `9.668` | `0.0001` | `568.06` |
| `hcmc_249_53` | `9.697` | `0.0047` | `1,701.25` |
| `hcmc_126_150` | `9.719` | `0.0034` | `1,646.97` |

Việc loại `101` ô terminal cũng loại bỏ hoàn toàn dị thường tốc độ đêm khuya (trước khi loại có tốc độ 6–9 km/h ở 0–1h; sau khi loại, `hour_vn = 0` đạt `36.915 km/h` và `hour_vn = 1` đạt `36.744 km/h` trong `results/rq1/time_of_day_profile.json`). Tuy nhiên vì lưu lượng ban đêm rất nhỏ (`192` và `114` cell-slot), phân tích RQ1 tập trung vào giờ phục vụ (`5–22h`) và ban ngày (`7–18h`).

---

## 2. Kết quả chính RQ1 — Tốc độ và tỷ lệ ùn tắc điển hình

### 2.1 Tổng hợp ban ngày (7–18h) theo loại ngày

Nguồn: `results/rq1/time_of_day_profile.json` (1,833 ô non-terminal, `total_dist_m >= 150 m`, `NOT outage`, `NOT parade_window`). Lưu ý phân biệt **tốc độ toàn mạng** (`network_v_sm_kmh = Σdist/Σdt`) với **trung vị cell-slot** (`median_cell_v_sm_kmh`, không trọng số).

| Loại ngày (7–18h) | `n_cell_slots` | `bus_km` | `network_v_sm_kmh` | `median_cell_v_sm_kmh` | `median_r` | `% r < 0.6` (slots) | `% r < 0.6` (bus-km) | `% r < 0.4` (slots) | `% r < 0.4` (bus-km) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Ngày thường (`weekday`) | `1,999,750` | `1,565,608.90` | `18.2017` | `21.872` | `0.7665` | `22.4590%` | `20.3319%` | `5.8457%` | `4.5851%` |
| Cuối tuần (`weekend`) | `720,233` | `562,035.47` | `19.4546` | `22.816` | `0.7975` | `16.5942%` | `13.8599%` | `3.7663%` | `2.7405%` |
| Ngày lễ (`holiday`) | `313,880` | `232,916.86` | `21.1053` | `24.168` | `0.8431` | `10.3403%` | `7.6236%` | `1.6854%` | `0.9963%` |

- Tốc độ toàn mạng ban ngày tăng đều từ ngày thường (`18.2017 km/h`) → cuối tuần (`19.4546 km/h`, `+1.2529 km/h`) → ngày lễ (`21.1053 km/h`, `+2.9036 km/h`).
- Tỷ lệ ùn tắc (`r < 0.6`) theo `bus-km` luôn thấp hơn theo `cell-slot` (ngày thường: `20.3319%` vs `22.4590%`).

### 2.2 Diễn biến theo giờ ngày thường (5–22h) — Cao nguyên sáng 7–11h & Đáy chiều 17h

Nguồn: `results/rq1/time_of_day_profile.json` (`by_day_group_and_hour.weekday`).

| Giờ (ICT) | `n_cell_slots` | `bus_km` | `network_v_sm_kmh` | `median_r` | `% r < 0.6` (slots) | `% r < 0.6` (bus-km) | `% r < 0.4` (bus-km) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 05 | `167,430` | `130,574.33` | `23.469` | `0.8952` | `6.9283%` | `4.3498%` | `0.6390%` |
| 06 | `169,354` | `135,383.12` | `19.949` | `0.7927` | `16.3498%` | `12.3403%` | `1.9065%` |
| 07 | `175,717` | `145,836.95` | `18.012` | `0.7453` | `25.3368%` | `22.2046%` | `4.8745%` |
| 08 | `177,274` | `142,003.36` | `18.366` | `0.7734` | `21.9869%` | `19.8687%` | `4.3043%` |
| 09 | `177,516` | `136,652.09` | `18.134` | `0.7657` | `23.0616%` | `21.3371%` | `4.5977%` |
| 10 | `173,498` | `135,875.66` | `18.239` | `0.7744` | `21.8919%` | `19.9147%` | `4.5397%` |
| 11 | `169,252` | `137,871.02` | `18.543` | `0.7757` | `21.6175%` | `18.9521%` | `4.0209%` |
| 12 | `161,743` | `128,874.33` | `19.517` | `0.7995` | `17.0641%` | `14.5166%` | `2.5969%` |
| 13 | `166,632` | `122,586.49` | `19.864` | `0.8097` | `15.6537%` | `13.2047%` | `2.3193%` |
| 14 | `165,576` | `119,648.27` | `19.107` | `0.7968` | `18.0316%` | `16.1250%` | `3.2782%` |
| 15 | `165,568` | `125,716.02` | `18.651` | `0.7779` | `19.9018%` | `17.8253%` | `3.6287%` |
| 16 | `160,495` | `127,836.56` | `17.539` | `0.7323` | `26.4581%` | `24.1469%` | `5.2995%` |
| 17 | `157,442` | `125,934.18` | `16.152` | `0.6993` | `32.9842%` | `30.6938%` | `8.9834%` |
| 18 | `149,037` | `116,773.97` | `16.916` | `0.7329` | `26.3237%` | `25.0530%` | `6.6850%` |
| 19 | `149,097` | `116,121.56` | `19.173` | `0.7873` | `17.6952%` | `15.9135%` | `3.5821%` |
| 20 | `113,997` | `76,641.12` | `21.515` | `0.8459` | `12.0547%` | `10.0890%` | `2.1939%` |
| 21 | `62,169` | `33,460.75` | `23.573` | `0.8928` | `8.9723%` | `7.3740%` | `1.5457%` |
| 22 | `21,994` | `10,784.68` | `24.037` | `0.9284` | `6.6382%` | `6.0833%` | `1.5717%` |

- **Buổi sáng là cao nguyên 7–11h** (`18.012` – `18.543 km/h`, tỷ lệ `r < 0.6` dao động `18.95%` – `22.20%` bus-km), **không phải một đỉnh sáng đơn lẻ rõ nét tại 7h**: giờ `7h` chỉ thấp hơn giờ đứng thứ hai (`9h`, `18.134 km/h`) đúng `0.122 km/h`.
- **Buổi chiều có đáy rõ và vững tại 17h** (`16.152 km/h`, `30.6938%` bus-km `r < 0.6`, `8.9834%` bus-km `r < 0.4`), thấp hơn giờ đứng thứ hai (`18h`, `16.916 km/h`) tới `0.764 km/h`.

---

## 3. Phân tích độ nhạy (5 trục bắt buộc)

Nguồn: `results/rq1/sensitivity_threshold.json` (miền cơ sở: ngày thường ban ngày `7–18h`, `NOT outage`, `NOT parade_window`; trục 1–4 trên `1,833` ô non-terminal, trục 5 so sánh có/không có `101` ô terminal).

### Trục 1 — Ngưỡng `r` (`0.50` / `0.60` / `0.70`, `n = 1,999,750` cell-slots, `1,565,608.90` bus-km)
| Ngưỡng `r` | `% slots < ngưỡng` | `% bus-km < ngưỡng` |
|---|---:|---:|
| `r < 0.40` (severe) | `5.8457%` | `4.5851%` |
| `r < 0.50` | `12.0738%` | `10.1790%` |
| `r < 0.60` (chính) | `22.4590%` | `20.3319%` |
| `r < 0.70` | `37.6318%` | `36.1276%` |

### Trục 2–5 — Lọc slot mỏng, luồng aux, độ tin cậy `n_buses`, và ô terminal
| Trục độ nhạy | Biến thể | `n_cell_slots` | `bus_km` | `network_v_sm_kmh` | `% r < 0.6` (slots) | `% r < 0.6` (bus-km) | `% r < 0.4` (slots) | `% r < 0.4` (bus-km) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Trục 2: Slot mỏng** | `dist >= 0 m` | `2,157,214` | `1,580,680.13` | `18.1425` | `24.0251%` | `20.5030%` | `7.2882%` | `4.7258%` |
| | `dist >= 150 m` (chính) | `1,999,750` | `1,565,608.90` | `18.2017` | `22.4590%` | `20.3319%` | `5.8457%` | `4.5851%` |
| **Trục 3: Luồng aux** | Có `aux_stream_vd` (chính) | `1,999,750` | `1,565,608.90` | `18.2017` | `22.4590%` | `20.3319%` | `5.8457%` | `4.5851%` |
| | Bỏ `aux_stream_vd` | `1,749,693` | `1,343,065.14` | `18.2348` | `22.6272%` | `20.7576%` | `5.9120%` | `4.7233%` |
| **Trục 4: Confidence** | Mọi `n_buses >= 1` (chính) | `1,999,750` | `1,565,608.90` | `18.2017` | `22.4590%` | `20.3319%` | `5.8457%` | `4.5851%` |
| | Chỉ `n_buses >= 2` | `1,622,803` | `1,455,148.07` | `17.9904` | `22.8156%` | `20.4427%` | `5.8734%` | `4.5616%` |
| **Trục 5: Ô terminal** | Có `101` ô terminal | `2,108,871` | `1,684,629.96` | `17.4251` | `22.3891%` | `19.9717%` | `5.8909%` | `4.5039%` |
| | Bỏ `101` ô terminal (chính) | `1,999,750` | `1,565,608.90` | `18.2017` | `22.4590%` | `20.3319%` | `5.8457%` | `4.5851%` |

**Nhận xét trung thực về từng trục:**
- **Trục 2 (`0 m` vs `150 m`):** lọc `>= 150 m` làm `% r < 0.4` theo slot giảm rõ (`7.2882%` → `5.8457%`, `delta = -1.4425` điểm %), trong khi theo `bus-km` hầu như ổn định (`4.7258%` → `4.5851%`, `delta = -0.1407` điểm %). Như đã chứng minh ở `results/03_method_evidence.json`, slot `< 150 m` thiên chậm hơn trên cùng ô và khung giờ (median tỷ số `0.8617`, `r < 0.4` là `26.86%`).
- **Trục 3 (luồng aux):** loại toàn bộ cell-slot có segment từ xe-ngày `is_aux_stream_vd` chỉ làm đổi `network_v_sm_kmh` `+0.0331 km/h` và `% r < 0.6` bus-km `+0.4257` điểm % (`deltas_without_aux_minus_with_aux`) → kết quả RQ1 bền vững sau làm sạch R1/R2.
- **Trục 4 (`n_buses >= 2`):** giữ `92.9445%` bus-km (`retained_bus_km_pct`), `network_v_sm_kmh` giảm nhẹ `-0.2113 km/h` (`18.2017` → `17.9904`) và `% r < 0.6` bus-km tăng `+0.1108` điểm % (`deltas_ge2_minus_all`). Giả thuyết (CHƯA KIỂM trực tiếp): ô có `>= 2` xe tập trung nhiều hơn ở trục trung tâm đông tuyến hơn vùng ven.
- **Trục 5 (ô terminal):** loại `101` ô terminal (`removed_bus_km_pct = 7.0651%`) làm `network_v_sm_kmh` tăng `+0.7766 km/h` (`17.4251` → `18.2017`), trong khi tỷ lệ `% r < 0.6` theo slot chỉ đổi `+0.0699` điểm % (`22.3891%` → `22.4590%`) và theo bus-km đổi `+0.3602` điểm % (`19.9717%` → `20.3319%`, `deltas_without_term_minus_with_term`).

---

## 4. Tác động lọc Dwell & Layover (`dwell_filter_effect.json`)

Nguồn: `results/rq1/dwell_filter_effect.json` (tính trên `88,805,467` segment hợp lệ `NOT is_outage_slot` từ `data/lake/segments/`).

| Bước lọc | `n_segments` | `space_mean_kmh` | `mean_v_seg_kmh` | `p25` | `p50` | `p75` | `p95` | `% < 5 km/h` | `% < 10 km/h` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Trước lọc (mọi segment hợp lệ) | `88,805,467` | `10.1643` | `10.5841` | `0.000` | `2.712` | `20.451` | `35.804` | `52.9737%` | `59.5733%` |
| Sau bỏ `is_dwell_seg` | `63,453,282` | `14.7241` | `14.5031` | `0.160` | `12.941` | `24.620` | `38.229` | `35.9155%` | `44.4324%` |
| Sau bỏ `is_dwell_seg` & `is_layover` (moving) | `51,101,244` | `18.3789` | `18.0030` | `7.238` | `17.839` | `26.825` | `39.791` | `20.4252%` | `31.0007%` |

---

## 5. Kiểm chứng gián tiếp RQ1 (S4.2)

Vì dataset không có ground-truth tốc độ từ cảm biến đường bộ, RQ1 được kiểm chứng gián tiếp qua 3 tiêu chí (`results/rq1/validation_s42.json`):

1. **(a) Đồng nhất nội tại (`results/02_speed_validation.json`) — PASS:**
   - Pearson `r` giữa `v_seg` và tốc độ GPS báo cáo trên moving segments: `r = 0.9452` (toàn bộ moving), `r = 0.9298` (`reported > 0`), `r = 0.9504` (`non-outage, non-aux`); sai lệch hệ thống `bias = +0.8492 km/h`.
2. **(b) Hợp lý theo thời gian & độ vững theo ngày — PASS:**
   - **Sáng (`5–11h`):** tổng hợp thấp nhất tại `7h` (`18.012 km/h`), đứng thứ hai là `9h` (`18.134 km/h`), **margin = `0.122 km/h`**. Xét độc lập từng ngày thường đủ 7 giờ sáng (`n = 30` ngày): `7h` chậm nhất `18/30` ngày, `9h` `5/30`, `10h` `5/30`, `8h` `1/30`, `11h` `1/30` → khẳng định đặc trưng **cao nguyên sáng 7–11h**.
   - **Chiều (`14–21h`):** tổng hợp thấp nhất tại `17h` (`16.152 km/h`), đứng thứ hai là `18h` (`16.916 km/h`), **margin = `0.764 km/h`**. Xét độc lập từng ngày thường đủ 8 giờ chiều (`n = 29` ngày): `17h` chậm nhất `28/29` ngày (`96.6%`), `18h` `1/29` ngày → **đáy chiều 17h rất vững**.
   - **Ngày lễ vs ngày thường (7–18h):** `21.1053 km/h > 18.2017 km/h` (`PASS`).
3. **(c) Kiểm chứng sự kiện cấm đường diễu binh trong polygon Quận 1 (`42` ô có `v_ff`):**
   - Lưu ý phương pháp: **`event_v_sm_kmh` của các xe còn sót lại trong vùng cấm KHÔNG phải tốc độ giao thông chung** (có thể là xe di chuyển chậm quanh bến/rìa vùng cấm). Chỉ dùng mức sụt giảm `cell_slots` và `bus_km` so với trung bình các ngày control cùng thứ (đã loại slot outage đồng bộ ở cả event và control):

| Ngày cấm đường (đã xác minh S1.1) | Số ngày control cùng thứ | `event_cell_slots` vs `ctrl_avg` | Giảm `cell_slots` | `event_bus_km` vs `ctrl_avg` | Giảm `bus_km` |
|---|---:|---:|---:|---:|---:|
| `2025-04-18` (Hợp luyện 1) | `5` | `132` vs `585.40` | `-77.45%` | `41.41` vs `490.14` | `-91.55%` |
| `2025-04-25` (Sơ duyệt) | `5` | `191` vs `992.60` | `-80.76%` | `94.90` vs `967.04` | `-90.19%` |
| `2025-04-27` (Tổng duyệt) | `6` | `357` vs `1,119.00` | `-68.10%` | `275.29` vs `1,267.50` | `-78.28%` |
| `2025-04-30` (Lễ chính thức) | `6` | `25` vs `469.33` | `-94.67%` | `3.98` vs `461.54` | `-99.14%` |

---

## 6. Top-20 ô ùn tắc giờ cao điểm (S4.1b/c + S4.3)

Tiêu chí `rank_eligible` (`config/project.yaml`): `n_peak_slots >= 50`, `peak_bus_km >= 20`, `is_terminal_cell = false` (tính trên ngày thường giờ cao điểm `7–9h` & `17–19h`, `NOT outage`, `NOT parade`). Trong `1,909` ô có dữ liệu giờ cao điểm trong `results/rq1/congestion_by_cell.csv`, có **`1,602` ô `rank_eligible = true`**. Tên đường cho top-50 ô `rank_eligible` được gắn qua OSM Nominatim (`results/cell_names.csv`, `50/50 ok`).

**Độ vững theo nguồn `v_ff` (`top20_primary_ff_comparison` trong `results/rq1/sensitivity_threshold.json`):**
- Trong top-20 toàn bộ (`top20_congested_cells.csv`), có `2/20` ô (`10.0%`) dùng `fallback_hours` (hạng 1 `hcmc_169_148` và hạng 3 `hcmc_168_146`), cao hơn tỷ lệ `34/1,602` (`2.12%`) trên toàn bộ tập `rank_eligible`.
- Bản xếp hạng chỉ dùng ô `ff_source = free_flow_hours` được xuất riêng tại `results/rq1/top20_congested_cells_primary_ff.csv`; hai danh sách trùng `18/20` ô (**Jaccard = `0.8182`**).

| Hạng | `cell_id` | Tên đường / khu vực (OSM Nominatim) | `ff_source` | `n` (peak slots) | `peak_bus_km` | `v_ff` (km/h) | `peak_v_sm` (km/h) | `% r < 0.6` (bus-km) | `% r < 0.4` (bus-km) |
|---:|---|---|---|---:|---:|---:|---:|---:|---:|
| 1 | `hcmc_169_148` | Mai Chí Thọ, P. An Khánh | `fallback_hours` | `112` | `151.37` | `50.886` | `8.611` | `99.4696%` | `99.1357%` |
| 2 | `hcmc_175_139` | P. Tân Định | `free_flow_hours` | `384` | `221.14` | `23.640` | `6.507` | `97.5937%` | `65.1969%` |
| 3 | `hcmc_168_146` | Mai Chí Thọ, P. An Khánh | `fallback_hours` | `124` | `125.78` | `42.544` | `13.051` | `96.2208%` | `69.0713%` |
| 4 | `hcmc_171_140` | Đường Nguyễn Du, P. Sài Gòn | `free_flow_hours` | `361` | `143.54` | `21.123` | `6.519` | `94.8019%` | `68.3762%` |
| 5 | `hcmc_189_168` | Hẻm 16/3 Đỗ Xuân Hợp, P. Phước Long | `free_flow_hours` | `179` | `39.68` | `24.989` | `8.322` | `94.7565%` | `65.7273%` |
| 6 | `hcmc_183_138` | Hồ Xuân Hương, P. Bình Thạnh | `free_flow_hours` | `442` | `221.60` | `24.429` | `8.663` | `94.3389%` | `56.5458%` |
| 7 | `hcmc_166_139` | Hẻm 319 Nguyễn Công Trứ, P. Bến Thành | `free_flow_hours` | `222` | `184.31` | `28.481` | `10.000` | `94.1657%` | `44.9095%` |
| 8 | `hcmc_176_139` | Hẻm 12 Phan Kế Bính, P. Tân Định | `free_flow_hours` | `491` | `499.22` | `28.895` | `12.230` | `94.0173%` | `33.1090%` |
| 9 | `hcmc_176_160` | Nút giao An Phú, Mai Chí Thọ, P. Bình Trưng | `free_flow_hours` | `495` | `442.65` | `23.047` | `7.017` | `93.9645%` | `70.4129%` |
| 10 | `hcmc_172_140` | Đường Lê Duẩn, P. Sài Gòn | `free_flow_hours` | `392` | `267.14` | `28.139` | `7.552` | `92.4687%` | `70.5738%` |
| 11 | `hcmc_173_141` | Đường Tôn Đức Thắng, P. Sài Gòn | `free_flow_hours` | `358` | `157.59` | `29.078` | `8.445` | `92.3416%` | `71.3988%` |
| 12 | `hcmc_174_139` | Hẻm 18Bis Nguyễn Thị Minh Khai, P. Sài Gòn | `free_flow_hours` | `278` | `68.00` | `28.304` | `9.576` | `92.2019%` | `65.4980%` |
| 13 | `hcmc_166_132` | Hẻm 585 Nguyễn Đình Chiểu, P. Bàn Cờ | `free_flow_hours` | `499` | `968.16` | `25.281` | `11.776` | `92.0102%` | `12.8536%` |
| 14 | `hcmc_162_134` | P. Cầu Ông Lãnh | `free_flow_hours` | `499` | `461.42` | `22.413` | `9.169` | `91.5914%` | `36.8201%` |
| 15 | `hcmc_174_142` | Đường Nguyễn Bỉnh Khiêm, P. Sài Gòn | `free_flow_hours` | `317` | `143.90` | `32.496` | `6.777` | `89.5996%` | `73.3768%` |
| 16 | `hcmc_158_140` | Nguyễn Hữu Thọ, P. Tân Hưng | `free_flow_hours` | `498` | `640.59` | `29.280` | `11.394` | `89.0509%` | `44.9802%` |
| 17 | `hcmc_181_143` | Hẻm 76 Bạch Đằng, P. Bình Thạnh | `free_flow_hours` | `498` | `691.25` | `15.861` | `6.245` | `88.6022%` | `46.9649%` |
| 18 | `hcmc_171_141` | Đường Thi Sách, P. Sài Gòn | `free_flow_hours` | `373` | `177.33` | `20.742` | `6.842` | `88.5075%` | `55.5713%` |
| 19 | `hcmc_173_137` | Hẻm 206 Đường Pasteur, P. Xuân Hòa | `free_flow_hours` | `397` | `526.54` | `23.979` | `8.415` | `88.3138%` | `49.4471%` |
| 20 | `hcmc_175_137` | Đường Võ Thị Sáu, P. Tân Định | `free_flow_hours` | `406` | `147.45` | `29.937` | `7.545` | `87.6600%` | `67.3654%` |

*(Ghi chú: (1) tên đường được reverse-geocode từ tâm ô lưới `~275 m × 275 m`, nên một số ô trên trục lớn có tâm rơi vào hẻm lân cận; (2) tên phường lấy từ OSM Nominatim hiện tại sau sáp nhập đơn vị hành chính, khác với địa giới hành chính tại thời điểm thu thập dữ liệu `03–05/2025`.)*
