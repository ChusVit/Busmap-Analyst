# Short-Term Traffic Congestion Estimation and Forecasting in Ho Chi Minh City Using Bus GPS Trajectories

**Học phần:** CO5135 — Big Data (Trường Đại học Bách Khoa — ĐHQG TP.HCM)  
**Giảng viên hướng dẫn:** `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]`  
**Ngôn ngữ báo cáo:** `[NGÔN NGỮ — CẦN NHÓM CHỐT: Tiếng Việt hoặc Tiếng Anh]`  
**Phân công nhóm:** `[PHÂN CÔNG — CẦN NHÓM BỔ SUNG]`  

> *Ghi chú tính tái lập:* Toàn bộ bảng số liệu và hình vẽ trong báo cáo được sinh tự động từ thư mục `results/` và `config/project.yaml` bằng `scripts/build_report_assets.py` và `scripts/build_final_report.py`. Không có số liệu phân tích nào được gõ tay ngoài nguồn JSON.

---

## 1. Abstract

Đề tài xây dựng nền tảng xử lý dữ liệu lớn theo kiến trúc Lambda (Apache Spark Batch, Apache Kafka, Spark Structured Streaming, PostgreSQL, FastAPI và MapLibre) khai thác quỹ đạo GPS của `528` xe buýt tại TP.HCM trong `53` ngày lịch Việt Nam (`51` ngày đủ, từ `2025-03-20 07:00:00` đến `2025-05-11 06:59:59`, tổng `103,022,631` bản ghi staging, `93,047,506` bản ghi sạch sau làm sạch ETL).

Kết quả thực nghiệm trên dữ liệu thật cho bốn câu hỏi nghiên cứu: **(RQ1)** ban ngày ngày thường đạt tốc độ trung bình không gian `18.2017` km/h (`07h`: `18.01` km/h; `17h`: `16.15` km/h) với `22.4590%` ô-khung giờ (`20.3319%` bus-km) ùn tắc (`r < 0.6`); **(RQ3)** tổng độ trễ xe buýt kẹp theo lượt đạt `52,664.94` bus-hours (`31.36%` giờ vận hành trên `13,309,209` lượt, ổn định cường độ trễ `Spearman(delay_per_pass) = 0.9245`); **(RQ4)** dữ liệu tự phát hiện chế độ phân luồng kéo dài `13` ngày (`2025-04-18`–`2025-04-30`) quanh Quận 1 và ước lượng DiD cho thấy tốc độ vành đai 1 km giảm mạnh ở cả 4 sự kiện (`18/04`: `-6.55` km/h, `25/04`: `-5.29` km/h, `27/04`: `-4.65` km/h, `30/04`: `-6.30` km/h); **(RQ2)** mô hình GBT (có chống rò rỉ dữ liệu LODO) đạt `MAE_r = 0.1150` (+15 phút) và `0.1165` (+30 phút), thắng Historical trên `23/23` ngày test, song baseline Historical đặt đúng slot đích vẫn vượt trội ở tập khởi phát ùn tắc (onset). Ở tầng tốc độ, hệ thống chạy ổn định `1968.98` giây wall-clock không lỗi, đạt thông lượng cực đại `34,253.8` msgs/s và mức đồng thuận Batch–Stream `Cohen's kappa = 0.7109` (`MAE_r = 0.0816`).

---

## 2. Introduction

### 2.1. Bối cảnh & Bên liên quan (Stakeholder)
Trung tâm Quản lý Giao thông Công cộng TP.HCM (**MCPT**) vận hành mạng lưới xe buýt có trang bị thiết bị giám sát hành trình GPS gửi dữ liệu định kỳ (trung vị khoảng 10 giây/ping). Quỹ đạo GPS từ đội xe buýt có thể đóng vai trò nguồn cảm biến di động (*bus-as-probe*) phục vụ giám sát tình trạng lưu thông, định lượng độ trễ vận hành xe buýt và đánh giá tác động của các sự kiện phân luồng quy mô lớn mà không cần lắp đặt thêm hạ tầng cảm biến mặt đường mới.

### 2.2. Mục tiêu & 4 Câu hỏi nghiên cứu (RQ1–RQ4)
- **RQ1 (Ước lượng tình trạng ùn tắc):** Tình trạng ùn tắc biến thiên ra sao theo giờ trong ngày, nhóm ngày (ngày thường, cuối tuần, ngày lễ) và phân bố không gian trên lưới ô TP.HCM?
- **RQ2 (Dự báo ngắn hạn +15 / +30 phút):** Các mô hình học máy (GBT, Linear Regression) cải thiện độ chính xác dự báo chỉ số tốc độ `r` ra sao so với baseline Persistence và Historical đặt đúng slot đích, kể cả trong tình huống khởi phát kẹt (onset)?
- **RQ3 (Điểm nóng độ trễ xe buýt):** Những ô lưới nào gây ra tổn thất thời gian vận hành (bus-hours delay) lớn nhất, mức độ ổn định của bảng xếp hạng theo tuần và độ nhạy theo chế độ phân luồng ra sao?
- **RQ4 (Tác động sự kiện quy mô lớn — Lễ 30/04):** Việc phân luồng và cấm đường phục vụ hợp luyện/tổng duyệt/diễu binh 30/04 ảnh hưởng thế nào đến tốc độ và lưu lượng lượt xe buýt tại vùng lõi, vành đai 1 km và phần còn lại của thành phố?

### 2.3. Đóng góp chính
1. Quy trình làm sạch quỹ đạo GPS quy mô lớn bằng PySpark xử lý đồng thời trùng lặp chính xác `(vehicle, datetime)`, luồng phụ cùng shard (`aux stream`), mất tín hiệu cục bộ (`outage`) và phân tách dwell/layover kèm 5 khối bằng chứng phương pháp luận (S3.4).
2. Bộ ước lượng RQ1/RQ3, ước lượng tác động (DiD) kèm placebo cho RQ4 và dự báo ngắn hạn chống rò rỉ (LODO) cho RQ2 với tính minh bạch provenance (`_meta` trên mọi file `results/*.json`).
3. Hệ thống Lambda hoàn chỉnh (Kafka + Spark Structured Streaming + PostgreSQL + FastAPI + MapLibre) được kiểm chứng nhất quán Batch–Stream và vận hành thử nghiệm liên tục trên 30 phút wall-clock.

---

## 3. Related Work

Các nghiên cứu tiền đề liên quan trực tiếp đến đề tài (tất cả tài liệu dưới đây đã được mở và kiểm chứng metadata/DOI qua Crossref API):

1. **Bus-as-Probe & Ước lượng thời gian hành trình:** Pu W., Lin J., Long L. (2009), *"Real-Time Estimation of Urban Street Segment Travel Time Using Buses as Speed Probes"*, *Transportation Research Record: Journal of the Transportation Research Board*, DOI: `https://doi.org/10.3141/2129-10` *(đã mở và kiểm chứng metadata qua Crossref API)*. Nghiên cứu chỉ ra khả năng dùng xe buýt làm cảm biến tốc độ đô thị nhưng nhấn mạnh thách thức tách thời gian dừng đón trả khách (dwell time) và độ thưa tần suất tuyến.
2. **Floating Car Data & Ước lượng/Dự báo ùn tắc đô thị:** Kong X. et al. (2016), *"Urban traffic congestion estimation and prediction based on floating car trajectory data"*, *Future Generation Computer Systems*, DOI: `https://doi.org/10.1016/j.future.2015.11.013` *(đã mở và kiểm chứng metadata qua Crossref API)*. Đề xuất khung ánh xạ quỹ đạo xe di động thành trạng thái ùn tắc theo không gian–thời gian.
3. **Tỷ lệ thâm nhập FCD & Tốc độ trung bình không gian:** Altintasi O., Tuydes-Yaman H., Tuncay K. (2022), *"A Method to Estimate Traffic Penetration Rates of Commercial Floating Car Data Using Speed Information"*, *Transport*, DOI: `https://doi.org/10.3846/transport.2022.17069` *(đã mở và kiểm chứng metadata qua Crossref API)*. Phân tích mối liên hệ giữa mật độ phương tiện cảm biến và độ tin cậy của tốc độ ước lượng.
4. **Dự báo thời gian hành trình bằng Gradient Boosting:** Zhang Y., Haghani A. (2015), *"A gradient boosting method to improve travel time prediction"*, *Transportation Research Part C: Emerging Technologies*, DOI: `https://doi.org/10.1016/j.trc.2015.02.019` *(đã mở và kiểm chứng metadata qua Crossref API)*. Chứng minh hiệu quả của cây tăng cường độ dốc (GBRT/GBT) trong việc mô hình hóa tương tác phi tuyến theo khung giờ và trạng thái trễ liền kề.
5. `[CẦN NHÓM BỔ SUNG — nếu nhóm muốn thêm tài liệu nghiên cứu giao thông/xe buýt cụ thể tại TP.HCM hoặc Việt Nam có DOI/URL xác thực]`.

---

## 4. Dataset & Data Quality

Tập dữ liệu GPS xe buýt TP.HCM được đưa qua bước staging Parquet và kiểm định chất lượng toàn diện ở Phase 1–2. Các hiện tượng dữ liệu xấu phát hiện từ dữ liệu thật gồm: (i) trùng lặp chính xác khóa `(vehicle, datetime)` gồm `1,712,559` bản ghi trong cùng shard (`1.6623%`) và `2,970,793` bản ghi khác shard (`2.8836%`); (ii) luồng ping phụ **cùng shard** (`aux stream`), trong đó hai bản sao đang di chuyển lệch **cả hai chiều** (trên 26/03, trong `83,683` cặp phân định được, bản sớm khớp lân cận tốt hơn `67.46%` và bản muộn tốt hơn `32.54%`); (iii) các giai đoạn mất tín hiệu toàn mạng (`outage`) được gắn cờ ở mức slot 15 phút kèm đệm biên ±1 slot; và (iv) các xe-ngày hoạt động > 50% ngoài khung tọa độ TP.HCM. Lưu ý rằng quy ước tọa độ của nguồn dữ liệu là `x = lng, y = lat` (`swapped_coords_fixed = 0`).

### Bảng 1: Tổng quan tập dữ liệu & Phễu làm sạch ETL (Phase 1–3)

> **Nguồn:** `results/00_raw_inventory.json` (`git_sha=83881eb`), `results/01_data_profile.json` (`git_sha=83fa881`), `results/02_etl_funnel.json` (`git_sha=bb00948`), `results/03_coverage.json` (`git_sha=a453432`)

- **Tổng quan dữ liệu thật:** `517` file shard, staging Parquet `1.357` GB (`103,022,631` pings); `528` xe buýt duy nhất (trung bình `455.9` xe/ngày đủ); `53` ngày lịch VN (`51` ngày đủ, từ `2025-03-20 07:00:00` đến `2025-05-11 06:59:59`).
- **Trùng lặp chính xác `(vehicle, datetime)`:** tổng `4,683,352` bản ghi (`4.5459%`), gồm `1,712,559` trùng trong cùng shard (`1.6623%`) và `2,970,793` trùng khác shard (`2.8836%`). Quy ước tọa độ nguồn là `x = lng, y = lat` (`swapped_coords_fixed = 0`).
- **Ping sạch giữ lại sau ETL:** `93,047,506` pings (`90.32%`), dung lượng Parquet sạch `1.25` GB (`53` files).
- **Độ phủ cửa sổ 15 phút (cùng miền ô `v_ff`, giờ phục vụ 05–22h, 51 ngày đủ, non-outage):** tỷ lệ `(i')` có ≥2 xe / ≥1 xe = `74.6405%`; tỷ trọng bus-km có ≥2 xe = `90.2511%`.

| Bước | Tên bước | Rows in | Rows dropped | % Dropped | Rows out |
|---:|---|---:|---:|---:|---:|
| 1 | `exact_dedup` | 103,022,631 | 4,683,352 | 4.5459% | 98,339,279 |
| 2 | `drop_absurd_coords` | 98,339,279 | 9 | 0.0000% | 98,339,270 |
| 3 | `drop_vehicle_days_outside_bbox` | 98,339,270 | 208,050 | 0.2019% | 98,131,220 |
| 4 | `filter_bbox` | 98,131,220 | 2,831 | 0.0027% | 98,128,389 |
| 5a | `drop_r1_moving_dup_fix` | 98,128,389 | 2,911,079 | 2.8257% | 95,217,310 |
| 5b | `drop_r2_near_dup` | 95,217,310 | 2,169,747 | 2.1061% | 93,047,563 |
| 6 | `filter_speed` | 93,047,563 | 57 | 0.0001% | 93,047,506 |

![Phễu làm sạch ETL](assets/fig_01_etl_funnel.png)

---

## 5. System Architecture

Hệ thống áp dụng **kiến trúc Lambda** tách biệt rõ lớp xử lý lô (chính xác, có trạng thái) và lớp tốc độ (độ trễ thấp, phi trạng thái theo xe):

- **Batch Layer (PySpark 3.5.3, JDK 17):** đọc raw JSON → `data/lake/staging` → `pings` (khử trùng toàn cục + R1/R2) → `segments` (Haversine, dwell, layover) → `cell_slot` (ô lưới vuông bước `0.0025°` ≈ 275 m, khung `15` phút) → baselines (`v_ff`, `hist_profile`) → kết quả RQ1–RQ4 (`results/*.json`, `*.csv`) và mô hình ML (`data/models/`).
- **Speed Layer (Apache Kafka 4.4.0 KRaft + Spark Structured Streaming):** `replay_producer.py` phát lại dữ liệu từ `data/lake/pings` vào Kafka; `speed_layer.py` áp dụng cùng quy tắc làm sạch và `cell_id_expr` (`pipelines/common/cleaning.py`), cửa sổ trượt `15` phút (slide `5` phút, watermark `5` phút đọc từ `config/project.yaml`), join broadcast `v_ff` phi-terminal, và upsert vào PostgreSQL 16.16 (`live_cell_state`, `cell_state_history`).
- **Serving Layer (FastAPI + React/TypeScript + MapLibre GL):** đọc live state từ PostgreSQL (lọc độ mới `<= 15` phút theo `serving.live_staleness_minutes`, tốc độ trung bình có trọng số theo ping trên ô mới), đọc cấu hình từ `/api/meta/{thresholds,grid}` và kết quả batch từ `results/` kèm `_meta.source`.

---

## 6. Methodology & Empirical Evidence (S3.4)

- **Làm sạch & Phân đoạn (S2.1–S2.2):** Khử trùng chính xác toàn cục theo `(vehicle, datetime)` với tie-break xác định; quy tắc R1 loại bỏ cả hai bản sao đang di chuyển trong cửa sổ 30 giây bị nhiễu luồng phụ cùng shard; quy tắc R2 xử lý bản sao đứng yên. Tốc độ đoạn tính theo Haversine `v_seg = dist / dt`, tách dwell (cửa mở / dừng trạm) và layover (đứng yên kéo dài tại bến).
- **Tốc độ trung bình không gian & Baseline (S3.1–S3.2):** Mỗi ô-slot 15 phút tính `v_sm = Σdist / Σdt` trên các đoạn di chuyển không dwell, không layover, không outage, và áp ngưỡng độ tin cậy `total_dist_m >= 150 m`. Tốc độ tự do `v_ff` = phân vị P85 của `v_sm` trong khung 05–06h (fallback sang giờ thấp điểm nếu thiếu mẫu), và loại các ô bến bãi (`is_terminal_cell`, tỷ trọng dwell + layover > 0.5).
- **Chỉ số ùn tắc `r` & Độ trễ theo lượt (RQ1, RQ3):** `r = v_sm / v_ff` phân 4 mức theo `config/project.yaml` (`free_flow >= 0.8`, `moderate 0.6–0.8`, `congested 0.4–0.6`, `severe < 0.4`). Độ trễ RQ3 tính ở **đơn vị lượt** (`delay_pass = max(0, Σdt − Σdist / v_ff)`) để tránh thổi phồng do kẹp sớm ở mức từng segment.
- **Ước lượng tác động (DiD) kèm placebo (RQ4):** Phát hiện chế độ phân luồng bằng dữ liệu (tỷ trọng bus-km polygon < 0.5 × median toàn kỳ), phân tách tác động thành 3 vùng (`polygon`, `ring_1km`, `rest`) và hai thành phần `tổng = hiệu ứng chế độ (a) + hiệu ứng cấm đường (b)` trên cùng khung giờ sự kiện, kèm kiểm định placebo trên các ngày cùng thứ sạch ngoài chế độ.
- **Dự báo ngắn hạn chống rò rỉ (RQ2):** Chia tập theo thời gian rời nhau (`train: 20/03–13/04`, `val: 14–17/04`, `test: 18/04–10/05`), lag/lead theo `global_slot ± k`, đặc trưng `hist_r` cho dòng train tính theo **Leave-One-Day-Out (LODO)** (kiểm chứng tự động bằng `tests/test_no_leakage.py`), ngưỡng phân loại `tau_opt` tối ưu trên tập validation.

### Bảng 7: 5 khối bằng chứng phương pháp luận (S3.4)

> **Nguồn:** `results/03_method_evidence.json` (`git_sha=ce1f437`)

| Khối bằng chứng | Chỉ số kiểm chứng chính | Giá trị đo từ `results/03_method_evidence.json` | Ý nghĩa thiết kế phương pháp |
|---|---|---|---|
| 1. Thiên lệch slot mỏng (`thin_slot_bias`) | `< 150 m` vs `>= 150 m` (`% r < 0.4`, cặp cùng ô) | `26.76%` vs `5.97%`; cặp cùng ô chậm hơn `13.83%` (`n=27,124`) | Áp ngưỡng độ tin cậy `total_dist_m >= 150 m` để tránh nhiễu slot mỏng |
| 2. Thiên lệch bộ lọc (`reliability_filter_speed_bias`) | Tỷ lệ giữ lại `< 20` vs `>= 35 km/h` (`dt >= 60s` vs `dist >= 150m`) | `dt >= 60s`: giữ `82.93%` (`<20`) nhưng chỉ `44.65%` (`>=35`); `dist >= 150m`: `87.78%` vs `92.41%` | Chọn lọc theo quãng đường (`dist >= 150 m`) thay vì thời gian (`dt >= 60 s`) |
| 3. Đồng nhất đơn vị `v_ff` (`vff_unit_consistency`) | `v_ff` từ `v_seg` vs từ `v_sm` (`% r < 0.4` ban ngày) | `v_ff_seg` = `32.378` vs `v_ff_sm` = `29.850` km/h (`% r<0.4`: `11.71%` vs `7.55%`) | Cả tử và mẫu của `r = v_sm / v_ff` phải tính cùng mức cell-slot `v_sm` |
| 4. Vị trí layover (`layover_location`) | Tổng giờ layover bật máy & tỷ trọng trong Top-50 ô bến | `49,288.37` bus-h; `92.21%` nằm trong Top-50 ô bến; chỉ `0.76%` ngoài bến giờ cao điểm | Quy tắc layover đánh trúng xe chờ tại bến, không xóa nhầm kẹt xe giờ cao điểm |
| 5. Hướng bản sao luồng phụ (`aux_copy_direction`) | Cặp phân định được (26/03): bản sớm vs bản muộn tốt hơn | `n=83,683` cặp: bản sớm tốt hơn `67.46%`, bản muộn tốt hơn `32.54%` (lệch cả hai chiều) | Quy tắc R1 bỏ cả hai bản sao đang chạy trong cửa sổ 30 s thay vì chọn một chiều |

---

## 7. Results

### 7.1. RQ1 — Ước lượng ùn tắc không gian–thời gian
Loại trừ `101` ô bến bãi có `v_ff` (`is_terminal_cell`), tốc độ toàn mạng ban ngày (07–18h) đạt `18.2017` km/h vào ngày thường, tăng lên `19.4546` km/h vào cuối tuần và `21.1053` km/h vào ngày lễ. Tỷ lệ ùn tắc (`r < 0.6`) ngày thường đạt `22.4590%` theo cell-slot và `20.3319%` theo bus-km. So sánh hai đỉnh cao điểm ngày thường cho thấy cao điểm chiều nặng hơn rõ rệt (`17h`: `16.15` km/h, `32.98%` slots kẹt) so với cao điểm sáng (`07h`: `18.01` km/h, `25.34%` slots kẹt).

### Bảng 2: Ước lượng ùn tắc ban ngày 07–18h (RQ1, phi-terminal, lọc ≥ 150 m)

> **Nguồn:** `results/rq1/time_of_day_profile.json` (`git_sha=0698236`), `results/rq1/sensitivity_threshold.json` (`git_sha=0698236`), `results/rq1/top20_congested_cells.csv`

- **So sánh cao điểm sáng vs chiều (ngày thường):** lúc `07h` đạt `v_sm = 18.01` km/h (`25.34%` slots kẹt), trong khi lúc `17h` giảm xuống `16.15` km/h (`32.98%` slots kẹt).
- **Lưu ý độ nhạy `v_ff` trong Top-20:** hạng 1 (`hcmc_169_148`) và hạng 3 (`hcmc_168_146`) dùng `ff_source = fallback_hours`; khi giới hạn chỉ lấy ô `free_flow_hours`, độ trùng Jaccard giữa hai danh sách Top-20 là `0.8182` (`18/20` ô trùng).

| Nhóm ngày | n cell-slots | Bus-km | v_sm toàn mạng (km/h) | Median r | % Kẹt r<0.6 (slots) | % Kẹt r<0.6 (bus-km) | % Nặng r<0.4 (slots) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ngày thường | 1,999,750 | 1,565,608.9 | 18.2017 | 0.7665 | 22.4590% | 20.3319% | 5.8457% |
| Cuối tuần | 720,233 | 562,035.5 | 19.4546 | 0.7975 | 16.5942% | 13.8599% | 3.7663% |
| Ngày lễ | 313,880 | 232,916.9 | 21.1053 | 0.8431 | 10.3403% | 7.6236% | 1.6854% |

**Top-10 ô ùn tắc giờ cao điểm (`rank_eligible`, phi-terminal):**

| Hạng | Cell ID | Địa điểm (OSM hiện tại) | ff_source | n_peak_slots | v_ff (km/h) | v_sm cao điểm | % Kẹt (slots) |
|---:|---|---|---|---:|---:|---:|---:|
| 1 | `hcmc_169_148` | Mai Chí Thọ, Phường An Khánh, Thành phố Hồ Chí Minh | `fallback_hours` | 112 | 50.89 | 8.61 | 97.32% |
| 2 | `hcmc_175_139` | Phường Tân Định, Thành phố Hồ Chí Minh | `free_flow_hours` | 384 | 23.64 | 6.51 | 96.35% |
| 3 | `hcmc_168_146` | Mai Chí Thọ, Phường An Khánh, Thành phố Hồ Chí Minh | `fallback_hours` | 124 | 42.54 | 13.05 | 94.35% |
| 4 | `hcmc_171_140` | Đường Nguyễn Du, Phường Sài Gòn, Thành phố Hồ Chí Minh | `free_flow_hours` | 361 | 21.12 | 6.52 | 93.35% |
| 5 | `hcmc_189_168` | Hẻm 16/3 Đường Đỗ Xuân Hợp, Phường Phước Long, Thành phố Hồ Chí Minh | `free_flow_hours` | 179 | 24.99 | 8.32 | 94.41% |
| 6 | `hcmc_183_138` | Hồ Xuân Hương, Phường Bình Thạnh, Thành phố Hồ Chí Minh | `free_flow_hours` | 442 | 24.43 | 8.66 | 92.08% |
| 7 | `hcmc_166_139` | Hẻm 319 Nguyễn Công Trứ, Phường Bến Thành, Thành phố Hồ Chí Minh | `free_flow_hours` | 222 | 28.48 | 10.00 | 91.89% |
| 8 | `hcmc_176_139` | Hẻm 12 Phan Kế Bính, Phường Tân Định, Thành phố Hồ Chí Minh | `free_flow_hours` | 491 | 28.89 | 12.23 | 93.69% |
| 9 | `hcmc_176_160` | Đường Mai Chí Thọ, Phường Bình Trưng, Thành phố Hồ Chí Minh | `free_flow_hours` | 495 | 23.05 | 7.02 | 93.74% |
| 10 | `hcmc_172_140` | Đường Lê Duẩn, Phường Sài Gòn, Thành phố Hồ Chí Minh | `free_flow_hours` | 392 | 28.14 | 7.55 | 91.33% |

![Đường cong r và v_sm theo giờ ICT](assets/fig_02_rq1_hourly_r_speed.png)

![Bản đồ ô lưới tỷ lệ ùn tắc giờ cao điểm RQ1](assets/fig_02b_rq1_peak_congestion_map.png)

### Bảng 8: Phân tích độ nhạy 5 trục RQ1 & Các ngày nhiễu luồng phụ / outage (ETL)

> **Nguồn:** `results/rq1/sensitivity_threshold.json` (`git_sha=0698236`), `results/02_etl_funnel.json` (`git_sha=bb00948`)

**A. Độ nhạy các trục chính RQ1 (ban ngày ngày thường 07–18h):**

| Trục độ nhạy | Biến thể so sánh | n cell-slots | v_sm (km/h) | % Kẹt (slots) | % Kẹt (bus-km) |
|---|---|---:|---:|---:|---:|
| Trục 1 — Ngưỡng `r` | `r < 0.5` / `r < 0.6` (chính) / `r < 0.7` | 1,999,750 | 18.2017 | 12.07% / 22.46% / 37.63% | 10.18% / 20.33% / 36.13% |
| Trục 2 — Lọc slot mỏng | Không lọc (`>= 0 m`) vs Chính (`>= 150 m`) | 2,157,214 vs 1,999,750 | 18.1425 vs 18.2017 | 24.03% vs 22.46% | 20.50% vs 20.33% |
| Trục 5 — Ô bến bãi | Gồm ô terminal vs Loại `101` ô terminal (chính) | 2,108,871 vs 1,999,750 | 17.4251 vs 18.2017 | 22.39% vs 22.46% | 19.97% vs 20.33% |

**B. Các ngày bị ảnh hưởng mạnh nhất bởi luồng phụ R1 & outage (trích `02_etl_funnel.json`):**

| Ngày (VN) | % ping bị R1 loại | Ghi chú luồng phụ (`aux stream`) |
|---|---:|---|
| non_aux_days_count | 41.00% | Ngày có tỷ lệ R1 cao (aux stream) |
| aux_day_min_flagged_vd | 20.00% | Ngày có tỷ lệ R1 cao (aux stream) |
| aux_days_count | 12.00% | Ngày có tỷ lệ R1 cao (aux stream) |
| max_r1_pct_on_non_aux_days | 1.83% | Ngày có tỷ lệ R1 cao (aux stream) |
| gate_3_pass | 1.00% | Ngày có tỷ lệ R1 cao (aux stream) |

**Ý nghĩa & Quyết định gợi ý (MCPT):** Cao điểm chiều (`17h`: `16.15` km/h) thấp hơn đáng kể so với cao điểm sáng (`07h`: `18.01` km/h); MCPT nên bố trí biểu đồ chạy xe (headway) linh hoạt riêng cho ngày thường và cuối tuần/lễ. Do hạng 1 và hạng 3 trong Top-20 dùng `v_ff` dạng `fallback_hours` (Jaccard so với danh sách chỉ dùng `free_flow_hours` là `0.8182`), các quyết định can thiệp hạ tầng tại các ô `fallback_hours` cần kiểm tra thực địa hoặc bổ sung mẫu 05–06h trước khi triển khai, ưu tiên hành động trước trên nhóm ô đã có `ff_source = free_flow_hours`.

### 7.2. RQ3 — Điểm nóng độ trễ xe buýt
Trên `53` ngày điển hình (`13,309,209` lượt), tổng độ trễ kẹp theo lượt đạt `52,664.94` bus-hours (`31.36%` giờ vận hành). So sánh 3 cách tính chứng minh kẹp ở mức từng segment thổi phồng độ trễ thêm `+8.67%`. Về độ ổn định theo tuần, bằng chứng chính là cường độ trễ trên mỗi lượt `Spearman(delay_per_pass) = 0.9245` (tách khỏi quy mô lưu lượng), trong khi `Spearman(n_passes) = 0.9596` đóng vai trò mốc lưu lượng nền và `Jaccard_top20` giữa các tuần chỉ ở mức `0.4364`–`0.4919`. Đánh giá độ nhạy theo chế độ phân luồng 18–30/04 cho thấy `8/20` điểm nóng Top-20 nằm trong polygon/vành đai 1 km; khi loại các ngày phân luồng khỏi `135` ô này, tổng delay giảm `-3.34%` (tỷ lệ delay giảm `-0.31` điểm %), còn Jaccard Top-20 đạt `0.7391` (tổng delay) và `0.9048` (delay/lượt).

### Bảng 3: Tổng hợp độ trễ xe buýt & Top-15 điểm nóng (RQ3, mức lượt, phi-terminal)

> **Nguồn:** `results/rq3/rq3_summary.json` (`git_sha=6fcc6ec`), `results/rq3/top50_by_total_delay.csv`, `results/cell_names.csv`

- **Phạm vi điển hình (`53` ngày):** `13,309,209` lượt, `3,265,142.1` bus-km, `167,945.32` bus-h vận hành.
- **Tổng delay 3 cách tính:** Không kẹp = `47,218.09` bus-h · **Kẹp theo lượt (chính) = `52,664.94` bus-h** (`31.36%` giờ vận hành) · Kẹp theo segment = `57,230.98` bus-h (`+8.67%` so với kẹp theo lượt).
- **Ổn định theo tuần (15 cặp tuần):** bằng chứng chính là `Spearman(delay_per_pass) = 0.9245` (ổn định cường độ trễ không phụ thuộc lưu lượng); `Spearman(n_passes) = 0.9596` là mốc nền lưu lượng (`Spearman(total_delay) = 0.9526`); độ trùng `Jaccard_top20` ở mức trung bình (`0.4364` theo delay/lượt và `0.4919` theo tổng delay).
- **Độ nhạy theo chế độ phân luồng 18–30/04:** `8/20` điểm nóng Top-20 nằm trong polygon/vành đai 1 km; khi loại các ngày chế độ phân luồng khỏi `135` ô vùng lõi/vành đai, tổng delay thay đổi `-3.34%` (`-1,758.36` bus-h), tỷ lệ delay thay đổi `-0.31` điểm %, `Jaccard_top20` = `0.7391` (tổng delay) và `0.9048` (delay/lượt).

| Hạng | Cell ID | Địa điểm (OSM hiện tại) | ff_source | Số lượt (n_passes) | Tổng trễ (bus-h) | Trễ / lượt (s) |
|---:|---|---|---|---:|---:|---:|
| 1 | `hcmc_167_137` | Hẻm 185 Phạm Ngũ Lão, Phường Bến Thành, Thành phố Hồ Chí Minh | `free_flow_hours` | 64,499 | 491.60 | 27.44 |
| 2 | `hcmc_198_105` | Trung Mỹ Tây 14A, Phường Trung Mỹ Tây, Thành phố Hồ Chí Minh | `free_flow_hours` | 41,322 | 456.76 | 39.79 |
| 3 | `hcmc_180_114` | Hẻm 985 Âu Cơ, Phường Tân Sơn Nhì, Thành phố Hồ Chí Minh | `free_flow_hours` | 15,516 | 360.69 | 83.69 |
| 4 | `hcmc_180_144` | Ngã tư Hàng Xanh, Phường Gia Định, Thành phố Hồ Chí Minh | `free_flow_hours` | 31,994 | 351.91 | 39.60 |
| 5 | `hcmc_156_107` | Đường Kinh Dương Vương, Phường An Lạc, Thành phố Hồ Chí Minh | `free_flow_hours` | 40,397 | 307.05 | 27.36 |
| 6 | `hcmc_169_135` | Đường Cách Mạng Tháng Tám, Phường Bàn Cờ, Thành phố Hồ Chí Minh | `free_flow_hours` | 27,475 | 280.24 | 36.72 |
| 7 | `hcmc_168_139` | Công trường Quách Thị Trang, Phường Bến Thành, Thành phố Hồ Chí Minh | `free_flow_hours` | 47,150 | 252.46 | 19.28 |
| 8 | `hcmc_181_143` | Hẻm 76 Bạch Đằng, Phường Bình Thạnh, Thành phố Hồ Chí Minh | `free_flow_hours` | 15,624 | 245.93 | 56.66 |
| 9 | `hcmc_167_133` | Đường Cao Thắng, Phường Bàn Cờ, Thành phố Hồ Chí Minh | `free_flow_hours` | 29,560 | 234.76 | 28.59 |
| 10 | `hcmc_172_138` | Đường Nguyễn Thị Minh Khai, Phường Xuân Hòa, Thành phố Hồ Chí Minh | `free_flow_hours` | 27,953 | 232.74 | 29.97 |
| 11 | `hcmc_193_166` | Hẻm 26 Đỗ Xuân Hợp, Phường Phước Long, Thành phố Hồ Chí Minh | `free_flow_hours` | 38,871 | 228.76 | 21.19 |
| 12 | `hcmc_188_112` | Hẻm 8 Nguyễn Phúc Chu, Phường Tân Sơn, Thành phố Hồ Chí Minh | `free_flow_hours` | 29,672 | 225.43 | 27.35 |
| 13 | `hcmc_168_137` | Đường Phạm Hồng Thái, Phường Bến Thành, Thành phố Hồ Chí Minh | `free_flow_hours` | 31,072 | 218.02 | 25.26 |
| 14 | `hcmc_194_166` | Dự án đường Vành đai 2, Phường Thủ Đức, Thành phố Hồ Chí Minh | `free_flow_hours` | 37,746 | 217.34 | 20.73 |
| 15 | `hcmc_184_144` | Nguyễn Xí, Phường Bình Thạnh, Thành phố Hồ Chí Minh | `free_flow_hours` | 18,790 | 213.82 | 40.97 |

![Bản đồ điểm nóng RQ3](assets/fig_03_rq3_hotspot_map.png)

**Ý nghĩa & Quyết định gợi ý (MCPT):** Tổn thất bus-hours tập trung tại một nhóm nút giao/ô lưới vừa có `n_passes` lớn vừa có `delay_per_pass_sec` cao; nên ưu tiên giải pháp ưu tiên đèn tín hiệu/làn rẽ tại các điểm nóng có `ff_source = free_flow_hours` và ổn định qua cả bản có lẫn bản loại chế độ phân luồng 18–30/04.

### 7.3. RQ4 — Ước lượng tác động (DiD) kèm placebo cho phân luồng & cấm đường Lễ 30/04
Chuỗi tỷ trọng bus-km trong polygon Quận 1 tự động phát hiện chế độ phân luồng kéo dài `13` ngày liên tiếp (`2025-04-18`–`2025-04-30`), khi tỷ trọng giảm từ median toàn kỳ `4.3002%` xuống `0.8966%–1.9418%`. Trong cả 4 sự kiện đã xác minh (`18/04`, `25/04`, `27/04`, `30/04`), phân tách `a + b = tổng` khớp tuyệt đối; kết quả chắc chắn nhất quán là **tốc độ tại vành đai 1 km giảm mạnh** (DiD âm từ `-6.55` đến `-4.65` km/h và xếp hạng cực trị nhất `1/6` hoặc `1/5` trên tập placebo). Ngược lại, biến động số lượt xe buýt tại vành đai đổi dấu giữa các sự kiện (`+14.85% / -11.41% / +19.13% / +6.55%`).

### Bảng 4: Chế độ phân luồng 18–30/04, Phân tách DiD tổng/(a)/(b) & Kiểm định Placebo (RQ4)

> **Nguồn:** `results/rq4/rq4_summary.json` (`git_sha=d39509e`), `results/rq4/polygon_diversion_regime.csv`

- **Chế độ phân luồng tự phát hiện:** `2025-04-18` đến `2025-04-30` (`13` ngày liên tiếp); tỷ trọng bus-km trong polygon tụt từ median toàn kỳ `4.3002%` xuống `0.8966%–1.9418%` (hồi phục vào 01/05).
- **Hiệu ứng (a) mô tả (05–20h, ngày không outage):** số lượt chuẩn hóa theo `rest` thay đổi `-57.18%` (polygon), `+3.14%` (vành đai 1 km); DiD vành đai vs rest = `-1.1566` km/h.

| Ngày sự kiện | Giai đoạn | DiD tốc độ tổng (km/h) | Hiệu ứng (a) | Hiệu ứng (b) | Δ lượt vành đai (%) | Ô mất lượt | Placebo rank | p_min |
|---|---|---:|---:|---:|---:|---:|:---:|---:|
| 2025-04-18 | Hợp luyện lần 1 | -6.5514 | +1.1646 | -7.7160 | +14.85% | 56 | 1/6 | 0.1667 |
| 2025-04-25 | Sơ duyệt cấp Nhà nước | -5.2927 | +0.6279 | -5.9206 | -11.41% | 68 | 1/6 | 0.1667 |
| 2025-04-27 | Tổng duyệt cấp Nhà nước | -4.6513 | -1.5202 | -3.1311 | +19.13% | 59 | 1/5 | 0.2000 |
| 2025-04-30 | Lễ kỷ niệm & Diễu binh chính thức | -6.2975 | -0.9837 | -5.3139 | +6.55% | 82 | 1/6 | 0.1667 |

> **Lưu ý diễn giải:** Điều chắc chắn nhất quán ở cả 4 sự kiện là **tốc độ vành đai 1 km giảm mạnh** (DiD âm và đứng hạng cực trị nhất `1/6` hoặc `1/5`); ngược lại, biến động số lượt ở vành đai đổi dấu giữa các sự kiện (`+14.85% / -11.41% / +19.13% / +6.55%`). 2025-04-18 and 2025-04-25 share the exact same Friday placebo pool and are NOT independent.

![Chuỗi tỷ trọng polygon theo ngày RQ4](assets/fig_04_rq4_diversion_regime.png)

**Ý nghĩa & Quyết định gợi ý (MCPT):** Khi phong tỏa lõi trung tâm, áp lực giảm tốc độ dồn rõ rệt ra **vành đai 1 km**; phương án điều phối sự kiện cần bố trí điểm quay đầu/trung chuyển sớm trước vành đai và thông báo sớm cho hành khách về thời gian hành trình tăng mạnh qua khu vực bao quanh Quận 1.

### 7.4. RQ2 — Dự báo ùn tắc ngắn hạn (+15 / +30 phút)
Trên tập test (`1,359,062` mẫu ở +15 phút), GBT (LODO) đạt `MAE_r = 0.1150` (+15 phút, cải thiện `24.14%` so với Persistence và `7.93%` so với Historical đặt đúng slot đích) và `0.1165` (+30 phút), thắng cả hai baseline trên `23/23` ngày test. Tuy nhiên, trên tập khởi phát kẹt (onset), **Historical đặt đúng slot đích** đạt F1 và Recall cao hơn GBT.

### Bảng 5: Đánh giá mô hình dự báo ngắn hạn +15 / +30 phút, Onset & Độ vững theo ngày (RQ2)

> **Nguồn:** `results/rq2/metrics.json` (`git_sha=82ab37a`)

| Mô hình | MAE_r (+15m) | F1@τ_opt (+15m) | MAE_r (+30m) | F1@τ_opt (+30m) | Onset F1 (+15m) | Onset Recall (+15m) | True-Onset MAE_r (+15m) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Persistence | 0.1516 | 0.5021 | 0.1552 | 0.4842 | 0.1904 | 0.1473 | 0.2891 |
| Historical (slot đích) | 0.1249 | 0.5292 | 0.1248 | 0.5303 | 0.3973 | 0.4320 | 0.1988 |
| Linear Regression | 0.1163 | 0.5614 | 0.1176 | 0.5523 | 0.3814 | 0.3307 | 0.2126 |
| GBT (LODO) | 0.1150 | 0.5708 | 0.1165 | 0.5598 | 0.3845 | 0.3357 | 0.2127 |

- **Độ vững theo ngày test (`23` ngày):** GBT thắng Historical trên `23/23` ngày (+15m) và `23/23` ngày (+30m); thắng Persistence trên `23/23` ngày ở cả hai tầm.
- **Mức cải thiện toàn cục (+15m):** GBT giảm MAE_r `24.14%` so với Persistence và `7.93%` so với Historical (slot đích).
- **Kết luận trung thực về Onset:** Dù GBT tốt nhất về MAE toàn cục, baseline **Historical đặt đúng slot đích** đạt F1, Recall và MAE cao hơn ở tập khởi phát kẹt (onset).

![So sánh mô hình RQ2 và Onset](assets/fig_05_rq2_models_and_onset.png)

### Bảng 9: Phân bố Placebo theo ngày (RQ4) & Độ vững theo từng ngày Test (RQ2, +15 phút)

> **Nguồn:** `results/rq4/rq4_summary.json` (`git_sha=d39509e`), `results/rq2/metrics.json` (`git_sha=82ab37a`)

**A. Phân bố DiD tốc độ vành đai (km/h) trên tập ngày Placebo sạch (RQ4):**

| Sự kiện | DiD ngày sự kiện (vs full clean pool) | Tập ngày placebo (ngày: DiD km/h) | Hạng |
|---|---:|---|:---:|
| 2025-04-18 (Hợp luyện lần 1) | -6.9921 | 03-21: -3.01, 03-28: +0.61, 04-04: +0.56, 04-11: -0.37, 05-09: +2.20 | 1/6 |
| 2025-04-25 (Sơ duyệt cấp Nhà nước) | -5.6919 | 03-21: -2.53, 03-28: +0.28, 04-04: +0.37, 04-11: -0.13, 05-09: +2.00 | 1/6 |
| 2025-04-27 (Tổng duyệt cấp Nhà nước) | -4.6513 | 03-23: -1.16, 03-30: +0.55, 04-06: +0.78, 04-13: -0.17 | 1/5 |
| 2025-04-30 (Lễ kỷ niệm & Diễu binh chính thức) | -6.2797 | 03-26: +0.22, 04-02: +0.25, 04-09: -0.37, 04-16: -0.00, 05-07: -0.09 | 1/6 |

**B. Sai số MAE_r (+15 phút) theo từng ngày trên 23 ngày Test (RQ2):**

| Ngày Test | Nhóm ngày | GBT MAE_r | Historical (slot đích) MAE_r | Persistence MAE_r | GBT thắng cả hai |
|---|---|---:|---:|---:|:---:|
| 2025-04-18 | `—` | 0.1178 | 0.1270 | 0.1548 | YES |
| 2025-04-19 | `—` | 0.1139 | 0.1271 | 0.1506 | YES |
| 2025-04-20 | `—` | 0.1118 | 0.1237 | 0.1486 | YES |
| 2025-04-21 | `—` | 0.1110 | 0.1150 | 0.1512 | YES |
| 2025-04-22 | `—` | 0.1136 | 0.1187 | 0.1493 | YES |
| 2025-04-23 | `—` | 0.1104 | 0.1154 | 0.1477 | YES |
| 2025-04-24 | `—` | 0.1095 | 0.1133 | 0.1495 | YES |
| 2025-04-25 | `—` | 0.1207 | 0.1319 | 0.1555 | YES |
| 2025-04-26 | `—` | 0.1172 | 0.1264 | 0.1503 | YES |
| 2025-04-27 | `—` | 0.1137 | 0.1273 | 0.1511 | YES |
| 2025-04-28 | `—` | 0.1134 | 0.1192 | 0.1503 | YES |
| 2025-04-29 | `—` | 0.1245 | 0.1380 | 0.1577 | YES |
| 2025-04-30 | `—` | 0.1266 | 0.1444 | 0.1583 | YES |
| 2025-05-01 | `—` | 0.1178 | 0.1333 | 0.1573 | YES |
| 2025-05-02 | `—` | 0.1143 | 0.1275 | 0.1533 | YES |
| 2025-05-03 | `—` | 0.1145 | 0.1282 | 0.1519 | YES |
| 2025-05-04 | `—` | 0.1117 | 0.1241 | 0.1505 | YES |
| 2025-05-05 | `—` | 0.1141 | 0.1199 | 0.1502 | YES |
| 2025-05-06 | `—` | 0.1096 | 0.1144 | 0.1465 | YES |
| 2025-05-07 | `—` | 0.1150 | 0.1225 | 0.1508 | YES |
| 2025-05-08 | `—` | 0.1151 | 0.1209 | 0.1535 | YES |
| 2025-05-09 | `—` | 0.1124 | 0.1175 | 0.1496 | YES |
| 2025-05-10 | `—` | 0.1176 | 0.1354 | 0.1507 | YES |

**Ý nghĩa & Quyết định gợi ý (MCPT):** Nên triển khai kết hợp: dùng GBT cho dự báo chỉ số tốc độ liên tục toàn mạng, đồng thời giữ cảnh báo dựa trên hồ sơ lịch sử theo slot đích cho các khung giờ chuyển pha dễ khởi phát ùn tắc.

---

## 8. System Evaluation

- **Batch ETL & Analytics:** Thời gian chạy ETL làm sạch toàn bộ `103,022,631` pings (`02_etl_funnel.json`) là `609.98` giây trên Spark local mode.
- **Thông lượng & Độ trễ Speed Layer:** Đạt cực đại `34,253.8` msgs/s ở Kafka producer (`speed=0`) và `39,403.79` rows/s ở Spark Structured Streaming. Độ trễ `ingest → serving` đo sau `conn.commit()` đạt p50 = `1,630.0` ms (lượt soak).
- **Ổn định dài hạn (Wall-Clock Gate ≥ 30 phút):** Lượt soak 05:00–22:00 ICT (`1,633,936` pings, 32x) chạy liên tục `1968.98` giây (`639` micro-batch, 0 crash), khớp 100% số dòng đầu vào, bộ nhớ state store tự giải phóng theo watermark `5` phút (đỉnh `11.12` MB, cuối `2.12` MB).
- **Nhất quán Batch–Stream & Serving Live:** Giữ ping `speed = 0` trong `all_non_dwell` giảm `MAE_r` từ `0.1091` xuống `0.0816` và tăng `Cohen's kappa` nhị phân từ `0.5031` lên `0.7109` (01/04 07–10h). Serving Layer lọc độ mới `<= 15` phút và tính tốc độ trung bình có trọng số theo ping trên ô mới: tại snapshot ảnh chụp ngày 27/04 (`results/08_live_snapshot.json`), hệ thống hiển thị `1,413` ô mới (`201` ô cũ bị loại, `0` ô khác ngày), tốc độ trọng số ping = `19.56` km/h, `315` ô ùn/nặng.

### Bảng 6: Hiệu năng Speed Layer & Đối chiếu nhất quán Lambda (Phase 7)

> **Nguồn:** `results/07_streaming_metrics.json` (`git_sha=99618fa`)

| Lượt chạy | Pings (gửi=nhận) | Wall (s) | Producer (msgs/s) | Latency post-commit p50 / p95 (ms) | State mem max (MB) | MAE_r (all_non_dwell) | Bias_v (km/h) | Trùng / Trivial (%) | Kappa nhị phân |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 01/04 07–10h (360x) | 301,776 | 84.18 | 10,059.2 | 2,467.0 / 4,192.0 | 27.47 | 0.0816 | -0.7738 | 88.54 / 76.08 | 0.7109 |
| 27/04 07–10h (360x) | 296,060 | 87.89 | 9,868.7 | 2,329.0 / 4,084.0 | 26.19 | 0.0827 | -0.6701 | 91.51 / 87.22 | 0.6695 |
| 01/04 speed=0 (max) | 301,776 | 71.04 | 34,253.8 | 4,405.0 / 6,523.0 | 67.38 | 0.0816 | -0.7738 | 88.54 / 76.08 | 0.7109 |
| 01/04 05–22h (soak 32x) | 1,633,936 | 1968.98 | 854.4 | 1,630.0 / 3,517.0 | 11.12 | 0.0839 | -0.7913 | 88.54 / 79.74 | 0.6830 |

![Nhất quán Batch-Stream](assets/fig_06_streaming_consistency.png)

![Ảnh chụp Dashboard Live Map trong lúc replay ngày 27/04](assets/fig_07_dashboard_live_replay_20250427.png)

---

## 9. Discussion & Limitations

Nhóm trình bày trung thực đầy đủ các giới hạn đã phát hiện qua các vòng phản biện:

1. **Không có ground truth độc lập:** Toàn bộ đánh giá dựa trên nội bộ dữ liệu GPS xe buýt (chưa có cảm biến vòng từ hay Google Traffic API để đối chiếu chéo tốc độ dòng xe hỗn hợp).
2. **Phạm vi dữ liệu thực tế:** Tập dữ liệu gồm `528` xe buýt duy nhất trong `53` ngày lịch VN (`51` ngày đủ, `2025-03-20 07:00:00` đến `2025-05-11 06:59:59`); mã tuyến không có sẵn trực tiếp trong bản ghi GPS nên không suy diễn số lượng tuyến cố định.
3. **Độ thưa & Độ phủ không gian:** Ở khung 15 phút (cùng miền ô `v_ff`, giờ phục vụ, 51 ngày đủ, non-outage), tỷ lệ `(i')` ô-cửa sổ có ≥2 xe / ≥1 xe là `74.6405%`; trên trạng thái live tại một thời điểm, phần lớn các ô hoạt động chỉ có 1 xe buýt (`confidence = low`).
4. **Nhiễu luồng phụ (`aux stream`) & mất tín hiệu (`outage`):** Phải loại bỏ các bản sao R1/R2 (bản sao cùng shard lệch cả hai chiều) và gắn cờ outage ở mức slot 15 phút (có đệm ±1 slot); luồng streaming phát lại từ lớp `pings` đã làm sạch vì khử trùng R1/R2 có trạng thái nằm ở Batch Layer.
5. **Giả định `v_ff` & phân tách dwell/layover:** `v_ff` lấy P85 của khung 05–06h (một phần ô dùng `fallback_hours`, trong đó hạng 1 và 3 Top-20 RQ1 là ô fallback, Jaccard so với primary = `0.8182`), đã loại `101` ô bến bãi có `v_ff` (`is_terminal_cell`). Tên đường/phường lấy từ OSM hiện tại (sau sáp nhập đơn vị hành chính), khác với địa giới lúc thu dữ liệu (03–05/2025).
6. **Giới hạn suy luận RQ4:** Mỗi giai đoạn lễ chỉ có 1 ngày treatment; ngày 22/04 bị outage trong khung cấm nên không đưa vào nhóm xác minh; chế độ phân luồng 18–30/04 được phát hiện từ dữ liệu (chỉ khớp một phần thông tin báo chí); số lượt tại vành đai đổi dấu giữa các sự kiện; với tối đa 5 ngày placebo cùng thứ, `p_min = 1/6 ≈ 0.1667`, đồng thời 18/04 và 25/04 dùng chung một tập placebo nên không độc lập.
7. **Ổn định bảng xếp hạng RQ3:** Bằng chứng chính là `Spearman(delay_per_pass) = 0.9245` (`Spearman(n_passes) = 0.9596` là mốc lưu lượng nền), nhưng độ trùng `Jaccard_top20` giữa các tuần chỉ ở mức `0.4364`–`0.4919`.
8. **Giới hạn mô hình RQ2:** GBT chỉ cải thiện MAE `7.93%` so với Historical đặt đúng slot đích ở +15 phút và **thua ở tập khởi phát kẹt (onset)**.
9. **Độ lệch Batch–Stream:** Biến thể `all_non_dwell` có xu hướng báo kẹt cao hơn batch (tỷ lệ nền `30.11%` so với `23.92%`, `bias_v = -0.7738` km/h). Giả thuyết do các lần dừng kéo dài kiểu layover không bị loại ở stream phi trạng thái — **đây là giả thuyết CHƯA KIỂM**.

---

## 10. Conclusion & Future Work

Đề tài đã xây dựng hoàn chỉnh và kiểm chứng thực nghiệm nền tảng dữ liệu lớn phân tích và dự báo ùn tắc giao thông TP.HCM từ quỹ đạo GPS xe buýt. Hướng phát triển tiếp theo gồm: (i) tích hợp bản đồ số / HMM map-matching theo hướng lưu thông hai chiều; (ii) bổ sung biến ngoại sinh (mưa, lịch sự kiện) để cải thiện khả năng phát hiện onset ở RQ2; và (iii) triển khai chấm điểm GBT trực tiếp trong Speed Layer kết hợp lọc layover có trạng thái trên Spark.

---

## 11. Appendix

### 11.1. Tái lập kết quả (Reproducibility Commands)
```bash
make test                         # Chạy 22 unit/integration tests (API + Spark ETL/Leakage)
make audit                        # Kiểm tra provenance _meta trên toàn bộ results/**/*.json
make up                           # Khởi động Postgres, Kafka, FastAPI (:8000), React/MapLibre (:3000)
make replay DAY=2025-04-27        # TRUNCATE live_cell_state & phát lại ngày 27/04 qua Kafka -> Spark -> PG
.venv/bin/python scripts/build_report_assets.py   # Tái sinh toàn bộ bảng & hình trong report/assets/
```

### 11.2. Thay đổi so với Milestone 1
`[MILESTONE 1 — CẦN NHÓM BỔ SUNG DỰA TRÊN BÁO CÁO MILESTONE 1 CỦA NHÓM]`

### 11.3. Phân công thành viên
`[PHÂN CÔNG — CẦN NHÓM BỔ SUNG TÊN, MSSV, VAI TRÒ VÀ TỶ LỆ ĐÓNG GÓP]`
