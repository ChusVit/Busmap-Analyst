# Slides Mini-Project CO5135 (13 trang)

## Slide 1: Short-Term Traffic Congestion Estimation & Forecasting in HCMC
*Using Bus GPS Trajectories · CO5135 Big Data Mini-project (HCMUT)*

- Giảng viên hướng dẫn: PGS.TS. Thoại Nam
- Nhóm thực hiện: [PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]
- Kiến trúc Lambda trên dữ liệu thật: Spark Batch + Kafka + Spark Streaming + PostgreSQL + MapLibre

> Nguồn: CO5135 Final Project

---

## Slide 2: 1. Problem & Goal
*Khai thác đội xe buýt làm cảm biến giao thông di động (Bus-as-Probe) cho MCPT*

- Bài toán: Cảm biến giao thông cố định thưa thớt; xe buýt gửi GPS liên tục (~10s/ping) phủ khắp trục chính TP.HCM.
- RQ1 (Estimation): Ùn tắc biến thiên thế nào theo giờ, nhóm ngày và không gian lưới ô?
- RQ3 (Hotspots): Ô lưới nào gây tổn thất bus-hours delay lớn nhất và mức ổn định theo tuần?
- RQ4 (Events): Tác động phân luồng & cấm đường lễ 30/04 lên vùng lõi và vành đai 1 km?
- RQ2 (Forecasting): GBT +15/+30 phút vượt trội baseline ra sao (toàn cục & khởi phát kẹt)?

> Nguồn: PLAN.md — Scope & Research Questions

---

## Slide 3: 2. Real Dataset Overview
*Hồ sơ dữ liệu quỹ đạo GPS xe buýt TP.HCM (Phase 1–2)*

- Nguồn dữ liệu: 517 file shard; 103,022,631 bản ghi staging (1.357 GB Parquet).
- Phạm vi thực tế: 528 xe buýt duy nhất (TB 455.9 xe/ngày đủ).
- Thời gian: 53 ngày lịch VN (51 ngày đủ, 2025-03-20 07:00:00 → 2025-05-11 06:59:59).
- Sau làm sạch ETL: giữ 93,047,506 pings (90.32%), 1.25 GB Parquet sạch.
- Độ phủ 15 phút (cùng miền ô v_ff, giờ phục vụ, 51 ngày đủ): (i') ≥2 xe/≥1 xe = 74.64%.

> Nguồn: results/00_raw_inventory.json, 01_data_profile.json, 02_etl_funnel.json, 03_coverage.json

---

## Slide 4: 3. System Architecture (Lambda)
*Tách biệt lớp lô có trạng thái và lớp tốc độ độ trễ thấp*

- Batch Layer (PySpark 3.5.3, JDK 17): staging → pings (R1/R2) → segments (dwell/layover) → cell_slot (275m, 15m) → baselines (v_ff, hist) → RQ1–RQ4 & GBT.
- Speed Layer (Kafka 4.4.0 KRaft + Spark Structured Streaming): replay pings → cùng common/cleaning.py → cửa sổ trượt 15m (slide 5m, watermark 10m) → join v_ff → PostgreSQL.
- Serving Layer (FastAPI + React/MapLibre): Live đọc PostgreSQL (lọc ô ≤ 15 phút, tốc độ trọng số ping), cấu hình từ /api/meta/{thresholds,grid}, Insights 100% từ results/.
- Provenance: mọi file results/*.json có _meta (git_sha, config_hash, runtime_s); kiểm định bằng audit_results.py (19/19 PASS).

> Nguồn: config/project.yaml & scripts/audit_results.py

---

## Slide 5: 4. Data Challenges & ETL Cleaning
*Xử lý các lỗi dữ liệu thực tế trước khi ước lượng (S2.1)*

- Hoán đổi tọa độ: sửa 0 bản ghi (x=lng, y=lat).
- Trùng lặp shard & luồng phụ (aux stream): khử trùng toàn cục + quy tắc R1/R2 loại ping lặp vị trí cũ.
- Outage toàn mạng: gắn cờ theo slot 15 phút kèm đệm biên ±1 slot; loại xe-ngày > 50% ngoài bbox.
- Tách dwell (dừng trạm) & layover (đứng lâu tại bến); lọc độ tin cậy slot ≥ 150 m tránh thiên lệch tốc độ chậm.

![4. Data Challenges & ETL Cleaning](assets/fig_01_etl_funnel.png)

> Nguồn: results/02_etl_funnel.json (runtime 610.0s)

---

## Slide 6: 5. RQ1 — Traffic Congestion Estimation
*Biến thiên tốc độ v_sm và chỉ số r theo giờ & nhóm ngày (phi-terminal, ≥ 150 m)*

- Ngày thường (07–18h): v_sm = 18.20 km/h · Kẹt r<0.6: 22.46% slots (20.33% bus-km).
- Cuối tuần: 19.45 km/h (16.59% kẹt) · Ngày lễ: 21.11 km/h (10.34% kẹt).
- Đã loại 101 ô bến bãi (is_terminal_cell, dwell+layover > 0.5) để tránh sai lệch v_ff.
- Gợi ý MCPT: tách biểu đồ chạy xe theo nhóm ngày; ưu tiên điều phối cao điểm chiều kéo dài.

![5. RQ1 — Traffic Congestion Estimation](assets/fig_02_rq1_hourly_r_speed.png)

> Nguồn: results/rq1/time_of_day_profile.json

---

## Slide 7: 6. RQ3 — Bus Delay Hotspots
*Độ trễ ở đơn vị lượt xe buýt & phân bố không gian Top-20 điểm nóng*

- Phạm vi điển hình (53 ngày, 13,309,209 lượt): delay kẹp theo lượt = 52,664.94 bus-h (31.36% giờ vận hành).
- So sánh 3 cách: không kẹp 47,218.1 · kẹp lượt 52,664.9 · kẹp segment 57,231.0 (+8.67%).
- Ổn định theo tuần: Spearman(total_delay) = 0.9526; Jaccard Top-20 = 0.4919.
- Gợi ý MCPT: ưu tiên xử lý nút giao vừa có n_passes cao vừa có delay/lượt lớn.

![6. RQ3 — Bus Delay Hotspots](assets/fig_03_rq3_hotspot_map.png)

> Nguồn: results/rq3/rq3_summary.json & top50_by_total_delay.csv

---

## Slide 8: 7. RQ4 — 30/04 Parade & Diversion Impact
*Tự phát hiện chế độ phân luồng 13 ngày & DiD lan tỏa vành đai 1 km*

- Chế độ phân luồng: 2025-04-18 → 2025-04-30 (13 ngày); tỷ trọng bus-km polygon tụt từ 4.30% xuống 0.90–1.94%.
- DiD tổng vành đai 1 km vs rest: 18/04 = -6.55 km/h; 27/04 = -4.65 km/h (a + b = tổng).
- Placebo cùng thứ sạch: cả 4 sự kiện xếp hạng cực trị nhất (1/6 hoặc 1/5, p_min ≈ 0.1667; 18/04 & 25/04 dùng chung pool).
- Gợi ý MCPT: nút thắt dồn sang vành đai 1 km → bố trí quay đầu/trung chuyển sớm trước ranh cấm.

![7. RQ4 — 30/04 Parade & Diversion Impact](assets/fig_04_rq4_diversion_regime.png)

> Nguồn: results/rq4/rq4_summary.json & polygon_diversion_regime.csv

---

## Slide 9: 8. RQ2 — Short-Term Congestion Forecasting
*Chống rò rỉ dữ liệu (LODO) · GBT tốt nhất toàn cục vs Historical thắng Onset*

- MAE_r (+15m / +30m): GBT = 0.1150 / 0.1165 vs Historical (slot đích) = 0.1249 / 0.1248 vs Persistence = 0.1516 / 0.1552.
- Cải thiện +15m: GBT giảm 24.14% vs Persistence và 7.93% vs Historical.
- Độ vững theo ngày: GBT thắng cả Historical & Persistence trên 23/23 ngày test.
- Tập Onset (+15m): Historical (slot đích) đạt F1 = 0.3973 > GBT (0.3845).

![8. RQ2 — Short-Term Congestion Forecasting](assets/fig_05_rq2_models_and_onset.png)

> Nguồn: results/rq2/metrics.json

---

## Slide 10: 9. System Performance & Lambda Consistency
*Kiểm chứng hiệu năng Kafka/Spark và đối chiếu Batch–Stream (Phase 7)*

- Thông lượng cực đại (speed=0): Kafka producer 34,253.8 msgs/s; Spark max 39,403.8 rows/s.
- Ổn định dài hạn (wall-clock ≥ 30m): chạy 1969.0s (32.8 phút), 639 batches, 0 crash, state mem đỉnh 11.12 MB → cuối 2.12 MB.
- Khớp đầu vào 100% (4/4 lượt); latency post-commit p50 = 1,630.0 ms (soak).
- Nhất quán 01/04 (all_non_dwell, ≥150m): MAE_r = 0.0816, bias_v = -0.77 km/h, trùng 88.54% (trivial 76.08%), kappa = 0.7109.

![9. System Performance & Lambda Consistency](assets/fig_06_streaming_consistency.png)

> Nguồn: results/07_streaming_metrics.json

---

## Slide 11: 10. Live Demo — Parade Replay (2025-04-27)
*make up + make replay DAY=2025-04-27 (PostgreSQL + MapLibre Grid Polygons)*

- Lõi cấm đường Quận 1 (polygon tím nét đứt) trống hẳn ô xe buýt, bao quanh bởi vành đai ùn tắc đỏ/cam.
- Lọc độ mới ≤ 15 phút: hiển thị 1,413 ô mới (201 ô cũ bị loại, 0 ô khác ngày), tốc độ trọng số ping = 19.56 km/h.
- Ngưỡng phân mức & độ tin cậy đọc động từ config/project.yaml qua /api/meta/thresholds.

![10. Live Demo — Parade Replay (2025-04-27)](assets/fig_07_dashboard_live_replay_20250427.png)

> Nguồn: results/figures/08_dashboard_live_replay_20250427.png

---

## Slide 12: 11. Limitations & Honest Findings
*Các giới hạn cần lưu ý khi diễn giải kết quả*

- Không có ground truth độc lập (vòng từ/Google Traffic); chỉ có 528 xe buýt trong 53 ngày lịch (51 ngày đủ).
- Độ thưa không gian: (i') 15 phút = 74.64%; trên ảnh live ~70% ô mới chỉ có 1 xe (confidence = low).
- Giả định free-flow (P85 05–06h, ô fallback, loại 101 ô terminal); tên phường OSM hiện tại (sau sáp nhập).
- RQ4: 1 ngày treatment/giai đoạn, 22/04 bị outage, placebo p_min = 1/6 (18/04 & 25/04 không độc lập).
- RQ2: GBT chỉ hơn Historical 7.93% và thua ở onset. Stream báo kẹt quá tay (giả thuyết layover CHƯA KIỂM).

> Nguồn: PLAN.md — Phase 9 Limitations Checklist

---

## Slide 13: 12. Conclusion & Future Work
*Tổng kết đóng góp & hướng phát triển*

- Hoàn chỉnh nền tảng Lambda Big Data tái lập 100% trên dữ liệu GPS xe buýt TP.HCM (22/22 tests, 19/19 audit PASS).
- Cung cấp bức tranh định lượng minh bạch cho MCPT trên cả 4 RQ (ước lượng, dự báo, điểm nóng trễ, tác động sự kiện).
- Hướng phát triển: (1) HMM map-matching theo hướng lưu thông; (2) thêm đặc trưng thời tiết/sự kiện để cải thiện onset RQ2; (3) tích hợp chấm điểm GBT & lọc layover có trạng thái trong Speed Layer.
- Cảm ơn PGS.TS. Thoại Nam đã hướng dẫn! [Q&A]

> Nguồn: CO5135 Final Project — HCMUT

---
