# Slides Mini-Project CO5135 (13 trang)

## Slide 1: Short-Term Traffic Congestion Estimation & Forecasting in HCMC
*Using Bus GPS Trajectories · CO5135 Big Data Mini-project (HCMUT)*

- Giảng viên hướng dẫn: [GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]
- Nhóm thực hiện: [PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]
- Ngôn ngữ: [NGÔN NGỮ] · Kiến trúc Lambda: Spark Batch + Kafka + Spark Streaming + PostgreSQL + MapLibre

> Nguồn: CO5135 Final Project

---

## Slide 2: 1. Problem & Goal
*Khai thác đội xe buýt làm cảm biến giao thông di động (Bus-as-Probe) cho MCPT*

- Bối cảnh: Đội xe buýt TP.HCM gửi tín hiệu GPS liên tục (~10s/ping), đóng vai trò cảm biến di động cho MCPT.
- RQ1 (Estimation): Ùn tắc biến thiên thế nào theo giờ, nhóm ngày và không gian lưới ô?
- RQ3 (Hotspots): Ô lưới nào gây tổn thất bus-hours delay lớn nhất và mức ổn định theo tuần?
- RQ4 (Events): Ước lượng tác động (DiD) kèm placebo của phân luồng & cấm đường lễ 30/04?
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
- Speed Layer (Kafka 4.4.0 KRaft + Spark Structured Streaming): replay pings → common/cleaning.py → cửa sổ trượt 15m (slide 5m, watermark 5m) → join v_ff → PostgreSQL.
- Serving Layer (FastAPI + React/MapLibre): Live đọc PostgreSQL (lọc ô ≤ 15 phút, tốc độ trọng số ping), cấu hình từ /api/meta/{thresholds,grid}, Insights 100% từ results/.
- Provenance: mọi file results/*.json có _meta (git_sha, config_hash, runtime_s); audit_results.py (19/19 PASS).

> Nguồn: config/project.yaml & scripts/audit_results.py

---

## Slide 5: 4. Data Challenges & ETL Cleaning
*Xử lý các lỗi dữ liệu thực tế trước khi ước lượng (S2.1 & S3.4)*

- Trùng lặp chính xác (vehicle, datetime): 4,683,352 bản ghi (1,712,559 cùng shard + 2,970,793 khác shard).
- Luồng phụ cùng shard (aux stream): bản sao lệch cả hai chiều (26/03: sớm tốt hơn 67.46%, muộn tốt hơn 32.54%) → R1 bỏ cả hai bản sao đang chạy trong 30s.
- Outage toàn mạng: gắn cờ theo slot 15 phút kèm đệm biên ±1 slot; loại xe-ngày > 50% ngoài bbox.
- Tách dwell & layover (92.21% layover nằm trong Top-50 ô bến); lọc độ tin cậy slot ≥ 150 m tránh thiên lệch tốc độ chậm.

![4. Data Challenges & ETL Cleaning](assets/fig_01_etl_funnel.png)

> Nguồn: results/01_data_profile.json, 02_etl_funnel.json (runtime 610.0s), 03_method_evidence.json

---

## Slide 6: 5. RQ1 — Traffic Congestion Estimation
*Biến thiên tốc độ v_sm và chỉ số r theo giờ & nhóm ngày (phi-terminal, ≥ 150 m)*

- Ngày thường (07–18h): v_sm = 18.20 km/h · Kẹt r<0.6: 22.46% slots (20.33% bus-km).
- Cao điểm sáng 07h = 18.01 km/h vs cao điểm chiều 17h = 16.15 km/h; cuối tuần = 19.45 km/h, lễ = 21.11 km/h.
- Loại ô terminal; lưu ý hạng 1 & 3 Top-20 dùng v_ff fallback (Jaccard vs primary-ff = 0.8182).
- Gợi ý MCPT: tách biểu đồ chạy xe theo nhóm ngày; ưu tiên hành động trên ô primary-ff và kiểm tra thực địa ô fallback.

![5. RQ1 — Traffic Congestion Estimation](assets/fig_02_rq1_hourly_r_speed.png)

> Nguồn: results/rq1/time_of_day_profile.json & sensitivity_threshold.json

---

## Slide 7: 6. RQ3 — Bus Delay Hotspots
*Độ trễ ở đơn vị lượt xe buýt, ổn định theo tuần & độ nhạy chế độ phân luồng*

- Phạm vi điển hình (53 ngày, 13,309,209 lượt): delay kẹp theo lượt = 52,664.94 bus-h (31.36% giờ vận hành; kẹp segment thổi phồng +8.67%).
- Ổn định theo tuần: bằng chứng chính là Spearman(delay/lượt) = 0.9245 (Spearman n_passes = 0.9596 là mốc lưu lượng); Jaccard Top-20 = 0.4364–0.4919.
- Độ nhạy chế độ phân luồng 18–30/04: 8/20 hotspot ở polygon/vành đai; loại chế độ làm delay -3.34% (tỷ lệ -0.31 pp), Jaccard = 0.7391 / 0.9048.
- Gợi ý MCPT: ưu tiên nút giao vừa có n_passes cao vừa có delay/lượt lớn và bền vững qua các tuần.

![6. RQ3 — Bus Delay Hotspots](assets/fig_03_rq3_hotspot_map.png)

> Nguồn: results/rq3/rq3_summary.json & top50_by_total_delay.csv

---

## Slide 8: 7. RQ4 — 30/04 Parade & Diversion Impact
*Ước lượng tác động (DiD) kèm placebo · Chế độ phân luồng 13 ngày*

- Chế độ phân luồng: 2025-04-18 → 2025-04-30 (13 ngày); tỷ trọng bus-km polygon tụt từ 4.30% xuống 0.90–1.94%.
- Điều chắc chắn nhất là TỐC ĐỘ vành đai 1 km giảm (DiD): 18/04 = -6.55, 25/04 = -5.29, 27/04 = -4.65, 30/04 = -6.30 km/h (a+b=tổng).
- Số lượt tại vành đai đổi dấu giữa các sự kiện (+14.85% / -11.41% / +19.13% / +6.55%); placebo hạng cực trị 1/6 hoặc 1/5 (p_min ≈ 0.1667).
- Gợi ý MCPT: bố trí quay đầu/trung chuyển sớm trước vành đai 1 km khi phong tỏa trung tâm.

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
- Lọc độ mới ≤ 15 phút: hiển thị 1,413 ô mới (201 ô cũ bị loại, 0 ô khác ngày), tốc độ trọng số ping = 19.56 km/h (315 ô ùn/nặng).
- Ngưỡng phân mức & độ tin cậy đọc động từ config/project.yaml qua /api/meta/thresholds.

![10. Live Demo — Parade Replay (2025-04-27)](assets/fig_07_dashboard_live_replay_20250427.png)

> Nguồn: results/08_live_snapshot.json & results/figures/08_dashboard_live_replay_20250427.png

---

## Slide 12: 11. Limitations & Honest Findings
*Các giới hạn cần lưu ý khi diễn giải kết quả*

- Không có ground truth độc lập; phạm vi 528 xe buýt trong 53 ngày lịch (51 ngày đủ).
- Độ thưa: (i') 15 phút = 74.64%; trên trạng thái live phần lớn ô hoạt động chỉ có 1 xe (confidence = low).
- Giả định v_ff (P85 05–06h, ô fallback hạng 1 & 3 RQ1, loại 101 ô terminal); tên phường OSM sau sáp nhập.
- RQ3 ổn định chính theo delay/lượt (Spearman 0.9245) nhưng Jaccard Top-20 chỉ 0.4364–0.4919. RQ4: 1 ngày treatment/giai đoạn, placebo p_min = 1/6.
- RQ2: GBT chỉ hơn Historical 7.93% và thua ở onset. Stream báo kẹt quá tay (giả thuyết layover CHƯA KIỂM).

> Nguồn: PLAN.md — Phase 9 Limitations Checklist

---

## Slide 13: 12. Conclusion & Future Work
*Tổng kết đóng góp & hướng phát triển*

- Hoàn chỉnh nền tảng Lambda Big Data tái lập 100% trên dữ liệu GPS xe buýt TP.HCM (22/22 tests, 19/19 audit PASS).
- Cung cấp bức tranh định lượng minh bạch cho MCPT trên cả 4 RQ (ước lượng, dự báo, điểm nóng trễ, ước lượng tác động DiD).
- Hướng phát triển: (1) HMM map-matching theo hướng lưu thông; (2) thêm đặc trưng thời tiết/sự kiện để cải thiện onset RQ2; (3) tích hợp chấm điểm GBT & lọc layover có trạng thái trong Speed Layer.
- Cảm ơn giảng viên hướng dẫn và hội đồng! [Q&A]

> Nguồn: CO5135 Final Project — HCMUT

---
