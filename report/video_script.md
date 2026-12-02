# Kịch bản Video Trình bày & Demo Live (CO5135 Mini-project)

> **Thời lượng gợi ý:** 10–12 phút (Slides ~7–8 phút + Demo Live ~3–4 phút).
> Nhóm tự điền tên thành viên vào các thẻ `[NGƯỜI TRÌNH BÀY]` và mở thử link YouTube/Drive ở cửa sổ ẩn danh trước khi nộp.

## Slide 1: Short-Term Traffic Congestion Estimation & Forecasting in HCMC
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Using Bus GPS Trajectories · CO5135 Big Data Mini-project (HCMUT)*:
  - Nhấn mạnh: Giảng viên hướng dẫn: [GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]
  - Nhấn mạnh: Nhóm thực hiện: [PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]
  - Nhấn mạnh: Ngôn ngữ: [NGÔN NGỮ] · Kiến trúc Lambda: Spark Batch + Kafka + Spark Streaming + PostgreSQL + MapLibre

## Slide 2: 1. Problem & Goal
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Khai thác đội xe buýt làm cảm biến giao thông di động (Bus-as-Probe) cho MCPT*:
  - Nhấn mạnh: Bối cảnh: Đội xe buýt TP.HCM gửi tín hiệu GPS liên tục (~10s/ping), đóng vai trò cảm biến di động cho MCPT.
  - Nhấn mạnh: RQ1 (Estimation): Ùn tắc biến thiên thế nào theo giờ, nhóm ngày và không gian lưới ô?
  - Nhấn mạnh: RQ3 (Hotspots): Ô lưới nào gây tổn thất bus-hours delay lớn nhất và mức ổn định theo tuần?

## Slide 3: 2. Real Dataset Overview
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Hồ sơ dữ liệu quỹ đạo GPS xe buýt TP.HCM (Phase 1–2)*:
  - Nhấn mạnh: Nguồn dữ liệu: 517 file shard; 103,022,631 bản ghi staging (1.357 GB Parquet).
  - Nhấn mạnh: Phạm vi thực tế: 528 xe buýt duy nhất (TB 455.9 xe/ngày đủ).
  - Nhấn mạnh: Thời gian: 53 ngày lịch VN (51 ngày đủ, 2025-03-20 07:00:00 → 2025-05-11 06:59:59).

## Slide 4: 3. System Architecture (Lambda)
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Tách biệt lớp lô có trạng thái và lớp tốc độ độ trễ thấp*:
  - Nhấn mạnh: Batch Layer (PySpark 3.5.3, JDK 17): staging → pings (R1/R2) → segments (dwell/layover) → cell_slot (275m, 15m) → baselines (v_ff, hist) → RQ1–RQ4 & GBT.
  - Nhấn mạnh: Speed Layer (Kafka 4.4.0 KRaft + Spark Structured Streaming): replay pings → common/cleaning.py → cửa sổ trượt 15m (slide 5m, watermark 5m) → join v_ff → PostgreSQL.
  - Nhấn mạnh: Serving Layer (FastAPI + React/MapLibre): Live đọc PostgreSQL (lọc ô ≤ 15 phút, tốc độ trọng số ping), cấu hình từ /api/meta/{thresholds,grid}, Insights 100% từ results/.

## Slide 5: 4. Data Challenges & ETL Cleaning
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Xử lý các lỗi dữ liệu thực tế trước khi ước lượng (S2.1 & S3.4)*:
  - Nhấn mạnh: Trùng lặp chính xác (vehicle, datetime): 4,683,352 bản ghi (1,712,559 cùng shard + 2,970,793 khác shard).
  - Nhấn mạnh: Luồng phụ cùng shard (aux stream): bản sao lệch cả hai chiều (26/03: sớm tốt hơn 67.46%, muộn tốt hơn 32.54%) → R1 bỏ cả hai bản sao đang chạy trong 30s.
  - Nhấn mạnh: Outage toàn mạng: gắn cờ theo slot 15 phút kèm đệm biên ±1 slot; loại xe-ngày > 50% ngoài bbox.

## Slide 6: 5. RQ1 — Traffic Congestion Estimation
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Biến thiên tốc độ v_sm và chỉ số r theo giờ & nhóm ngày (phi-terminal, ≥ 150 m)*:
  - Nhấn mạnh: Ngày thường (07–18h): v_sm = 18.20 km/h · Kẹt r<0.6: 22.46% slots (20.33% bus-km).
  - Nhấn mạnh: Cao điểm sáng 07h = 18.01 km/h vs cao điểm chiều 17h = 16.15 km/h; cuối tuần = 19.45 km/h, lễ = 21.11 km/h.
  - Nhấn mạnh: Loại ô terminal; lưu ý hạng 1 & 3 Top-20 dùng v_ff fallback (Jaccard vs primary-ff = 0.8182).

## Slide 7: 6. RQ3 — Bus Delay Hotspots
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Độ trễ ở đơn vị lượt xe buýt, ổn định theo tuần & độ nhạy chế độ phân luồng*:
  - Nhấn mạnh: Phạm vi điển hình (53 ngày, 13,309,209 lượt): delay kẹp theo lượt = 52,664.94 bus-h (31.36% giờ vận hành; kẹp segment thổi phồng +8.67%).
  - Nhấn mạnh: Ổn định theo tuần: bằng chứng chính là Spearman(delay/lượt) = 0.9245 (Spearman n_passes = 0.9596 là mốc lưu lượng); Jaccard Top-20 = 0.4364–0.4919.
  - Nhấn mạnh: Độ nhạy chế độ phân luồng 18–30/04: 8/20 hotspot ở polygon/vành đai; loại chế độ làm delay -3.34% (tỷ lệ -0.31 pp), Jaccard = 0.7391 / 0.9048.

## Slide 8: 7. RQ4 — 30/04 Parade & Diversion Impact
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Ước lượng tác động (DiD) kèm placebo · Chế độ phân luồng 13 ngày*:
  - Nhấn mạnh: Chế độ phân luồng: 2025-04-18 → 2025-04-30 (13 ngày); tỷ trọng bus-km polygon tụt từ 4.30% xuống 0.90–1.94%.
  - Nhấn mạnh: Điều chắc chắn nhất là TỐC ĐỘ vành đai 1 km giảm (DiD): 18/04 = -6.55, 25/04 = -5.29, 27/04 = -4.65, 30/04 = -6.30 km/h (a+b=tổng).
  - Nhấn mạnh: Số lượt tại vành đai đổi dấu giữa các sự kiện (+14.85% / -11.41% / +19.13% / +6.55%); placebo hạng cực trị 1/6 hoặc 1/5 (p_min ≈ 0.1667).

## Slide 9: 8. RQ2 — Short-Term Congestion Forecasting
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Chống rò rỉ dữ liệu (LODO) · GBT tốt nhất toàn cục vs Historical thắng Onset*:
  - Nhấn mạnh: MAE_r (+15m / +30m): GBT = 0.1150 / 0.1165 vs Historical (slot đích) = 0.1249 / 0.1248 vs Persistence = 0.1516 / 0.1552.
  - Nhấn mạnh: Cải thiện +15m: GBT giảm 24.14% vs Persistence và 7.93% vs Historical.
  - Nhấn mạnh: Độ vững theo ngày: GBT thắng cả Historical & Persistence trên 23/23 ngày test.

## Slide 10: 9. System Performance & Lambda Consistency
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Kiểm chứng hiệu năng Kafka/Spark và đối chiếu Batch–Stream (Phase 7)*:
  - Nhấn mạnh: Thông lượng cực đại (speed=0): Kafka producer 34,253.8 msgs/s; Spark max 39,403.8 rows/s.
  - Nhấn mạnh: Ổn định dài hạn (wall-clock ≥ 30m): chạy 1969.0s (32.8 phút), 639 batches, 0 crash, state mem đỉnh 11.12 MB → cuối 2.12 MB.
  - Nhấn mạnh: Khớp đầu vào 100% (4/4 lượt); latency post-commit p50 = 1,630.0 ms (soak).

## Slide 11: 10. Live Demo — Parade Replay (2025-04-27)
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *make up + make replay DAY=2025-04-27 (PostgreSQL + MapLibre Grid Polygons)*:
  - Nhấn mạnh: Lõi cấm đường Quận 1 (polygon tím nét đứt) trống hẳn ô xe buýt, bao quanh bởi vành đai ùn tắc đỏ/cam.
  - Nhấn mạnh: Lọc độ mới ≤ 15 phút: hiển thị 1,413 ô mới (201 ô cũ bị loại, 0 ô khác ngày), tốc độ trọng số ping = 19.56 km/h (315 ô ùn/nặng).
  - Nhấn mạnh: Ngưỡng phân mức & độ tin cậy đọc động từ config/project.yaml qua /api/meta/thresholds.
- **Kịch bản thao tác Demo Live (chuyển sang màn hình Terminal + Trình duyệt):**
  1. Mở Terminal chạy `make up` → xác nhận Backend (`http://localhost:8000/docs`) và Web UI (`http://localhost:3000`) đã sẵn sàng.
  2. Chạy `make replay DAY=2025-04-27 SPEED=120` → chỉ rõ lệnh tự động `TRUNCATE live_cell_state` và bắt đầu phát lại dữ liệu tổng duyệt 27/04 qua Kafka → Spark Structured Streaming → PostgreSQL.
  3. Quay lại trình duyệt `http://localhost:3000` (tab **Bản đồ Live**): chỉ vào đồng hồ cửa sổ ICT (`+07:00`), thẻ KPI (`Ô mới / Cũ loại`, `TB theo ping, chỉ ô ≤ 15 phút`), vùng polygon tím nét đứt Quận 1 trống xe buýt và vành đai ùn tắc đỏ/cam xung quanh; bấm vào 1 ô màu để xem chi tiết `v_stream`, `v_ff`, `r_stream`, badge `confidence`.
  4. Chuyển sang tab **Kết quả Phân tích (Insights)**: lướt nhanh qua Chất lượng dữ liệu (phễu ETL), RQ1, RQ3 (bản đồ điểm nóng), RQ4 (chế độ phân luồng 18–30/04 + DiD + placebo), RQ2 (GBT toàn cục vs Historical onset), Hiệu năng hệ thống — chỉ rõ footer `_meta.source` ở cuối mỗi tab.

## Slide 12: 11. Limitations & Honest Findings
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Các giới hạn cần lưu ý khi diễn giải kết quả*:
  - Nhấn mạnh: Không có ground truth độc lập; phạm vi 528 xe buýt trong 53 ngày lịch (51 ngày đủ).
  - Nhấn mạnh: Độ thưa: (i') 15 phút = 74.64%; trên trạng thái live phần lớn ô hoạt động chỉ có 1 xe (confidence = low).
  - Nhấn mạnh: Giả định v_ff (P85 05–06h, ô fallback hạng 1 & 3 RQ1, loại 101 ô terminal); tên phường OSM sau sáp nhập.

## Slide 13: 12. Conclusion & Future Work
- **Người trình bày:** `[NGƯỜI TRÌNH BÀY]`
- **Nội dung nói gợi ý:** Trình bày ngắn gọn trọng tâm *Tổng kết đóng góp & hướng phát triển*:
  - Nhấn mạnh: Hoàn chỉnh nền tảng Lambda Big Data tái lập 100% trên dữ liệu GPS xe buýt TP.HCM (22/22 tests, 19/19 audit PASS).
  - Nhấn mạnh: Cung cấp bức tranh định lượng minh bạch cho MCPT trên cả 4 RQ (ước lượng, dự báo, điểm nóng trễ, ước lượng tác động DiD).
  - Nhấn mạnh: Hướng phát triển: (1) HMM map-matching theo hướng lưu thông; (2) thêm đặc trưng thời tiết/sự kiện để cải thiện onset RQ2; (3) tích hợp chấm điểm GBT & lọc layover có trạng thái trong Speed Layer.
