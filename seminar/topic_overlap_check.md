# Kiểm tra Trùng Nội dung Bài giảng cho 4 Chủ đề Ứng viên (`seminar/topic_overlap_check.md`)

> **Yêu cầu môn học (`_Intro_Big data_2026-2027-HK1 (IMP).pdf`, trang 16):**
> - *"Topics are different from 10 lectures"*
> - *"Topic can be got from mini-project"*
>
> Mọi kết quả dưới đây được kiểm tra bằng **grep từ khóa không phân biệt hoa thường trên toàn bộ 15 file PDF** kết hợp **xem ảnh trực tiếp toàn bộ các file nhiều hình** (`_Intro_` p. 3–8, `Ch1` 34 trang, `Graph_2024` 40 trang, `Big Data Visualization_2024` 76 trang, và 14 trang ít chữ của `Data Streaming_Lecture`).

---

## 1. Phân tích Chi tiết Từng Chủ đề Ứng viên (A–D)

### (A) Spatial Indexing & Distributed Geospatial Processing: Geohash / Uber H3 / Google S2 + Apache Sedona trên Spark
- **Kết quả grep từ khóa trên 15 file PDF** (`spatial`, `geospatial`, `geohash`, `h3`, `s2`, `sedona`, `geospark`, `r-tree`, `quadtree`, `hilbert`, `z-order`, `postgis`, `trajectory`, `polygon`, `gps`):
  - **0 lần xuất hiện** cho: `geohash`, `uber h3`, `sedona`, `geospark`, `r-tree`, `quadtree`, `hilbert`, `z-order`, `postgis`, `trajectory`, `polygon`.
  - Các kết quả khớp từ khóa ngắn đều là **dương tính giả** (ngữ cảnh hoàn toàn khác):
    - `h3` (3 chỗ): hàm băm thứ 3 `h3(x)` trong `Data Streaming_Lecture.pdf` p. 49 (Count-Min Sketch) và `slide3-lsh-2026.pdf` p. 37, p. 87 (bài tập Min-Hash).
    - `S2` (2 chỗ): vector chữ ký thứ 2 `S2` trong `slide3-lsh-2026.pdf` p. 46, p. 67.
    - `Spatial` / `Geospatial` (5 chỗ): `Big Data Visualization_2024.pdf` p. 23, 54, 55, 56 (chỉ minh họa bản đồ cartogram/wind map/Twitter mood — đã xem ảnh trực tiếp xác nhận **không** dạy cấu trúc chỉ mục không gian); `slide11-dimred-BK.pdf` p. 81 (convolutional autoencoder cho ảnh).
    - `GPS` (3 chỗ): `Ch1_Big Data Intro - HK1-25-26.pdf` p. 6 (1 câu ví dụ nguồn dữ liệu), `clustering-BK-2025.pdf` p. 13 (1 slide ví dụ phân cụm ABPA), `slide3-lsh-2026.pdf` p. 13 (công thức Haversine).
- **Kết quả xem ảnh:** 0 slide nào trong 15 file dạy về chỉ mục không gian, lưới lục giác H3, đường cong điền đầy không gian hay truy vấn không gian phân tán trên Spark.
- **Số trang bị trùng:** **0 trang (0% trùng lặp)**.
- **Mức độ liên quan tới Mini-project:** **Rất cao (trực tiếp)**. Mini-project dùng lưới vuông `0.0025°` (≈ 275 m) và đa giác cấm đường Quận 1 trên 103 triệu ping GPS xe buýt bằng PySpark; seminar phân tích trực tiếp lý do, đánh đổi giữa lưới vuông (`floor(lat/step)`), Geohash, Uber H3, Google S2 và chỉ mục không gian R-Tree/QuadTree (Apache Sedona) cho bài toán spatial join (điểm–đa giác) và k-ring hàng xóm.
- **Ý tưởng demo nhỏ trên dữ liệu project:**
  - **Ngày thường chuẩn — `2025-04-01`** (đã kiểm từ `config/project.yaml`, `results/01_outage_slots.csv`, và `data/lake/pings/date_vn=2025-04-01`: `holiday=False`, `parade=False`, ngoài `polygon_diversion_regime` 18–30/04, **`outage_slots=0`**, **`1,926,819` pings**): so sánh lưới vuông `0.0025°` hiện tại vs **Uber H3** (resolution 8/9) về độ đồng đều diện tích, số hàng xóm k-ring (4/8 vs 6 đều nhau), và tỷ lệ cell-slot đạt $\ge 2$ xe buýt.
  - **Ví dụ RIÊNG cho spatial join điểm–đa giác cấm đường Quận 1 — `2025-04-27`** *(ghi rõ là **ngày sự kiện** Tổng duyệt cấp Nhà nước, cấm xe 03–13h ICT theo `parade_closure_events` và thuộc `polygon_diversion_regime` 18–30/04; `outage_slots=0`, `1,888,273` pings)*: đo tốc độ spatial join quét tuần tự vs chỉ mục R-Tree / H3 polyfill trên đa giác cấm đường Quận 1.
- **Rủi ro bị coi là trùng với bài giảng & cách phòng tránh (bắt buộc nêu rõ trong slides):**
  - **Liên hệ Bài 2 (`_Intro_` p. 14 — *"Map-Reduce (Hadoop) & Spark"*):** KHÔNG dạy lại kiến trúc Spark/RDD/DataFrame cơ bản; chỉ tập trung vào phần mở rộng không gian của **Apache Sedona** (SpatialRDD, Spatial Partitioning bằng QuadTree/KDB-Tree, R-Tree index cục bộ, Spatial Join & Broadcast/Partitioned Join).
  - **Liên hệ Bài 3 (`slide3-lsh-2026.pdf` p. 12–13 — Haversine *"GPS applications"*, Manhattan *"grid-based"*) và Bài 9 (`Graph_2024.pdf` p. 34–40 — k-NN Graph, NN-Descent):** Cần dành **1 slide riêng *"Khác gì Bài 3 (LSH) & Bài 9 (k-NN Graph)"*** làm rõ sự khác biệt giữa tìm gần đúng trong không gian đặc trưng nhiều chiều (LSH / NN-Descent) với phân hoạch không gian địa lý 2D có cấu trúc phân cấp/bảo toàn lân cận (Geohash, H3, S2, R-Tree); **tuyệt đối không gọi Geohash hay H3 là LSH**.

---

### (B) Map-Matching Quỹ đạo GPS (HMM Map-Matching, Viterbi, OSRM / Valhalla)
- **Kết quả grep từ khóa trên 15 file PDF** (`map-match`, `hmm`, `hidden markov`, `viterbi`, `osrm`, `valhalla`, `road network`, `gps`, `trajectory`):
  - **0 lần xuất hiện** cho: `map-match`, `hmm`, `hidden markov`, `viterbi`, `osrm`, `valhalla`, `road network`, `trajectory`.
  - Chỉ có 3 lần nhắc từ `GPS` (như đã liệt kê ở mục A: `Ch1` p. 6, `clustering-BK-2025` p. 13, `slide3-lsh-2026` p. 13 — hoàn toàn không liên quan tới map-matching).
- **Kết quả xem ảnh:** 0 slide nào dạy về khớp bản đồ quỹ đạo hay mô hình Markov ẩn. (Trang 22 của `Ch1_Big Data Intro - HK1-25-26.pdf` chỉ có hình ảnh minh họa tuyến đường Google Maps TP.HCM cho ví dụ tìm đường A→B.)
- **Số trang bị trùng:** **0 trang (0% trùng lặp)**.
- **Mức độ liên quan tới Mini-project:** **Cao (trực tiếp ở §10 Conclusion & Future Work)**. Mini-project chọn mô hình lưới ô thay vì map-matching, và đã đề xuất hướng phát triển tiếp theo ở **§10 Conclusion & Future Work** (*"HMM map-matching theo hai chiều lưu thông"*) để tách riêng hai chiều đường đối diện trong cùng một ô lưới; seminar giải thích bài toán map-matching (Newson & Krumm 2009 — HMM + Viterbi), đánh đổi chi phí tính toán trên 103M pings, và khi nào cần chuyển từ grid sang road-segment matching.
- **Ý tưởng demo nhỏ trên dữ liệu project:** Lấy 1–2 tuyến xe buýt mẫu trong 1 khung giờ cao điểm từ `data/lake/pings` (kèm các điểm có nhiễu GPS & dừng trạm) → chạy đối chiếu trực quan: gán vào ô lưới `0.0025°` (gộp 2 chiều) vs khớp lên đồ thị đường OSM (tách riêng 2 chiều đường) và đo chi phí thời gian xử lý trên mỗi 10,000 ping.

---

### (C) Exactly-Once Stream Processing (Kafka + Spark Structured Streaming / Flink) — **LOẠI**
- **Kết quả grep từ khóa trên 15 file PDF** *(tập từ khóa: `kafka`, `exactly-once` / `exactly one`, `at-least-once`, `at-most-once`, `watermark`, `checkpoint`, `idempoten`, `flink`, `structured streaming`, `spark streaming`, `stateful`, `storm`, `samza`, `window`)*: **56 lượt khớp**, tập trung dày đặc trong **`Data Streaming_Lecture.pdf`** (Bài 5 — **54/56 lượt**; 2 lượt còn lại ở `_Intro_` p. 21):
  - **`Kafka` (13 lần trong `Data Streaming_Lecture.pdf`):** p. 12 (1), p. 15 (2), p. 16 (1), p. 19 (2), p. 20 (2), p. 21 (3), p. 22 (1), p. 32 (1); và thêm 2 lần ở `_Intro_Big data_2026-2027-HK1 (IMP).pdf` p. 21.
  - **`Exactly-once` / `Exactly one` (5 lượt khớp):** `Data Streaming_Lecture.pdf` **p. 14** (định nghĩa 3 ngữ nghĩa At most once / At least once / Exactly-once), **p. 15 (×2)** (slide riêng *"Exactly-once semantics"* phân tích offset Kafka & phối hợp producer–consumer), **p. 22** (*"Exactly one: Guarantees that all messages will always be delivered exactly once — Only possible through the Streams API in Apache Kafka"*), **p. 31** (slide *"Message delivery semantics"* lặp lại cả 3 mức cho stream processing).
  - **`At-least-once` / `At-most-once`:** `Data Streaming_Lecture.pdf` **p. 14, p. 22, p. 31**.
  - **Stream processing engines & Windows:** `Spark Streaming` (p. 27, 29, 34), `Flink` / `Storm` / `Samza` (p. 27, 34), `Stream time vs Event time` (p. 36), `Sliding window` & `Tumbling window` (p. 37–41 — kèm bảng so sánh 4 framework ở p. 39, p. 41).
- **Kết quả xem ảnh:** `Data Streaming_Lecture.pdf` p. 18 (Kafka Pub/Sub Consumer Groups), p. 24 (PUSH/PULL), p. 39 & p. 41 (bảng so sánh window trên Spark/Storm/Flink/Samza), và p. 61 (*Smart Bus System: Edge/Fog/Cloud computing*).
- **Số trang bị trùng:** **~20 trang trùng trực tiếp** (`Data Streaming_Lecture.pdf` p. 12, 14–22, 27–31, 34, 36–41).
- **Kết luận:** **LOẠI CHẮC CHẮN** vì vi phạm trực tiếp yêu cầu *"Topics are different from 10 lectures"* (`_Intro_`, trang 16).

---

### (D) Phương án Dự phòng trong Danh sách Gợi ý: Fast Distributed SQL Query Engine — Trino / Presto (`_Intro_`, trang 21, mục #5)
- **Kết quả grep từ khóa trên 15 file PDF** (`trino`, `presto`, `impala`, `hive`, `spark sql`, `parquet`, `iceberg`, `delta lake`):
  - `trino` / `presto`: chỉ xuất hiện **1 lần** duy nhất tại `_Intro_Big data_2026-2027-HK1 (IMP).pdf` **p. 21** (Mục #5 trong danh sách chủ đề gợi ý: *"Fast distributed SQL query engine for big data analytics — https://trino.io/, https://prestodb.io/"*).
  - **0 lần xuất hiện** trong toàn bộ 14 file bài giảng cho `trino`, `presto`, `impala`, `parquet`, `iceberg`, `delta lake`.
  - Chỉ có 1 lần nhắc lướt `Spark SQL` (`Data Streaming_Lecture.pdf` p. 30) và `SparkSQL/Hive` (p. 34) trong 1 dòng mô tả hệ sinh thái Spark.
- **Kết quả xem ảnh:** 0 slide bài giảng nào dạy về kiến trúc truy vấn SQL phân tán MPP (Coordinator/Worker, pipelined execution, vectorized Parquet reader, connector architecture).
- **Số trang bị trùng:** **0 trang (0% trùng lặp)** và nằm sẵn trong danh sách gợi ý chính thức của giảng viên (trang 21).
- **Mức độ liên quan tới Mini-project:** **Trung bình – Khá**. Mini-project lưu data lake ở định dạng Parquet phân vùng theo ngày (`data/lake/{staging,pings,segments,cell_slot}`), nên có thể dùng Trino (hoặc so sánh kiến trúc Trino MPP vs Spark SQL) để truy vấn ad-hoc trực tiếp trên lớp Parquet. Tuy nhiên mức gắn kết chuyên sâu với bài toán giao thông GPS thấp hơn (A) và (B).
- **Ý tưởng demo nhỏ trên dữ liệu project:** Chạy truy vấn phân tích ad-hoc (ví dụ tính tốc độ trung bình theo giờ & top-20 ô kẹt trên `data/lake/cell_slot` Parquet) bằng Trino (Docker) vs Spark SQL local, đo độ trễ cold/warm query và minh họa kiến trúc pipelined in-memory vs stage-based shuffle.

---

## 2. Bảng Tổng hợp & Xếp hạng Đề xuất cho Nhóm Chọn

| Hạng | Chủ đề | Trùng 10 bài giảng | Gắn kết Mini-project | Khả thi demo trên dữ liệu thật | Khuyến nghị |
|---:|---|---|---|---|---|
| **#1** | **(A) Spatial Indexing & Distributed Geospatial Processing** (Geohash / Uber H3 / Google S2 + Apache Sedona trên Spark) | **0 trang (0%)** | **Rất cao** (trực tiếp trên lưới ô & đa giác Q1 của project) | **Rất cao** (chạy Python `h3` + PySpark ngay trên `data/lake/pings` trong vài giây, không cần dựng hạ tầng ngoài) | **ƯU TIÊN SỐ 1** — an toàn tuyệt đối về độ mới, gắn chặt project, demo trực quan & định lượng đẹp |
| **#2** | **(B) Map-Matching Quỹ đạo GPS** (HMM, Viterbi, OSRM/Valhalla) | **0 trang (0%)** | **Cao** (giải quyết trực tiếp hạn chế số 1 của lưới ô: tách 2 chiều đường) | **Khá** (cần tải subgraph đường OSM TP.HCM hoặc chạy HMM rút gọn trên 1–2 tuyến mẫu) | **ƯU TIÊN SỐ 2** — sâu về thuật toán giao thông, không trùng bài giảng |
| **#3** | **(D) Fast Distributed SQL Query Engine (Trino / Presto)** | **0 trang (0%)** *(có sẵn ở gợi ý #5 trang 21)* | **Trung bình** (truy vấn Parquet data lake) | **Khá** (cần chạy container Trino + Hive/file catalog để demo benchmark) | **DỰ PHÒNG AN TOÀN** nếu nhóm muốn chọn đúng tên trong danh sách gợi ý trang 21 |
| **LOẠI** | **(C) Exactly-Once Stream Processing** | **~20 trang** (`Data Streaming_Lecture.pdf` p. 12, 14–22, 27–31, 34, 36–41) | Cao | — | **KHÔNG CHỌN** — trùng nặng Bài 5 (Kafka 13 lần, Exactly-once 5 lượt khớp, Windowing 5 trang) |
