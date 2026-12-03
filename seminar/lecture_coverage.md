# Phạm vi Nội dung 10 Bài giảng CO5135 (`seminar/lecture_coverage.md`)

> Tổng hợp toàn bộ **15 file PDF** trong thư mục `../Big Data/` (1 file giới thiệu môn học + 14 file bài giảng thuộc 10 chương).  
> Mọi khẳng định đều gắn tên file và số trang cụ thể. Các file ít chữ/nhiều hình (`Big Data Visualization_2024.pdf`, `Graph_2024.pdf`, `Ch1_Big Data Intro - HK1-25-26.pdf`, `_Intro_Big data_2026-2027-HK1 (IMP).pdf`, và các trang ít chữ của `Data Streaming_Lecture.pdf`) đã được render ra PNG và xem trực tiếp từng trang.

---

## 1. Thống kê Trích xuất Chữ & Xử lý Trang Hình ảnh (15 file PDF)

| File PDF | Số trang | Tổng ký tự trích được | TB ký tự/trang | Số trang ít chữ (<120 ký tự) | Đã xem ảnh trực tiếp? | Ánh xạ Chương |
|---|---:|---:|---:|---:|---|---|
| `_Intro_Big data_2026-2027-HK1 (IMP).pdf` | 23 | 7,498 | 326.0 | 8 | Có (toàn bộ trang 3–8 ở 110 DPI) | Giới thiệu môn |
| `Ch1_Big Data Intro - HK1-25-26.pdf` | 34 | 8,686 | 255.5 | 9 | Có (toàn bộ 34 trang qua 4 contact sheet) | Bài 1 |
| `Chapter 4_MapReduce.pdf` | 82 | 33,813 | 412.4 | 26 | Đọc toàn văn + kiểm đề mục | Bài 2 |
| `slide3-lsh-2026.pdf` | 87 | 30,122 | 346.2 | 13 | Đọc toàn văn (bản mới nhất 2026) | Bài 3 (mới) |
| `LSH_lecture.pdf` | 101 | 34,688 | 343.4 | 14 | Đọc toàn văn + đối chiếu chênh lệch | Bài 3 (cũ) |
| `slide11-dimred-BK.pdf` | 97 | 32,279 | 332.8 | 15 | Đọc toàn văn (bản đầy đủ hơn, có Autoencoder) | Bài 4 (đầy đủ) |
| `slide11-dimred-BK-v3-0104.pdf` | 91 | 27,183 | 298.7 | 13 | Đọc toàn văn + đối chiếu chênh lệch | Bài 4 (cũ hơn) |
| `Data Streaming_Lecture.pdf` | 61 | 23,260 | 381.3 | 14 | Có (toàn văn + 14 trang ít chữ qua 2 sheet) | Bài 5 |
| `PageRank_2021.pdf` | 55 | 15,503 | 281.9 | 16 | Đọc toàn văn | Bài 6 |
| `slide5-recsys-full-BK-2026.pdf` | 80 | 22,122 | 276.5 | 16 | Đọc toàn văn (bản mới nhất 2026) | Bài 7 (mới) |
| `slide5-recsys-full-BK-v2.pdf` | 72 | 20,351 | 282.7 | 15 | Đọc toàn văn + đối chiếu chênh lệch | Bài 7 (cũ) |
| `clustering-BK-2025.pdf` | 76 | 25,504 | 335.6 | 13 | Đọc toàn văn (bản mới nhất 10/2025) | Bài 8 (mới) |
| `slide4-clustering-BK.pdf` | 68 | 21,672 | 318.7 | 13 | Đọc toàn văn + đối chiếu chênh lệch | Bài 8 (cũ 10/2020) |
| `Graph_2024.pdf` | 40 | 9,055 | 226.4 | 13 | Có (toàn bộ 40 trang qua 5 contact sheet) | Bài 9 |
| `Big Data Visualization_2024.pdf` | 76 | 8,731 | 114.9 | 53 | Có (toàn bộ 76 trang qua 9 contact sheet) | Bài 10 |

---

## 2. Chi tiết Nội dung 10 Bài giảng (kèm Số trang)

### Bài 1 — Introduction to Big Data
- **File:** `Ch1_Big Data Intro - HK1-25-26.pdf` (34 trang, 8,686 ký tự; đã xem ảnh 34/34 trang).
- **Đề mục & kỹ thuật chính:**
  - Định nghĩa Big Data & nguồn dữ liệu (p. 2–9): CERN LHC 15 PB/năm (p. 4), Earthscope (p. 5), IoT/RFID/GPS/Smart meters (p. 6), tiến hóa PC → Mobile → IoT/AI (p. 7), CPS & IoT/IoP/IoS (p. 8), Smart Cities – Libelium (p. 9).
  - Đặc trưng 4V + Value (p. 10–18): Volume (p. 11), Variety/Complexity (p. 12–13), Velocity/Real-time Fast Data (p. 14–15), Veracity/Data quality (p. 16), Value & DIKW (p. 17–18).
  - 3 góc nhìn Big Data (p. 20–27): Philosophical – logic vs statistics (p. 21), ảnh minh họa lộ trình Google Maps TP.HCM A→B (p. 22), Data Science 4th Paradigm (p. 23–24), Business Perspective/Databank (p. 25–26), Technical Perspective (p. 27).
  - Chuỗi giá trị Big Data (p. 28–31): Generation (p. 28), Acquisition (p. 29), Storage – HDFS, Memcached, Cassandra, MongoDB, Map-Reduce/Stream/Graph (p. 30), Analysis (p. 31).
  - Nút cổ chai I/O đĩa cứng & giải pháp xử lý song song phân tán (p. 32–34).

### Bài 2 — Map-Reduce (Hadoop) & Spark
- **File:** `Chapter 4_MapReduce.pdf` (82 trang, 33,813 ký tự). *(Lưu ý: phần Spark được giới thiệu bổ sung trong `Data Streaming_Lecture.pdf` p. 29–30.)*
- **Đề mục & kỹ thuật chính:**
  - Mô hình lập trình MapReduce, hàm Map/Reduce, Runtime & Synchronization (p. 7–21).
  - Apache Hadoop & lịch sử (p. 22–28).
  - Kiến trúc HDFS (NameNode, DataNode, Read/Write operations, p. 29–38).
  - Thuật toán & mẫu thiết kế MapReduce (p. 39–60): Word Count (p. 40–43, 48–49, 56–59), Combiner & Shuffle/Sort (p. 44–45, 51), Preserving state / In-mapper combining (p. 46–50), Computing the mean (p. 52–55).
  - Các bài tập ứng dụng MapReduce (p. 60–81): Matrix-vector multiplication, Relational algebra, PageRank trên MapReduce (p. 74–81).

### Bài 3 — Finding Similar Items (LSH)
- **File chính (mới nhất):** `slide3-lsh-2026.pdf` (87 trang, 30,122 ký tự, TS. Lê Thanh Vân).
- **File cũ (trùng):** `LSH_lecture.pdf` (101 trang, 34,688 ký tự).
- **Đề mục & kỹ thuật chính (`slide3-lsh-2026.pdf`):**
  - Bài toán tìm mục tương tự & độ đo khoảng cách (p. 2–13): Euclidean, Cosine, Jaccard, Haversine (ghi chú ứng dụng GPS, p. 13), Sørensen-Dice (p. 13).
  - Bước 1 — Shingling ($k$-shingles, hashing shingles, ma trận Boolean, p. 15–23).
  - Bước 2 — Min-Hashing (hoán vị hàng, tính chất $\Pr[h_\pi(C_1)=h_\pi(C_2)] = \text{sim}(C_1,C_2)$, chữ ký Min-Hash, trick hàm băm, p. 24–37).
  - Bước 3 — Locality Sensitive Hashing (chia $b$ bands $\times r$ rows, đường cong S-curve $1-(1-t^r)^b$, tradeoff, p. 38–62).
  - Họ hàm băm nhạy vị trí (LS families $(d_1,d_2,p_1,p_2)$, khuếch đại AND/OR, p. 63–74).
  - LSH cho khoảng cách khác (p. 75–84): Random Hyperplanes cho Cosine (p. 76–79), phép chiếu đường thẳng cho Euclidean (p. 80–84).
  - Phương pháp cho độ tương đồng cao ($J \ge 90\%$, p. 85–86) & bài tập (p. 87).
- **Chênh lệch ở bản cũ (`LSH_lecture.pdf`, 101 trang):** bản cũ không có slide độ đo Haversine/Sørensen-Dice và mục High-Similarity ($J \ge 90\%$), nhưng có chứng minh toán học chi tiết hơn cho OR-AND composition & Cascading Constructions (p. 78–82), chứng minh Random Hyperplanes $\Pr = \theta/\pi$ (p. 89–93), và chứng minh chiếu Euclidean (p. 94–100).

### Bài 4 — Dimensionality Reduction
- **File chính (đầy đủ hơn):** `slide11-dimred-BK.pdf` (97 trang, 32,279 ký tự, TS. Lê Thanh Vân).
- **File trùng:** `slide11-dimred-BK-v3-0104.pdf` (91 trang, 27,183 ký tự).
- **Đề mục & kỹ thuật chính (`slide11-dimred-BK.pdf`):**
  - Curse of dimensionality & hạng ma trận (p. 3–8).
  - PCA — Principal Component Analysis (eigenvalues/eigenvectors, Power Iteration, p. 9–22).
  - SVD — Singular Value Decomposition ($A = U \Sigma V^T$, ví dụ Users-to-Movies, Best Low-Rank Approximation, Spectral decomposition, độ phức tạp, truy vấn không gian khái niệm, p. 23–63).
  - CUR Decomposition (lấy mẫu cột/hàng, tính $W$ & $U$, so sánh SVD vs CUR trên DBLP, p. 64–75).
  - **Autoencoders & Sequence Methods for Dimensionality Reduction** (chỉ có trong bản 97 trang, p. 76–83): Autoencoder architecture, Sequence Autoencoders, LSTMSeq2Seq, ứng dụng Image/Time Series/NLP, ưu & nhược điểm.
  - Phụ lục: Phép toán cơ bản trên ma trận (p. 84–97).
- **Chênh lệch giữa 2 bản:** `slide11-dimred-BK-v3-0104.pdf` (91 trang) **không có** phần Autoencoders & LSTMSeq2Seq (p. 76–83) và một số slide bài tập (p. 22, 62, 97 của bản 97 trang).

### Bài 5 — Data Streaming
- **File:** `Data Streaming_Lecture.pdf` (61 trang, 23,260 ký tự; đã xem ảnh 14 trang ít chữ qua 2 contact sheet).
- **Đề mục & kỹ thuật chính:**
  - Phân loại hệ thống real-time & kiến trúc Data Streaming (Collection → Message queuing → Analysis → In-memory store → Data access, p. 2–3).
  - Mẫu giao tiếp thu thập dữ liệu (p. 4–10): Request/Response (Sync/Half-async/Full-async p. 5), Request/Acknowledge (p. 7), Publish/Subscribe (minh họa chủ đề giao thông p. 8), One-way (p. 9), Stream (p. 10).
  - Producer/Broker/Consumer & **Message delivery semantics** (p. 11–15): **At most once / At least once / Exactly-once** (p. 14–15, p. 22 *"Exactly one … Streams API in Apache Kafka"*, p. 31).
  - **Apache Kafka** (p. 12, 15–22, 32 — xuất hiện 13 lần): Queue vs Pub/Sub Consumer Groups (p. 17–18), Broker/Partition/Replica/Topic/Offset (p. 19–20), ZooKeeper (p. 21), 3 ngữ nghĩa commit offset (p. 22).
  - Phân tích dữ liệu luồng (p. 23–34): PUSH/PULL (p. 24), DBMS vs Streaming (p. 25–26), kiến trúc phân tán (Spark Streaming, Storm, Flink, Samza, p. 27–30, 34), ThingsBoard (p. 32).
  - Thuật toán xử lý luồng (p. 33–51): Stream time vs Event time (p. 36), **Sliding window & Tumbling window** + bảng so sánh hỗ trợ trên Spark/Storm/Flink/Samza (p. 37–41), Sampling (Fixed-proportion, Reservoir, p. 42–43), **Bloom Filter** (p. 44–47), **Count-Min Sketch** (p. 48–49), **Flajolet-Martin** đếm phần tử phân biệt (p. 50–51).
  - **Edge & Fog Computing** (p. 52–61): Kiến trúc Cloud/Fog/Edge (p. 54–59), minh họa **Smart Bus System: Edge/Fog/Cloud computing** (p. 61).

### Bài 6 — PageRank
- **File:** `PageRank_2021.pdf` (55 trang, 15,503 ký tự).
- **Đề mục & kỹ thuật chính:**
  - Dữ liệu đồ thị (Social, Information/Citation, Technological – Seven Bridges of Königsberg, Web graph, p. 2–12).
  - Mô hình Flow & công thức ma trận ngẫu nhiên $M$, Eigenvector formulation, Power Iteration, Stationary distribution (p. 13–29).
  - Vấn đề Spider Traps & Dead Ends, giải pháp Random Teleports & Google Matrix ($\beta = 0.8$, Brin–Page '98, p. 30–42).
  - Tính PageRank quy mô lớn: Sparse Matrix Encoding, Block-based Update, Block-Stripe Update Algorithm (p. 43–54), hạn chế của PageRank (p. 55).

### Bài 7 — Recommender Systems
- **File chính (mới nhất):** `slide5-recsys-full-BK-2026.pdf` (80 trang, 22,122 ký tự).
- **File cũ (trùng):** `slide5-recsys-full-BK-v2.pdf` (72 trang, 20,351 ký tự).
- **Đề mục & kỹ thuật chính (`slide5-recsys-full-BK-2026.pdf`):**
  - Long Tail, mô hình hình thức & Utility Matrix (p. 2–12).
  - Content-based Recommendations (Item profiles, TF-IDF, User profiles, ưu/nhược, 3 ví dụ + bài tập, p. 13–23).
  - Collaborative Filtering (User-user, Item-item, Jaccard/Cosine/Centered Cosine, Cold Start, Hybrid, đánh giá RMSE, p. 24–38).
  - Netflix Prize & Latent Factor Models (p. 39–75): Local/Global effects, Interpolation weights tối ưu, SVD với giá trị thiếu, Regularization, Biases & Interactions (Koren 2009).
  - Ứng dụng mở rộng (chỉ có trong bản 2026, p. 76–79): Cloud data filling cho ảnh vệ tinh ven biển (p. 76–77), Graph Learning based Recommender (p. 78), HybridGCN kết hợp Knowledge Graph (p. 79).
- **Chênh lệch ở bản cũ (`slide5-recsys-full-BK-v2.pdf`, 72 trang):** thiếu 3 ví dụ Content-based (p. 18–20 của bản 2026) và thiếu 4 slide ứng dụng vệ tinh / Graph RecSys / HybridGCN (p. 76–79).

### Bài 8 — Clustering
- **File chính (mới nhất):** `clustering-BK-2025.pdf` (76 trang, 25,504 ký tự, 10/2025).
- **File cũ (trùng):** `slide4-clustering-BK.pdf` (68 trang, 21,672 ký tự, 10/2020).
- **Đề mục & kỹ thuật chính (`clustering-BK-2025.pdf`):**
  - Khái niệm Cluster Analysis, bài toán không gian nhiều chiều (Galaxies, Music CDs, Documents, **GPS clustering for public traffic – ABPA** p. 13), độ đo tương tự/khác biệt (p. 3–16).
  - Hierarchical Clustering (Centroid/Clustroid, AGNES, DIANA, p. 17–25).
  - Partitioning: K-Means, cách chọn $k$, **Silhouette method** (p. 37), **Bisecting K-Means** (p. 38–39).
  - Thuật toán Big Data Clustering: **BFR** (Discard/Compression/Retained sets, Mahalanobis distance, p. 40–53) và **CURE** (2-pass, dispersed representative points, p. 54–59).
  - **MapReduce-KMeans** (p. 60) & **Deep Clustering Network** (p. 61).
  - Chuẩn hóa & độ đo khoảng cách cho biến khoảng/nhị phân/danh định/thứ tự/hỗn hợp + bài tập (p. 62–76).
- **Chênh lệch ở bản cũ (`slide4-clustering-BK.pdf`, 68 trang):** không có ví dụ Telecom (p. 5), GPS clustering ABPA (p. 13), Silhouette (p. 37), Bisecting K-Means (p. 38–39), MapReduce-KMeans (p. 60), Deep Clustering Network (p. 61) và Min-max normalization (p. 63).

### Bài 9 — Graph Computing (Community Detection in Graphs)
- **File:** `Graph_2024.pdf` (40 trang, 9,055 ký tự; đã xem ảnh 40/40 trang qua 5 contact sheet).
- **Đề mục & kỹ thuật chính:**
  - Mạng & Cộng đồng, ví dụ Movies-to-Actors, Twitter/Facebook social circles (p. 2–8).
  - **PPR in Community Detection** (p. 9–28): Seed nodes, Graph cuts & Cut score, **Conductance** $\phi(A)$, thuật toán **Sweep**, **Approximate PPR / PageRank-Nibble** (Andersen–Chung–Lang '07) với phép toán **Push** và lazy random walk.
  - **Modularity Maximization** (p. 29–33): Null model (Configuration model), công thức Modularity $Q(G,S)$.
  - **k-NN Graph Construction** (p. 34–40): Brute force $O(n^2)$ vs **NN-Descent** (Dong–Charikar–Li '11, $O(n^{1.14})$, Reverse k-NN, General neighbors, ví dụ $K=2$).

### Bài 10 — Big Data Visualization & Review
- **File:** `Big Data Visualization_2024.pdf` (76 trang, 8,731 ký tự; đã xem ảnh 76/76 trang qua 9 contact sheet).
- **Đề mục & kỹ thuật chính:**
  - Lịch sử trực quan hóa (Minard 1812, Nightingale 1858, Brinton 1914, Spear, Bertin 7 Visual Variables, Tufte 1983, Mackinlay 1986, p. 2–8).
  - Nhận thức thị giác: Pre-attentive visual channels, Law of Proximity, Anscombe's Quartet (p. 13–22).
  - Phân loại: Quantitative/Qualitative, 4 loại (Declarative/Exploratory × Conceptual/Data-Driven, p. 23–28).
  - 3 nguyên lý Tufte: Tell a story, Graphical Integrity (**Lie Factor**), Minimize Complexity (**Data-Ink Ratio**, Never use 3D, **Chartjunk** / Moiré effects, Infographics, p. 29–45).
  - Mô hình tham chiếu trực quan hóa & phân loại theo kiểu dữ liệu (1D, 2D, Multi-D, Structured, Unstructured, ví dụ Geospatial/Spatial-Temporal p. 54–56, SciVis/InfoVis/VA p. 57).
  - **Big Data Visualization** (p. 58–76): 3 thách thức (Visual clutter, Performance, Limited cognition, p. 60) và 4 kỹ thuật: (1) Pixel-Oriented Visualization (p. 61–62), (2) Aggregation & Level of Details / Heatmap / InfoCube (p. 63–65), (3) Distortion / Fisheye / Adaptive Grid (p. 66–67), (4) Clutter Reduction / Sampling / Reordering / Edge Bundling (p. 68–70), Query-based Visualization (p. 72), công cụ BI (Power BI, Tableau, Qlik Sense, Looker, p. 76).
