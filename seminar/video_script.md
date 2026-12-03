# Kịch bản Video Thuyết trình Seminar CO5135 (~15 phút)

> **Chủ đề:** Spatial Indexing cho dữ liệu quỹ đạo lớn: Geohash vs Google S2 vs Uber H3 và Apache Sedona trên Spark  
> **Giảng viên hướng dẫn:** `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]`  
> **Nhóm trình bày:** `[PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]`  
> **Lưu ý quay:** Mở link video ở cửa sổ ẩn danh để kiểm tra quyền truy cập trước khi nộp.

## Slide 1 (00:00–00:45) — Spatial Indexing cho Dữ liệu Quỹ đạo Lớn
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Geohash vs Google S2 vs Uber H3 và Apache Sedona trên Spark · CO5135 Big Data
- **Ý chính cần nói:**
  - Giảng viên hướng dẫn: [GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]
  - Nhóm thực hiện: [PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]
  - Ngôn ngữ: [NGÔN NGỮ] · Chủ đề độc lập với 10 bài giảng (_Intro_ trang 16)
  - Câu hỏi trung tâm: Làm thế nào lập chỉ mục và truy vấn không gian hiệu quả trên hàng trăm triệu điểm GPS quỹ đạo, và khi nào chỉ mục thực sự vượt quét tuần tự?

## Slide 2 (00:45–01:45) — Bài toán: Vì sao cần Chỉ mục Không gian cho 103 Triệu Ping GPS?
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Bối cảnh dữ liệu quỹ đạo lớn từ Mini-project xe buýt TP.HCM
- **Ý chính cần nói:**
  - Quy mô dữ liệu thực tế: 103,022,631 ping thô (98,339,279 sau dedup), 528 xe buýt, 53 ngày lịch VN (51 ngày đủ).
  - Ba bài toán không gian cốt lõi trong xử lý quỹ đạo: (1) Gán điểm vào ô lưới (point-to-cell), (2) Tìm lân cận k-ring cho lan truyền không gian, (3) Spatial join điểm với M đa giác.
  - Trong thực nghiệm seminar: từ M = 1 đa giác cấm đường Quận 1 (7 đỉnh) mở rộng tới M = 1..3,000 vùng buffer bán kính 300 m quanh M ping chọn ngẫu nhiên.
  - Quét tuần tự O(N × M) vẫn nhanh khi M rất nhỏ nhưng tăng tuyến tính theo M, đòi hỏi kỹ thuật lọc MBR và cấu trúc chỉ mục phù hợp.

## Slide 3 (01:45–02:45) — Phân biệt Phạm vi: Khác gì Bài 3 (LSH) & Bài 9 (k-NN Graph)?
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Ranh giới rõ ràng với 10 bài giảng chính khóa CO5135
- **Ý chính cần nói:**
  - Bài 3 — LSH (slide3-lsh-2026.pdf p. 12–13, 38–62): băm ngẫu nhiên xác suất cho không gian đặc trưng NHIỀU CHIỀU (văn bản/ảnh); chỉ nhắc Haversine/Manhattan như công thức khoảng cách.
  - Bài 9 — k-NN Graph / NN-Descent (Graph_2024.pdf p. 34–40): xây đồ thị k láng giềng gần nhất xấp xỉ trên tập điểm tổng quát bằng heuristic 'bạn của bạn'.
  - Seminar này — Spatial Indexing 2D / Mặt cầu: phân hoạch TẤT ĐỊNH bề mặt Trái Đất theo lưới phân cấp (Geohash, S2, H3) hoặc cây bao hình học (R-Tree/QuadTree trên Sedona) cho truy vấn vùng chính xác.
  - Lưu ý thuật ngữ quan trọng: Geohash, S2 và H3 KHÔNG PHẢI là LSH; seminar cũng không lặp lại kiến trúc Spark/RDD cơ bản của Bài 2.

## Slide 4 (02:45–03:45) — Lưới vuông Lat/Lng (Baseline): Ưu điểm & Hạn chế Thực tế
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Đối chiếu lý thuyết với số đo trên dữ liệu TP.HCM
- **Ý chính cần nói:**
  - Công thức O(1): floor((lat - lat_min) / 0.0025°) → không phụ thuộc thư viện ngoài; gán 1,926,819 ping chỉ mất 0.0089s (NumPy) / 0.0850s (vòng lặp Python).
  - Kiểm chứng biến dạng diện tích ở quy mô thành phố: max/min của lưới vuông là 1.0014 (trung vị 0.075908 km²), thậm chí đều hơn H3 (1.0037) trong phạm vi TP.HCM.
  - Biến dạng theo cos(lat) chỉ đáng kể khi dữ liệu trải rộng nhiều vĩ độ (quy mô quốc gia / toàn cầu).
  - Hai hạn chế thực sự ngay ở nội đô: (1) 2 khoảng cách hàng xóm không đều (4 cạnh cách d, 4 góc chéo cách √2·d), (2) không có phân cấp đa mức toàn cầu bằng một khóa 64-bit duy nhất.

## Slide 5 (03:45–04:45) — Geohash: Đường cong Z-Order (Morton) & Mã Base32
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Chỉ mục không gian 1 chiều đơn giản cho B-Tree và NoSQL
- **Ý chính cần nói:**
  - Nguyên lý (Niemeyer 2008; Morton 1966): chia đôi luân phiên kinh độ và vĩ độ → trộn bit (bit interleaving) tạo đường cong Z-order → mã hóa Base32 thành chuỗi có tính tiền tố phân cấp.
  - Ưu điểm: lưu trực tiếp dạng chuỗi / số nguyên 1D; tận dụng chỉ mục B-Tree chuẩn bằng truy vấn tiền tố (prefix scan).
  - Hạn chế cốt lõi — Edge discontinuity: hai điểm sát nhau qua đường chia đôi trung tâm có mã tiền tố khác hẳn nhau → truy vấn vùng lân cận bắt buộc kiểm tra thêm 8 ô kề.
  - Hạn chế hình học: ô chữ nhật thay đổi tỷ lệ ngang/dọc theo cos(lat) khi mở rộng nhiều vĩ độ.

## Slide 6 (04:45–05:45) — Google S2: Đường cong Hilbert trên Khối Lập phương Cầu
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Khắc phục biến dạng chiếu phẳng và nhảy biên ở quy mô toàn cầu
- **Ý chính cần nói:**
  - Phép chiếu cầu: chiếu bề mặt Trái Đất lên 6 mặt khối lập phương (cube-to-sphere projection kèm biến đổi phi tuyến giảm méo diện tích trên toàn cầu).
  - Phân cấp tứ phân (Quadtree): gồm 31 mức độ phân giải (level 0 đến level 30, từ toàn mặt lập phương xuống cỡ ~1 cm²), mã hóa thành khóa nguyên 64-bit S2CellId.
  - Đường cong Hilbert: ánh xạ 2D → 1D bảo toàn tính cục bộ tốt hơn Z-order (ít bước nhảy dài giữa các ô kề nhau).
  - Điểm mạnh: quan hệ cha–con chính xác tuyệt đối; hỗ trợ region covering bằng tập khoảng [min_id, max_id] tối ưu cho Bigtable / LSM-Tree.

## Slide 7 (05:45–06:45) — Uber H3: Lưới Lục giác Phân cấp trên Khối Nhị thập diện
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Cấu trúc hàng xóm đẳng hướng cho phân tích di chuyển đô thị
- **Ý chính cần nói:**
  - Phép chiếu: chiếu mặt cầu lên khối 20 mặt (icosahedron) → lát gạch lục giác đều (cùng đúng 12 ngũ giác tại đỉnh mỗi mức), 16 độ phân giải (res 0–15, tỷ lệ diện tích ~7:1), định danh 64-bit.
  - Ưu điểm thật đối chiếu với bài toán đô thị: (1) đúng 6 hàng xóm cách tâm đều nhau (loại bỏ góc chéo √2·d của lưới 8 hàng xóm), (2) phân cấp đa mức mượt (res 9 ↔ res 8), (3) nhất quán toàn cầu.
  - Lưu ý trung thực theo số đo TP.HCM: ở quy mô nội đô, tỷ số diện tích max/min của H3 res 9 là 1.0037 (gần tương đương lưới vuông 1.0014).
  - Đánh đổi: quan hệ cha–con là xấp xỉ (aperture 7) — biên ô con không lồng khít tuyệt đối trong ô cha như S2/Geohash.

## Slide 8 (06:45–07:45) — Bảng So sánh & Đánh đổi: Lat/Lng Grid vs Geohash vs S2 vs H3
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Tổng hợp 6 tiêu chí kỹ thuật cốt lõi
- **Ý chính cần nói:**
  - Hình dạng & hàng xóm: Lat/Lng & Geohash (chữ nhật, 4 cạnh + 4 chéo √2·d) · S2 (tứ giác cầu, 4 cạnh) · H3 (lục giác, 6 cạnh cách đều).
  - Đường cong điền đầy & khóa: Lat/Lng (cặp chỉ số 2D) · Geohash (Z-order Base32) · S2 (Hilbert 64-bit, 31 mức 0–30) · H3 (Icosahedron 64-bit, 16 mức 0–15).
  - Quan hệ cha–con: Geohash & S2 bao hàm CHÍNH XÁC · H3 bao hàm XẤP XỈ (aperture 7) · Lat/Lng không phân cấp tự nhiên.
  - Biến dạng diện tích: ở quy mô 1 thành phố (TP.HCM) vuông (1.0014) và H3 (1.0037) đều gần như không méo; lợi thế của S2/H3 thể hiện khi mở rộng nhiều vĩ độ / toàn cầu.

## Slide 9 (07:45–09:00) — Apache Sedona (GeoSpark): Xử lý Không gian Phân tán trên Spark
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Mở rộng hình học OGC, phân hoạch chống lệch & R-Tree phân tán
- **Ý chính cần nói:**
  - Giới hạn của DGGS (Geohash/S2/H3): chỉ xấp xỉ đa giác tùy ý theo độ phân giải ô; truy vấn ST_Contains / ST_Intersects chính xác cần mô hình hình học vector (OGC).
  - Apache Sedona (tiền thân GeoSpark — Yu et al. 2015, 2018/2019) bổ sung trực tiếp trên Spark: SpatialRDD/DataFrame và hơn 100 hàm không gian ST_*.
  - Spatial Partitioning chống data skew: phân hoạch phân tán theo mật độ điểm (QuadTree / KDB-Tree) thay vì hash partition ngẫu nhiên.
  - Local Spatial Indexing + Filter-and-Refine: dựng R-Tree (Guttman 1984) cục bộ trên từng partition để lọc nhanh bằng MBR trước khi kiểm hình học chính xác — thiết kế cho dữ liệu vượt RAM 1 máy.

## Slide 10 (09:00–10:00) — Thiết kế Thực nghiệm Công bằng trên Dữ liệu TP.HCM
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Cấu hình máy: Apple M5 (10 cores, 16.0 GB RAM) · TB 3 lần chạy
- **Ý chính cần nói:**
  - Bài đo (i) — Ngày thường chuẩn 2025-04-01 (1,926,819 pings, 0 outage, ngoài 18–30/04): so vuông 0.0025° (đo cả NumPy lẫn vòng lặp Python), vuông cùng diện tích H3 res 9 (0.003156°), H3 res 8 & res 9.
  - Bài đo (ii) — Ngày sự kiện Tổng duyệt 2025-04-27 (cấm đường Q1 03–13h, 1,888,273 pings, 0 outage): spatial join 1 đa giác Q1, dùng baseline mạnh nhất `bbox + vectorized`.
  - Bài đo (iv) — Điểm hòa vốn nhiều đa giác (ngày sự kiện 2025-04-27): M ∈ {1, 10, 100, 300, 1000, 3000} buffer 300 m quanh M ping ngẫu nhiên (seed=42).
  - Thư viện ghim phiên bản: h3==4.5.1, shapely==2.2.0, apache-sedona==1.9.1 (JAR org.apache.sedona:sedona-spark-shaded-3.5_2.12:1.9.1).

## Slide 11 (10:00–11:15) — Kết quả Demo (i): Lưới vuông vs H3 & Kiểm soát Diện tích
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Ngày thường chuẩn 2025-04-01 (1,926,819 pings, 0 outage)
- **Ý chính cần nói:**
  - Ô có dữ liệu & diện tích trung vị: Vuông 0.0025° (2,636 ô, 0.0759 km²) · Vuông cùng diện tích (1,976 ô, 0.1209 km²) · H3 res 9 (1,936 ô, 0.1209 km²) · H3 res 8 (508 ô, 0.8466 km²).
  - Độ phủ ≥ 2 xe/slot 15p (mọi ping sạch ngày 01/04 — khác chỉ số (i')=74.64% của report): Vuông 0.0025° = 71.01% · Vuông cùng diện tích = 73.71% · H3 res 9 = 73.85% (chênh chỉ +0.14 điểm %).
  - Kết luận kiểm soát biến: mức tăng độ phủ chủ yếu do KÍCH THƯỚC Ô to hơn, không phải do hình lục giác.
  - Tốc độ gán ô cùng điều kiện (vòng lặp Python): Vuông 0.0850s vs H3 res 9 0.5200s (~6.1×); NumPy vector hóa cho lưới vuông chỉ 0.0089s.

## Slide 12 (11:15–12:15) — Trực quan Hóa: Phủ Lưới Vuông vs H3 Res 9 trên Đa giác Quận 1
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Lượng hóa sai lệch biên của H3 polyfill thuần trên ngày sự kiện 2025-04-27
- **Ý chính cần nói:**
  - Đa giác Q1: Lưới vuông 0.0025° gồm 28 ô trong + 31 ô cắt biên; H3 res 9 gồm 16 ô trong + 23 ô cắt biên.
  - Mọi phương pháp chính xác đều khớp tuyệt đối: 15,836 pings nằm trong đa giác Q1.
  - Nếu chỉ dùng H3 res 9 polyfill thuần (30 ô, không refine biên): trả về 21,312 pings → lệch +5,476 (7,444 FP ngoài + 1,968 FN trong = 9,412 ping biên sai).
  - Bài học thực hành: H3/S2 chỉ nên làm tầng lọc (filter) trên ô biên, bắt buộc kết hợp bước refine hình học khi cần kết quả chính xác.
- **Trình chiếu hình:** Chỉ trực tiếp lên `figures/q1_square_vs_h3_grid.png` và giải thích các đường/màu nổi bật.

## Slide 13 (12:15–13:30) — Kết quả Demo (ii) & (iv): Lọc MBR, R-Tree & Điểm Hòa vốn M
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Ngày sự kiện 2025-04-27 (1,774 → 70,142,159 cặp khớp tuyệt đối)
- **Ý chính cần nói:**
  - Với M = 1 đa giác Q1: `bbox + vectorized` (0.0029s) NHANH NHẤT, vượt quét vector hóa thuần (0.0178s), H3+refine (0.0688s), STRtree tổng (0.1676s) và Sedona (0.2368s).
  - Tác động của lọc MBR (`bbox + vectorized`): nhanh hơn quét vector hóa thuần ~7.4× ở M = 1,000 (2.5357s vs 18.6872s) mà KHÔNG cần dựng cây chỉ mục.
  - Điểm hòa vốn của STRtree (dựng TB 0.1599s + query) so với `bbox + vectorized`: M = 300 (0.5555s vs 0.7541s, 1.36×; lên 1.69× tại M = 3,000).
  - Apache Sedona trên 1 máy (local[8]): không thắng ở bất kỳ mức M <= 3,000 nào trên 1 máy (10.5737s vs 7.6349s tại M = 3,000) do chi phí lập lịch Spark/JVM.
- **Trình chiếu hình:** Chỉ trực tiếp lên `figures/multi_polygon_breakeven_loglog.png` và giải thích các đường/màu nổi bật.

## Slide 14 (13:30–14:20) — Hướng dẫn Lựa chọn Công cụ Dựa trên Điểm Hòa vốn Đo được
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Cây quyết định thực tiễn cho kỹ sư dữ liệu không gian
- **Ý chính cần nói:**
  - Gán ô nội đô, không cần hệ mã toàn cầu, ưu tiên tốc độ tối đa → Lưới vuông Lat/Lng (vector hóa NumPy / biểu thức Spark).
  - Cần 6 hàng xóm cách đều (lan truyền không gian), gom/tách đa mức hoặc nhất quán toàn cầu → Uber H3 (hoặc Google S2 nếu cần bao hàm cha–con chính xác).
  - Spatial join trên 1 máy với M nhỏ (M ≤ 100) → Lọc MBR (`bbox`) + quét vector hóa C (rẻ, không cần dựng cây).
  - Spatial join trên 1 máy với M lớn (M ≥ 300, điểm hòa vốn đo được) hoặc truy vấn lặp lại → R-Tree cục bộ (`STRtree`) / H3 filter + boundary refine.
  - Dữ liệu vượt RAM 1 máy hoặc cần xử lý cụm phân tán → Apache Sedona trên Spark (QuadTree/KDB-Tree partitioning + R-Tree cục bộ).

## Slide 15 (14:20–15:00) — Kết luận & Tài liệu Tham khảo
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** 3 bài học cốt lõi & nguồn kiểm chứng Crossref
- **Ý chính cần nói:**
  - 1) Độ phủ & độ đều diện tích ở quy mô thành phố phụ thuộc kích thước ô hơn là hình dạng; giá trị thật của H3 là 6 hàng xóm cách đều, phân cấp và chuẩn toàn cầu.
  - 2) Cơ chế filter-and-refine bằng MBR (`bbox + vectorized`) đem lại phần tăng tốc chính (~7.4×); cây R-Tree chỉ thắng khi M lên hàng trăm–nghìn (M ≥ 300); Sedona dành cho quy mô vượt RAM 1 máy.
  - 3) Đánh giá công bằng đòi hỏi baseline mạnh nhất (gồm tối ưu rẻ không cần cây) và kiểm soát yếu tố gây nhiễu (diện tích ô, ngôn ngữ vòng lặp).
  - Tài liệu chính: Guttman (1984, DOI 10.1145/602259.602266) · Morton (1966) · Niemeyer (2008, geohash.org) · S2 (s2geometry.io) · Brodsky (2018, h3geo.org) · Yu et al. (SIGSPATIAL 2015, DOI 10.1145/2820783.2820860; GeoInformatica 2018/2019, DOI 10.1007/s10707-018-0330-9).
