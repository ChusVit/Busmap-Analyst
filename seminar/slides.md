# Seminar CO5135 — Spatial Indexing cho Dữ liệu Quỹ đạo Lớn (15 slides)

## Slide 1: Spatial Indexing cho Dữ liệu Quỹ đạo Lớn
*Geohash vs Google S2 vs Uber H3 và Apache Sedona trên Spark · CO5135 Big Data*

- Giảng viên hướng dẫn: [GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]
- Nhóm thực hiện: [PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]
- Chủ đề độc lập với 10 bài giảng chính khóa (_Intro_, trang 16)
- Trọng tâm: đánh đổi hình học, lọc MBR và điểm hòa vốn chỉ mục trên dữ liệu GPS thật.

> Nguồn: seminar/README.md (_Intro_ trang 16) · seminar/OUTLINE.md

---

## Slide 2: Bài toán: Vì sao cần Chỉ mục Không gian cho 103 Triệu Ping?
*Bối cảnh dữ liệu quỹ đạo lớn từ Mini-project xe buýt TP.HCM*

- Dữ liệu thật: 103,022,631 ping thô (98,339,279 sau dedup), 528 xe, 51 ngày đủ.
- 3 tác vụ không gian cốt lõi: gán điểm vào ô lưới, truy vấn hàng xóm k-ring, spatial join với M đa giác.
- Thử nghiệm mở rộng từ M = 1 đa giác Quận 1 (7 đỉnh) đến M = 3,000 buffer bán kính 300 m quanh M ping ngẫu nhiên.
- Quét tuần tự O(N × M) bùng nổ khi M tăng → cần lọc MBR và chỉ mục phù hợp.

> Nguồn: results/01_data_profile.json · results/seminar/ss2a_spatial_benchmark.json

---

## Slide 3: Phân biệt Phạm vi: Khác gì Bài 3 (LSH) & Bài 9 (k-NN Graph)?
*Ranh giới rõ ràng với 10 bài giảng chính khóa CO5135*

- Bài 3 — LSH (slide3-lsh-2026.pdf p. 12–13, 38–62): băm xác suất cho không gian NHIỀU CHIỀU; chỉ nhắc Haversine/Manhattan như độ đo.
- Bài 9 — k-NN Graph (Graph_2024.pdf p. 34–40): xây đồ thị láng giềng xấp xỉ NN-Descent tổng quát.
- Seminar này — Spatial Indexing 2D / Cầu: phân hoạch TẤT ĐỊNH (Geohash, S2, H3) và cây R-Tree/QuadTree cho truy vấn vùng chính xác.
- Không gọi Geohash/S2/H3 là LSH; không dạy lại Spark/RDD cơ bản của Bài 2.

> Nguồn: seminar/lecture_coverage.md · seminar/topic_overlap_check.md

---

## Slide 4: Lưới vuông Lat/Lng: Ưu điểm & Bất đối xứng Hàng xóm
*Đối chiếu lý thuyết với số đo thực tế tại TP.HCM*

- Gán ô O(1): `floor((lat - lat_min) / 0.0025°)` — không cần thư viện ngoài.
- Ở quy mô TP.HCM, diện tích gần như không méo (`max/min = 1.0014`); biến dạng cos(lat) chỉ lớn khi trải nhiều vĩ độ.
- Hạn chế thực tế: 4 ô cạnh cách d, 4 ô góc chéo cách √2·d; không có phân cấp 64-bit toàn cầu.

![Lưới vuông Lat/Lng: Ưu điểm & Bất đối xứng Hàng xóm](figures/square_vs_hex_neighbors.png)

> Nguồn: config/project.yaml · results/seminar/ss2a_spatial_benchmark.json

---

## Slide 5: Geohash: Đường cong Z-Order (Morton) & Mã Base32
*Mã hóa 2D → 1D đơn giản cho B-Tree và NoSQL*

- Chia đôi luân phiên kinh độ / vĩ độ → trộn bit (Z-order, Morton 1966) → mã Base32 (Niemeyer 2008).
- Ưu điểm: chuỗi 1D có tính tiền tố phân cấp, tận dụng trực tiếp B-Tree prefix scan.
- Hạn chế: đứt gãy tại biên (2 điểm sát nhau có tiền tố khác hẳn → phải kiểm thêm 8 ô kề).
- Ô chữ nhật bị méo tỷ lệ ngang/dọc theo cos(lat) khi mở rộng nhiều vĩ độ.

> Nguồn: Niemeyer (2008, geohash.org) · Morton (1966)

---

## Slide 6: Google S2: Khối Lập phương Cầu & Đường cong Hilbert
*Bảo toàn tính cục bộ và quan hệ cha–con chính xác toàn cầu*

- Chiếu mặt cầu lên 6 mặt khối lập phương + chia tứ phân qua 31 mức (level 0–30, khóa 64-bit).
- Đường cong Hilbert loại bỏ các bước nhảy dài cắt ngang biên của Z-order (xem hình 8×8).
- Quan hệ cha–con chính xác tuyệt đối; hỗ trợ region covering bằng các khoảng `[min_id, max_id]`.

![Google S2: Khối Lập phương Cầu & Đường cong Hilbert](figures/zorder_vs_hilbert_8x8.png)

> Nguồn: Google S2 Geometry Documentation (s2geometry.io)

---

## Slide 7: Uber H3: Lưới Lục giác Phân cấp trên Khối 20 Mặt
*Cấu trúc đẳng hướng tối ưu cho bài toán di chuyển đô thị*

- Chiếu cầu lên khối nhị thập diện (icosahedron), lát lục giác (+12 ngũ giác), 16 mức (res 0–15, tỷ lệ diện tích 7:1).
- Ưu điểm thật: 6 hàng xóm cách tâm đều nhau, phân cấp mượt (res 9 ↔ res 8), chuẩn toàn cầu 64-bit.
- Lưu ý số đo TP.HCM: `max/min = 1.0037` (tương đương lưới vuông `1.0014` ở nội đô).
- Đánh đổi: quan hệ cha–con xấp xỉ (aperture 7) — biên ô con không lồng khít tuyệt đối trong ô cha.

> Nguồn: Brodsky (2018, h3geo.org) · results/seminar/ss2a_spatial_benchmark.json

---

## Slide 8: Bảng So sánh & Đánh đổi: Lat/Lng vs Geohash vs S2 vs H3
*Đối chiếu 6 tiêu chí kiến trúc cốt lõi*

| Tiêu chí | Lưới vuông Lat/Lng | Geohash | Google S2 | Uber H3 |
|---|---|---|---|---|
| Hình dạng ô | Chữ nhật (độ) | Chữ nhật (độ) | Tứ giác cầu | Lục giác (+12 ngũ giác) |
| Phép chiếu & đường cong | Phẳng · 2 chỉ số | Phẳng · Z-order | Lập phương · Hilbert | 20 mặt · Trục lục giác |
| Mức phân giải | 1 mức cố định | Theo độ dài chuỗi | 31 mức (0–30) | 16 mức (0–15) |
| Quan hệ cha–con | Không tự nhiên | Chính xác | Chính xác | Xấp xỉ (aperture 7) |
| Hàng xóm kề | 4 cạnh d + 4 chéo √2·d | 4 cạnh + 4 chéo | 4 cạnh | 6 cạnh cách đều d |
| Độ đều diện tích (đo tại TP.HCM) | max/min = 1.0014 | như lưới vuông (cùng phép chia lat/lng) | chưa đo | max/min = 1.0037 (đo tại TP.HCM) |


> Nguồn: Niemeyer (2008) · s2geometry.io · h3geo.org · results/seminar/ss2a_spatial_benchmark.json

---

## Slide 9: Apache Sedona (GeoSpark): Spatial Join Phân tán trên Spark
*Mở rộng hình học OGC, phân hoạch chống lệch & Filter-and-Refine*

- Hỗ trợ hình học vector chuẩn OGC (`ST_Point`, `ST_GeomFromText`, `ST_Contains`, `ST_Intersects`) trên Spark.
- Spatial Partitioning (QuadTree / KDB-Tree) chống lệch dữ liệu giữa các executor.
- Filter-and-Refine: R-Tree cục bộ (Guttman 1984) lọc MBR trước khi kiểm hình học chính xác.
- Mục tiêu kiến trúc: xử lý dữ liệu không gian vượt RAM 1 máy (Yu et al. 2015, 2018/2019).

![Apache Sedona (GeoSpark): Spatial Join Phân tán trên Spark](figures/sedona_filter_refine_arch.png)

> Nguồn: Guttman (1984) · Yu et al. (2015, 2018/2019) · sedona.apache.org

---

## Slide 10: Thiết kế Thực nghiệm Công bằng trên Dữ liệu TP.HCM
*Máy đo: Apple M5 (10 cores, 16.0 GB RAM) · TB 3 lần chạy*

- Bài đo (i) — Ngày thường chuẩn 2025-04-01 (1,926,819 pings, 0 outage): cô lập diện tích ô bằng lưới vuông `0.003156°` cùng diện tích H3 res 9.
- Bài đo (ii) — Ngày sự kiện Tổng duyệt 2025-04-27 (1,888,273 pings, 0 outage): join 1 đa giác Quận 1 với baseline mạnh nhất `bbox + vectorized`.
- Bài đo (iv) — Điểm hòa vốn nhiều đa giác (`M ∈ {1, 10, 100, 300, 1000, 3000}`, buffer 300 m, `seed=42`).
- Phiên bản ghim: `h3==4.5.1`, `shapely==2.2.0`, `apache-sedona==1.9.1`.

> Nguồn: results/seminar/ss2a_spatial_benchmark.json (git_sha=e902e79)

---

## Slide 11: Kết quả Demo (i): Lưới vuông vs H3 & Kiểm soát Diện tích
*Ngày thường chuẩn 2025-04-01 (1,926,819 pings, 0 outage)*

| Hệ lưới | Số ô có dữ liệu | Diện tích trung vị (km²) | ≥ 2 xe / slot 15p | Gán ô (Py-loop / NumPy) |
|---|---|---|---|---|
| Vuông 0.0025° | 2,636 | 0.0759 | 71.01% | 0.0850s / 0.0089s |
| Vuông cùng diện tích (0.003156°) | 1,976 | 0.1209 | 73.71% | 0.0824s / 0.0039s |
| Uber H3 Res 9 (gần nhất) | 1,936 | 0.1209 | 73.85% | 0.5200s / — |
| Uber H3 Res 8 | 508 | 0.8466 | 80.04% | 0.4897s / — |

- Cô lập biến diện tích: vuông cùng diện tích đạt 73.71% vs H3 res 9 đạt 73.85% (chênh +0.14 điểm %) → độ phủ tăng chủ yếu do Ô TO HƠN.
- Độ phủ ở đây tính trên mọi ping sạch ngày 01/04 (khác chỉ số (i') = 74.64% của báo cáo mini-project).

> Nguồn: results/seminar/ss2a_spatial_benchmark.json · results/03_coverage.json

---

## Slide 12: Phủ Lưới Vuông vs H3 Res 9 trên Đa giác Quận 1
*Ngày sự kiện Tổng duyệt 2025-04-27 · Mọi cách chính xác khớp 15,836 pings*

- Đa giác Q1: Vuông 28 ô trong / 31 ô biên · H3 res 9 16 ô trong / 23 ô biên.
- H3 polyfill thuần (bỏ refine biên) sai lệch 9,412 ping biên → bắt buộc phải có bước refine.

![HERO: Phủ Lưới Vuông vs H3 Res 9 trên Đa giác Quận 1](figures/q1_square_vs_h3_grid.png)

> Nguồn: seminar/figures/q1_square_vs_h3_grid.png · results/seminar/ss2a_spatial_benchmark.json

---

## Slide 13: Điểm Hòa vốn Spatial Join theo Số Đa giác M
*Ngày sự kiện 2025-04-27 · Khớp tuyệt đối 100% số cặp (ping, polygon) ở mọi M*

- Lọc MBR (`bbox + vec`) mang lại tăng tốc chính (~7.4× ở M = 1,000); `STRtree` tổng thắng từ M = 300 (1.36× → 1.69× ở M = 3,000).
- Apache Sedona trên 1 máy (`local[8]`): không thắng ở bất kỳ mức M ≤ 3,000 nào trên 1 máy do chi phí lập lịch Spark/JVM.

![HERO: Điểm Hòa vốn Spatial Join theo Số Đa giác M](figures/multi_polygon_breakeven_loglog.png)

> Nguồn: seminar/figures/multi_polygon_breakeven_loglog.png · results/seminar/ss2a_spatial_benchmark.json

---

## Slide 14: Hướng dẫn Lựa chọn Công cụ Dựa trên Điểm Hòa vốn
*Khuyến nghị thực tiễn bám sát kết quả đo*

- Gán ô 1 thành phố, ưu tiên tốc độ → Lưới vuông Lat/Lng; cần 6 hàng xóm đều / phân cấp toàn cầu → Uber H3 (hoặc S2 nếu cần cha–con chính xác).
- Spatial join 1 máy, M nhỏ (M ≤ 100) → Lọc MBR (`bbox`) + quét vector hóa (rẻ, không cần cây).
- Spatial join 1 máy, M ≥ 300 (hoặc cây dựng sẵn tái sử dụng: phần query thắng từ M = 10 với 1.91×) → R-Tree cục bộ (`STRtree`).
- Dữ liệu vượt RAM 1 máy / cần chạy cụm Spark phân tán → Apache Sedona (KDB-Tree partitioning + R-Tree cục bộ).

> Nguồn: results/seminar/ss2a_spatial_benchmark.json · Yu et al. (2018/2019)

---

## Slide 15: Kết luận & Tài liệu Tham khảo
*3 thông điệp chính & nguồn xác thực Crossref*

- 1) Giá trị thật của H3 ở đô thị là 6 hàng xóm cách đều & phân cấp toàn cầu — không phải độ đều diện tích hay độ phủ.
- 2) Lọc MBR (`bbox + vec`) mang lại phần tăng tốc chính (~7.4×); R-Tree thắng từ M = 300; Sedona dành cho quy mô vượt RAM.
- 3) Đánh giá công bằng bắt buộc gồm baseline rẻ không cần cây và kiểm soát diện tích ô.
- Nguồn: Guttman (1984) · Morton (1966) · Niemeyer (2008, geohash.org) · S2 (s2geometry.io) · Brodsky (2018, h3geo.org) · Yu et al. (SIGSPATIAL 2015; GeoInformatica 2018/2019).

> Nguồn: CO5135 Track S Seminar · Crossref-verified references

---
