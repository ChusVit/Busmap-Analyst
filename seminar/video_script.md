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
  - Chủ đề độc lập với 10 bài giảng chính khóa (_Intro_, trang 16)
  - Trọng tâm: đánh đổi hình học, lọc MBR và điểm hòa vốn chỉ mục trên dữ liệu GPS thật.
  - Mở đầu giới thiệu đề tài seminar và câu hỏi trung tâm: khi có hàng trăm triệu ping GPS quỹ đạo, làm sao lập chỉ mục hiệu quả và khi nào chỉ mục thực sự vượt quét tuần tự.

## Slide 2 (00:45–01:45) — Bài toán: Vì sao cần Chỉ mục Không gian cho 103 Triệu Ping?
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Bối cảnh dữ liệu quỹ đạo lớn từ Mini-project xe buýt TP.HCM
- **Ý chính cần nói:**
  - Dữ liệu thật: 103,022,631 ping thô (98,339,279 sau dedup), 528 xe, 51 ngày đủ.
  - 3 tác vụ không gian cốt lõi: gán điểm vào ô lưới, truy vấn hàng xóm k-ring, spatial join với M đa giác.
  - Thử nghiệm mở rộng từ M = 1 đa giác Quận 1 (7 đỉnh) đến M = 3,000 buffer bán kính 300 m quanh M ping ngẫu nhiên.
  - Quét tuần tự O(N × M) bùng nổ khi M tăng → cần lọc MBR và chỉ mục phù hợp.
  - Nhấn mạnh chỉ dùng mini-project làm bối cảnh dữ liệu; seminar không lặp lại RQ1–RQ4 mà tập trung sâu vào cấu trúc dữ liệu không gian.

## Slide 3 (01:45–02:45) — Phân biệt Phạm vi: Khác gì Bài 3 (LSH) & Bài 9 (k-NN Graph)?
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Ranh giới rõ ràng với 10 bài giảng chính khóa CO5135
- **Ý chính cần nói:**
  - Bài 3 — LSH (slide3-lsh-2026.pdf p. 12–13, 38–62): băm xác suất cho không gian NHIỀU CHIỀU; chỉ nhắc Haversine/Manhattan như độ đo.
  - Bài 9 — k-NN Graph (Graph_2024.pdf p. 34–40): xây đồ thị láng giềng xấp xỉ NN-Descent tổng quát.
  - Seminar này — Spatial Indexing 2D / Cầu: phân hoạch TẤT ĐỊNH (Geohash, S2, H3) và cây R-Tree/QuadTree cho truy vấn vùng chính xác.
  - Không gọi Geohash/S2/H3 là LSH; không dạy lại Spark/RDD cơ bản của Bài 2.
  - Giải thích rõ cho hội đồng thấy 0 trang trùng lặp với 10 bài giảng đã học.

## Slide 4 (02:45–03:45) — Lưới vuông Lat/Lng: Ưu điểm & Bất đối xứng Hàng xóm
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Đối chiếu lý thuyết với số đo thực tế tại TP.HCM
- **Ý chính cần nói:**
  - Gán ô O(1): `floor((lat - lat_min) / 0.0025°)` — không cần thư viện ngoài.
  - Ở quy mô TP.HCM, diện tích gần như không méo (`max/min = 1.0014`); biến dạng cos(lat) chỉ lớn khi trải nhiều vĩ độ.
  - Hạn chế thực tế: 4 ô cạnh cách d, 4 ô góc chéo cách √2·d; không có phân cấp 64-bit toàn cầu.
  - Chỉ vào hình bên phải: ô vuông có 2 khoảng cách tâm khác nhau (d và √2·d ≈ 1.41d), còn lục giác H3 có 6 hàng xóm cách đều d.
- **Trình chiếu hình:** Chỉ trực tiếp lên `figures/square_vs_hex_neighbors.png` và giải thích chi tiết.

## Slide 5 (03:45–04:45) — Geohash: Đường cong Z-Order (Morton) & Mã Base32
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Mã hóa 2D → 1D đơn giản cho B-Tree và NoSQL
- **Ý chính cần nói:**
  - Chia đôi luân phiên kinh độ / vĩ độ → trộn bit (Z-order, Morton 1966) → mã Base32 (Niemeyer 2008).
  - Ưu điểm: chuỗi 1D có tính tiền tố phân cấp, tận dụng trực tiếp B-Tree prefix scan.
  - Hạn chế: đứt gãy tại biên (2 điểm sát nhau có tiền tố khác hẳn → phải kiểm thêm 8 ô kề).
  - Ô chữ nhật bị méo tỷ lệ ngang/dọc theo cos(lat) khi mở rộng nhiều vĩ độ.
  - Nêu ví dụ kinh điển: hai điểm nằm hai bên đường xích đạo hoặc kinh tuyến chia đôi tuy cách nhau vài mét nhưng mã Geohash khác ngay ký tự đầu.

## Slide 6 (04:45–05:45) — Google S2: Khối Lập phương Cầu & Đường cong Hilbert
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Bảo toàn tính cục bộ và quan hệ cha–con chính xác toàn cầu
- **Ý chính cần nói:**
  - Chiếu mặt cầu lên 6 mặt khối lập phương + chia tứ phân qua 31 mức (level 0–30, khóa 64-bit).
  - Đường cong Hilbert loại bỏ các bước nhảy dài cắt ngang biên của Z-order (xem hình 8×8).
  - Quan hệ cha–con chính xác tuyệt đối; hỗ trợ region covering bằng các khoảng `[min_id, max_id]`.
  - Chỉ trực tiếp lên hình 8×8: đường nét đứt màu đỏ ở Z-order là các bước nhảy dài làm mất tính cục bộ, trong khi Hilbert đi liền mạch từng bước bằng 1.
- **Trình chiếu hình:** Chỉ trực tiếp lên `figures/zorder_vs_hilbert_8x8.png` và giải thích chi tiết.

## Slide 7 (05:45–06:45) — Uber H3: Lưới Lục giác Phân cấp trên Khối 20 Mặt
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Cấu trúc đẳng hướng tối ưu cho bài toán di chuyển đô thị
- **Ý chính cần nói:**
  - Chiếu cầu lên khối nhị thập diện (icosahedron), lát lục giác (+12 ngũ giác), 16 mức (res 0–15, tỷ lệ diện tích 7:1).
  - Ưu điểm thật: 6 hàng xóm cách tâm đều nhau, phân cấp mượt (res 9 ↔ res 8), chuẩn toàn cầu 64-bit.
  - Lưu ý số đo TP.HCM: `max/min = 1.0037` (tương đương lưới vuông `1.0014` ở nội đô).
  - Đánh đổi: quan hệ cha–con xấp xỉ (aperture 7) — biên ô con không lồng khít tuyệt đối trong ô cha.
  - Nhấn mạnh sự trung thực: ở quy mô nội đô, H3 không hơn lưới vuông về độ đều diện tích; lợi thế thật của H3 là 6 hàng xóm đều và phân cấp toàn cầu.

## Slide 8 (06:45–07:45) — Bảng So sánh & Đánh đổi: Lat/Lng vs Geohash vs S2 vs H3
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Đối chiếu 6 tiêu chí kiến trúc cốt lõi
- **Ý chính cần nói:**
  - Đi nhanh từng hàng trong bảng để tóm gọn đánh đổi giữa 4 hệ lưới trước khi sang xử lý hình học vector phân tán với Apache Sedona.

## Slide 9 (07:45–09:00) — Apache Sedona (GeoSpark): Spatial Join Phân tán trên Spark
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Mở rộng hình học OGC, phân hoạch chống lệch & Filter-and-Refine
- **Ý chính cần nói:**
  - Hỗ trợ hình học vector chuẩn OGC (`ST_Point`, `ST_GeomFromText`, `ST_Contains`, `ST_Intersects`) trên Spark.
  - Spatial Partitioning (QuadTree / KDB-Tree) chống lệch dữ liệu giữa các executor.
  - Filter-and-Refine: R-Tree cục bộ (Guttman 1984) lọc MBR trước khi kiểm hình học chính xác.
  - Mục tiêu kiến trúc: xử lý dữ liệu không gian vượt RAM 1 máy (Yu et al. 2015, 2018/2019).
  - Đi theo 4 bước của sơ đồ bên phải: Spatial Partitioning → Local R-Tree → Filter MBR → Refine chính xác.
- **Trình chiếu hình:** Chỉ trực tiếp lên `figures/sedona_filter_refine_arch.png` và giải thích chi tiết.

## Slide 10 (09:00–10:00) — Thiết kế Thực nghiệm Công bằng trên Dữ liệu TP.HCM
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Máy đo: Apple M5 (10 cores, 16.0 GB RAM) · TB 3 lần chạy
- **Ý chính cần nói:**
  - Bài đo (i) — Ngày thường chuẩn 2025-04-01 (1,926,819 pings, 0 outage): cô lập diện tích ô bằng lưới vuông `0.003156°` cùng diện tích H3 res 9.
  - Bài đo (ii) — Ngày sự kiện Tổng duyệt 2025-04-27 (1,888,273 pings, 0 outage): join 1 đa giác Quận 1 với baseline mạnh nhất `bbox + vectorized`.
  - Bài đo (iv) — Điểm hòa vốn nhiều đa giác (`M ∈ {1, 10, 100, 300, 1000, 3000}`, buffer 300 m, `seed=42`).
  - Phiên bản ghim: `h3==4.5.1`, `shapely==2.2.0`, `apache-sedona==1.9.1`.
  - Nhấn mạnh 2 nguyên tắc công bằng: (1) đo gán ô cùng ngôn ngữ vòng lặp Python và cô lập diện tích ô; (2) đặt baseline mạnh nhất `bbox + vectorized` không cần cây.

## Slide 11 (10:00–11:15) — Kết quả Demo (i): Lưới vuông vs H3 & Kiểm soát Diện tích
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Ngày thường chuẩn 2025-04-01 (1,926,819 pings, 0 outage)
- **Ý chính cần nói:**
  - Cô lập biến diện tích: vuông cùng diện tích đạt 73.71% vs H3 res 9 đạt 73.85% (chênh +0.14 điểm %) → độ phủ tăng chủ yếu do Ô TO HƠN.
  - Độ phủ ở đây tính trên mọi ping sạch ngày 01/04 (khác chỉ số (i') = 74.64% của báo cáo mini-project).
  - Đọc kỹ bảng 4 hàng: cùng vòng lặp Python, lưới vuông (0.0850s) nhanh hơn H3 res 9 (0.5200s) khoảng 6.1×; còn nếu dùng NumPy vector hóa thì chỉ 0.0089s.

## Slide 12 (11:15–12:15) — Phủ Lưới Vuông vs H3 Res 9 trên Đa giác Quận 1
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Ngày sự kiện Tổng duyệt 2025-04-27 · Mọi cách chính xác khớp 15,836 pings
- **Ý chính cần nói:**
  - Đa giác Q1: Vuông 28 ô trong / 31 ô biên · H3 res 9 16 ô trong / 23 ô biên.
  - H3 polyfill thuần (bỏ refine biên) sai lệch 9,412 ping biên → bắt buộc phải có bước refine.
  - Chi tiết đọc trong lời nói: tại M = 1 đa giác Q1 ngày 2025-04-27 (1,888,273 pings), `bbox + vectorized` chỉ mất 0.0029s (nhanh nhất). Mọi phương pháp chính xác cùng ra 15,836 pings. Nếu chỉ dùng H3 res 9 polyfill thuần (30 ô) mà bỏ bước refine trên 23 ô biên màu cam, kết quả trả về 21,312 pings: lệch +5,476 gồm 7,444 dương tính giả ngoài đa giác và 1,968 âm tính giả bên trong.
- **Trình chiếu hình:** Chỉ trực tiếp lên `figures/q1_square_vs_h3_grid.png` và giải thích chi tiết.

## Slide 13 (12:15–13:30) — Điểm Hòa vốn Spatial Join theo Số Đa giác M
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Ngày sự kiện 2025-04-27 · Khớp tuyệt đối 100% số cặp (ping, polygon) ở mọi M
- **Ý chính cần nói:**
  - Lọc MBR (`bbox + vec`) mang lại tăng tốc chính (~7.4× ở M = 1,000); `STRtree` tổng thắng từ M = 300 (1.36× → 1.69× ở M = 3,000).
  - Apache Sedona trên 1 máy (`local[8]`): không thắng ở bất kỳ mức M ≤ 3,000 nào trên 1 máy do chi phí lập lịch Spark/JVM.
  - Đọc chi tiết từng mốc trên biểu đồ log-log: tại M=1 (10 vs 1), M=10 (0.0239s), M=100 (0.2447s), `bbox + vectorized` vẫn nhanh hơn STRtree tổng (dựng cây TB 0.1599s). Từ điểm hòa vốn M=300 (6,536,643 cặp), STRtree tổng (0.5555s) vượt `bbox + vec` (0.7541s), và đến M=3,000 (70,142,159 cặp) nhanh hơn 1.69× (4.5201s vs 7.6349s). Riêng nếu cây đã dựng sẵn, phần query của STRtree thắng ngay từ M=10 (0.0125s vs 0.0239s, 1.91×).
- **Trình chiếu hình:** Chỉ trực tiếp lên `figures/multi_polygon_breakeven_loglog.png` và giải thích chi tiết.

## Slide 14 (13:30–14:20) — Hướng dẫn Lựa chọn Công cụ Dựa trên Điểm Hòa vốn
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** Khuyến nghị thực tiễn bám sát kết quả đo
- **Ý chính cần nói:**
  - Gán ô 1 thành phố, ưu tiên tốc độ → Lưới vuông Lat/Lng; cần 6 hàng xóm đều / phân cấp toàn cầu → Uber H3 (hoặc S2 nếu cần cha–con chính xác).
  - Spatial join 1 máy, M nhỏ (M ≤ 100) → Lọc MBR (`bbox`) + quét vector hóa (rẻ, không cần cây).
  - Spatial join 1 máy, M ≥ 300 (hoặc cây dựng sẵn tái sử dụng: phần query thắng từ M = 10 với 1.91×) → R-Tree cục bộ (`STRtree`).
  - Dữ liệu vượt RAM 1 máy / cần chạy cụm Spark phân tán → Apache Sedona (KDB-Tree partitioning + R-Tree cục bộ).
  - Lưu ý: không khuyến nghị H3 filter+refine cho M ≥ 300 vì bài đo chỉ kiểm nghiệm H3 ở M = 1.

## Slide 15 (14:20–15:00) — Kết luận & Tài liệu Tham khảo
- **Người trình bày:** `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`
- **Mục tiêu slide:** 3 thông điệp chính & nguồn xác thực Crossref
- **Ý chính cần nói:**
  - 1) Giá trị thật của H3 ở đô thị là 6 hàng xóm cách đều & phân cấp toàn cầu — không phải độ đều diện tích hay độ phủ.
  - 2) Lọc MBR (`bbox + vec`) mang lại phần tăng tốc chính (~7.4×); R-Tree thắng từ M = 300; Sedona dành cho quy mô vượt RAM.
  - 3) Đánh giá công bằng bắt buộc gồm baseline rẻ không cần cây và kiểm soát diện tích ô.
  - Nguồn: Guttman (1984) · Morton (1966) · Niemeyer (2008, geohash.org) · S2 (s2geometry.io) · Brodsky (2018, h3geo.org) · Yu et al. (SIGSPATIAL 2015; GeoInformatica 2018/2019).
  - Cảm ơn giảng viên và hội đồng đã lắng nghe; mời đặt câu hỏi.
