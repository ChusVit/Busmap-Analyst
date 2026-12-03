# Dàn ý Seminar CO5135 (SS.1): Spatial Indexing cho Dữ liệu Quỹ đạo Lớn

> **Chủ đề đã chốt (Phương án A):** *Spatial Indexing cho dữ liệu quỹ đạo lớn: Geohash vs H3 vs S2 và Apache Sedona trên Spark*  
> **Căn cứ hợp lệ:** `_Intro_Big data_2026-2027-HK1 (IMP).pdf`, **trang 16** (*"Topics are different from 10 lectures"* & *"Topic can be got from mini-project"*).  
> **Quy mô dự kiến:** **15 slide** (~15–18 phút trình bày + demo định lượng trên dữ liệu thật của mini-project).  
> **Ràng buộc phạm vi:** Không dạy lại kiến trúc Spark/RDD cơ bản (thuộc Bài 2); không gọi Geohash/H3 là LSH; có 1 slide riêng phân biệt với Bài 3 (LSH) và Bài 9 (k-NN Graph).

---

## Cấu trúc 15 Slide

### Slide 1 — Trang bìa & Mục tiêu Seminar
- **Nội dung:** Tên chủ đề, môn học CO5135 Big Data, nhóm thực hiện *(placeholder chờ điền từ `team.yaml`)*, mục tiêu: trả lời câu hỏi *Làm thế nào lập chỉ mục và truy vấn không gian hiệu quả trên hàng trăm triệu điểm GPS quỹ đạo?*.
- **Nguồn:** `seminar/README.md` (`_Intro_` trang 16), `results/01_data_profile.json`.

### Slide 2 — Bài toán: Vì sao cần Chỉ mục Không gian cho 103 Triệu Ping GPS?
- **Nội dung:** Bối cảnh thực tế từ mini-project TP.HCM (`103,022,631` ping thô, `98,339,279` ping sau dedup, `528` xe buýt, `51` ngày đủ). 3 truy vấn không gian cốt lõi: (1) gán điểm vào ô lưới (point-to-cell aggregation), (2) tìm lân cận $k$-ring để dự báo lan truyền (RQ2), (3) spatial join điểm–đa giác cấm đường Quận 1 (RQ4). Quét tuần tự $O(N \cdot M)$ không thể mở rộng khi số đa giác / quy mô dữ liệu tăng.
- **Nguồn:** `results/01_data_profile.json`, `config/project.yaml`, `results/rq4/rq4_summary.json`.

### Slide 3 — Phân biệt Phạm vi: Khác gì Bài 3 (LSH) & Bài 9 (k-NN Graph)? *(Slide bắt buộc)*
- **Nội dung:** Bảng đối chiếu trực diện 3 hướng tiếp cận:
  - **Bài 3 — LSH** (`slide3-lsh-2026.pdf` p. 12–13, 38–62): băm ngẫu nhiên xác suất cho không gian đặc trưng **nhiều chiều** (văn bản/ảnh); tìm cặp tương đồng gần đúng; chỉ nhắc Haversine/Manhattan ở mức công thức độ đo.
  - **Bài 9 — k-NN Graph / NN-Descent** (`Graph_2024.pdf` p. 34–40): xây dựng đồ thị $k$ láng giềng gần nhất xấp xỉ trên tập điểm tổng quát bằng heuristic *"bạn của bạn"*.
  - **Seminar này — Spatial Indexing 2D/Cầu:** phân hoạch **tất định** (deterministic) bề mặt Trái Đất theo lưới phân cấp (Geohash, S2, H3) hoặc cây bao hình học (R-Tree/QuadTree trên Sedona) để hỗ trợ truy vấn chính xác theo vùng (range/polygon join) và cấu trúc hàng xóm địa lý. **Nhấn mạnh:** Geohash/H3 **không phải** LSH.
- **Nguồn:** `seminar/lecture_coverage.md` (`slide3-lsh-2026.pdf` p. 12–13, `Graph_2024.pdf` p. 34–40), `seminar/topic_overlap_check.md`.

### Slide 4 — Cách tiếp cận Cơ sở: Lưới vuông Lat/Lng & Các Hạn chế
- **Nội dung:** Công thức đang dùng trong mini-project: `floor((lat - lat_min)/step)` với `step = 0.0025°` (≈ 275 m tại vĩ độ TP.HCM $10.8^\circ\text{N}$). Ưu điểm: cực nhanh $O(1)$, không phụ thuộc thư viện ngoài. 3 hạn chế hình học: (1) biến dạng diện tích theo $\cos(\text{lat})$ khi mở rộng vĩ độ, (2) **2 khoảng cách hàng xóm khác nhau** (4 cạnh kề cách $d$, 4 góc chéo cách $\sqrt{2}d$), (3) không có cấu trúc phân cấp tự nhiên theo một khóa 1 chiều để gom/tách độ phân giải.
- **Nguồn:** `config/project.yaml`, `pipelines/common/cleaning.py` (`cell_id_expr`), `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 5 — Geohash: Đường cong Z-Order (Morton) & Mã Base32
- **Nội dung:** Cơ chế chia đôi luân phiên kinh độ / vĩ độ → trộn bit (bit interleaving) tạo đường cong **Z-order (Morton)** → mã hóa **Base32** (chuỗi ký tự có tính tiền tố phân cấp: `w3gv...`). Ưu điểm: lưu dạng chuỗi/số nguyên 1D, truy vấn tiền tố bằng B-Tree chuẩn. Hạn chế cốt lõi: **edge/boundary discontinuity** (2 điểm sát nhau qua ranh giới chia đôi có tiền tố hoàn toàn khác nhau, cần truy vấn 8 ô lân cận) và hình chữ nhật méo tỷ lệ theo vĩ độ.
- **Nguồn:** Niemeyer (2008), Morton (1966).

### Slide 6 — Google S2: Đường cong Hilbert trên Khối Lập phương Cầu
- **Nội dung:** Cách S2 giải quyết biến dạng chiếu phẳng & nhảy biên của Geohash: chiếu mặt cầu Trái Đất lên **6 mặt khối lập phương** (cube projection với biến đổi phi tuyến giảm méo diện tích) → chia tứ phân (quadtree, 30 mức độ phân giải từ toàn mặt đến $\sim 1\text{ cm}^2$) → đánh chỉ số 1D bằng **đường cong Hilbert** (bảo toàn tính cục bộ tốt hơn Z-order) thành khóa 64-bit `S2CellId`. Điểm mạnh: phủ vùng (region covering) bằng tập các khoảng `[min_id, max_id]` tối ưu cho Bigtable/NoSQL.
- **Nguồn:** Google S2 Geometry Documentation (`https://s2geometry.io/`).

### Slide 7 — Uber H3: Lưới Lục giác Phân cấp trên Khối Nhị thập diện (Icosahedron)
- **Nội dung:** Chiếu mặt cầu lên khối **20 mặt (icosahedron)** → lát gạch bằng **lục giác đều** (cùng đúng 12 ngũ giác tại đỉnh mỗi mức), 16 mức độ phân giải (`res 0` → `res 15`, tỷ lệ diện tích xấp xỉ $7:1$ giữa hai mức liên tiếp), định danh 64-bit. Điểm mạnh nổi bật cho giao thông đô thị: **đúng 6 hàng xóm cách tâm đều nhau** (loại bỏ bất đối xứng cạnh/chéo của ô vuông khi tính đặc trưng không gian k-ring), độ biến thiên diện tích rất thấp. Đánh đổi: quan hệ cha–con là **xấp xỉ (aperture 7)**, ô con không nằm gọn tuyệt đối trong biên ô cha như S2/Geohash.
- **Nguồn:** Brodsky (2018), Uber H3 Official Docs (`https://h3geo.org/`).

### Slide 8 — Bảng So sánh & Đánh đổi: Lat/Lng Grid vs Geohash vs S2 vs H3
- **Nội dung:** Bảng tổng hợp so sánh theo 7 tiêu chí: hình dạng ô, phép chiếu, đường cong điền đầy, tính bao hàm cha–con (exact vs approximate), số hàng xóm & độ đồng đều khoảng cách, độ méo diện tích theo vĩ độ, trường hợp dùng tối ưu.
- **Nguồn:** Tổng hợp từ Niemeyer (2008), `s2geometry.io`, `h3geo.org`, `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 9 — Từ Chỉ mục Điểm sang Xử lý Phân tán: Apache Sedona (GeoSpark) trên Spark
- **Nội dung:** *(Không lặp lại kiến trúc Spark/RDD cơ bản của Bài 2; chỉ trình bày lớp mở rộng không gian của Sedona.)* Vì sao DGGS (H3/S2) chưa đủ cho hình học phức tạp (đa giác tùy ý, đoạn đường, kiểm tra `ST_Contains` / `ST_Intersects` chính xác): giới thiệu **Apache Sedona** (tiền thân GeoSpark, Yu et al. 2015, 2019):
  - **SpatialRDD / Spatial DataFrame** & kiểu hình học chuẩn OGC (`ST_Point`, `ST_Polygon`, `ST_Contains`).
  - **Spatial Partitioning** chống data skew (phân hoạch phân tán theo mật độ bằng **QuadTree / KDB-Tree** thay vì hash partition ngẫu nhiên).
  - **Local Spatial Indexing** (R-Tree / QuadTree trên từng partition theo Guttman 1984) kết hợp cơ chế **Filter-and-Refine** (lọc nhanh bằng MBR trước khi kiểm hình học chính xác) cho **Distributed Spatial Join**.
- **Nguồn:** Guttman (1984), Yu, Wu & Sarwat (2015), Yu, Zhang & Sarwat (2019), Apache Sedona Docs (`https://sedona.apache.org/`).

### Slide 10 — Thiết kế Thực nghiệm Demo trên Dữ liệu Xe buýt TP.HCM
- **Nội dung:** Mục tiêu 2 bài đo thực tế trên dữ liệu thật của mini-project (tách biệt hoàn toàn pipeline chính):
  - **Bài đo (i) — Ngày thường chuẩn `2025-04-01`** (`1,926,819` pings, 0 slot outage, không lễ/không sự kiện): so lưới vuông `0.0025°` vs **H3 res 8** và **H3 res 9** (số ô, diện tích min/median/max, số hàng xóm, độ phủ $\ge 2$ xe/slot 15 phút, tốc độ gán ô TB $\ge 3$ lần chạy).
  - **Bài đo (ii) — Ngày sự kiện Tổng duyệt `2025-04-27`** *(ghi rõ là ngày sự kiện cấm đường Q1 03–13h, `1,888,273` pings)*: spatial join ping với đa giác cấm đường Quận 1 (quét tuần tự vs có chỉ mục, kiểm khớp tuyệt đối số điểm bên trong đa giác & đo sai lệch biên của H3 polyfill thuần).
- **Nguồn:** `config/project.yaml`, `results/01_outage_slots.csv`, `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 11 — Kết quả Demo (i): Lưới vuông `0.0025°` vs Uber H3 (Res 8 & Res 9) ngày `2025-04-01`
- **Nội dung:** Bảng số liệu định lượng đọc trực tiếp từ `results/seminar/ss2a_spatial_benchmark.json` (diện tích ô `0.0025°` trung vị `0.076 km²` gần nhất với **H3 res 9** trung vị `0.121 km²` tại vĩ độ TP.HCM; so sánh số ô, độ biến thiên diện tích, tỷ lệ cell-slot $\ge 2$ xe, thời gian gán ô). Phân tích đánh đổi độ phân giải không gian vs độ thưa mẫu xe buýt.
- **Nguồn:** `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 12 — Trực quan Hóa: Phủ Lưới Vuông vs Lục giác H3 trên Đa giác Cấm đường Quận 1
- **Nội dung:** Hình bản đồ `seminar/figures/q1_square_vs_h3_grid.png` so trực quan cách lưới vuông `0.0025°` và lục giác H3 res 9 phủ lên đa giác cấm đường Quận 1, chỉ rõ các ô biên cắt qua đa giác và sự khác biệt cấu trúc hàng xóm 6 cạnh đều nhau của H3.
- **Nguồn:** `seminar/figures/q1_square_vs_h3_grid.png`, `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 13 — Kết quả Demo (ii): Spatial Join Đa giác Quận 1 ngày `2025-04-27` (Ngày sự kiện)
- **Nội dung:** Bảng thời gian chạy (trung bình $\ge 3$ lần) và độ chính xác giữa quét tuần tự vs chỉ mục (Apache Sedona trên Spark 3.5.3 / STRtree / H3 polyfill + kiểm biên), khẳng định **khớp tuyệt đối** số ping bên trong đa giác ở các phương pháp chính xác, và lượng hóa sai lệch ở biên nếu chỉ dùng H3 polyfill mà không có bước refine.
- **Nguồn:** `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 14 — Hướng dẫn Lựa chọn: Khi nào Dùng Công cụ Nào?
- **Nội dung:** Cây quyết định / ma trận khuyến nghị thực tiễn cho kỹ sư Big Data:
  - Dữ liệu cục bộ 1 thành phố, cần tốc độ $O(1)$ không phụ thuộc thư viện → **Lat/Lng grid** (như mini-project hiện tại).
  - Lưu khóa 1D trên RDBMS/NoSQL, truy vấn tiền tố đơn giản → **Geohash** (nhỏ) hoặc **Google S2** (toàn cầu, phân cấp chính xác).
  - Phân tích luồng di chuyển đô thị, dự báo k-ring, gom/tách mượt → **Uber H3**.
  - Spatial join quy mô lớn trên đa giác/tuyến đường phức tạp trong hệ sinh thái Spark → **Apache Sedona** (hoặc kết hợp H3 filter + Sedona refine).
- **Nguồn:** Tổng hợp từ tài liệu tham khảo & kết quả thực nghiệm `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 15 — Kết luận & Tài liệu Tham khảo
- **Nội dung:** 3 thông điệp chính rút ra cho hệ thống dữ liệu quỹ đạo lớn + danh sách tài liệu tham khảo xác thực.
- **Nguồn:** Tổng hợp toàn bài seminar.

---

## Tài liệu Tham khảo Chính thức (Đã kiểm tra tên, năm, DOI/URL)

1. **Guttman, A. (1984).** *R-trees: A Dynamic Index Structure for Spatial Searching.* Proceedings of the 1984 ACM SIGMOD International Conference on Management of Data (SIGMOD '84), pp. 47–57. DOI: `https://doi.org/10.1145/602259.602266`
2. **Morton, G. M. (1966).** *A Computer Oriented Geodetic Data Base and a New Technique in File Sequencing.* Technical Report, IBM Ltd., Ottawa, Canada.
3. **Niemeyer, G. (2008).** *Geohash* (public-domain hierarchical spatial encoding). Specification & overview: `https://en.wikipedia.org/wiki/Geohash`
4. **Google S2 Geometry Library.** Official Documentation (Cube-to-sphere projection & Hilbert curve indexing): `https://s2geometry.io/`
5. **Brodsky, I. (2018).** *H3: Uber's Hexagonal Hierarchical Spatial Index.* Uber Engineering Blog (June 2018) & Official H3 Documentation: `https://h3geo.org/`
6. **Yu, J., Wu, J., & Sarwat, M. (2015).** *GeoSpark: A Cluster Computing Framework for Processing Large-Scale Spatial Data.* Proceedings of the 23rd ACM SIGSPATIAL International Conference on Advances in Geographic Information Systems (SIGSPATIAL '15). DOI: `https://doi.org/10.1145/2829550.2829596`
7. **Yu, J., Zhang, Z., & Sarwat, M. (2019).** *Spatial Data Management in Apache Spark: The GeoSpark Perspective and Beyond.* *GeoInformatica*, 23(1), pp. 37–78. DOI: `https://doi.org/10.1007/s10707-018-0330-9` & Apache Sedona Official Documentation: `https://sedona.apache.org/`
