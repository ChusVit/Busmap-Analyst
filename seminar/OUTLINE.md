# Dàn ý Seminar CO5135 (SS.1 / SS.2a-fix): Spatial Indexing cho Dữ liệu Quỹ đạo Lớn

> **Chủ đề đã chốt (Phương án A):** *Spatial Indexing cho dữ liệu quỹ đạo lớn: Geohash vs H3 vs S2 và Apache Sedona trên Spark*  
> **Căn cứ hợp lệ:** `_Intro_Big data_2026-2027-HK1 (IMP).pdf`, **trang 16** (*"Topics are different from 10 lectures"* & *"Topic can be got from mini-project"*).  
> **Quy mô dự kiến:** **15 slide** (~15–18 phút trình bày + demo định lượng trên dữ liệu thật của mini-project).  
> **Ràng buộc phạm vi:** Không dạy lại kiến trúc Spark/RDD cơ bản (thuộc Bài 2); không gọi Geohash/H3 là LSH; có 1 slide riêng phân biệt với Bài 3 (LSH) và Bài 9 (k-NN Graph).

---

## Cấu trúc 15 Slide

### Slide 1 — Trang bìa & Mục tiêu Seminar
- **Nội dung:** Tên chủ đề, môn học CO5135 Big Data, nhóm thực hiện *(placeholder chờ điền từ `team.yaml`)*, mục tiêu: trả lời câu hỏi *Làm thế nào lập chỉ mục và truy vấn không gian hiệu quả trên hàng trăm triệu điểm GPS quỹ đạo, và khi nào chỉ mục thực sự vượt quét tuần tự?*.
- **Nguồn:** `seminar/README.md` (`_Intro_` trang 16), `results/01_data_profile.json`.

### Slide 2 — Bài toán: Vì sao cần Chỉ mục Không gian cho 103 Triệu Ping GPS?
- **Nội dung:** Bối cảnh thực tế từ mini-project TP.HCM (`103,022,631` ping thô, `98,339,279` ping sau dedup, `528` xe buýt, `51` ngày đủ). 3 truy vấn không gian cốt lõi: (1) gán điểm vào ô lưới (point-to-cell aggregation), (2) tìm lân cận $k$-ring để dự báo lan truyền (RQ2 dùng 8 hàng xóm ô vuông), (3) spatial join điểm với $M$ đa giác (từ 1 đa giác cấm đường Q1 trong RQ4 đến $M = 1\text{–}3,000$ vùng buffer bán kính 300 m quanh $M$ ping chọn ngẫu nhiên). Quét tuần tự $O(N \cdot M)$ chỉ nhanh khi $M$ nhỏ, bùng nổ khi $M$ lớn.
- **Nguồn:** `results/01_data_profile.json`, `config/project.yaml`, `results/rq4/rq4_summary.json`.

### Slide 3 — Phân biệt Phạm vi: Khác gì Bài 3 (LSH) & Bài 9 (k-NN Graph)? *(Slide bắt buộc)*
- **Nội dung:** Bảng đối chiếu trực diện 3 hướng tiếp cận:
  - **Bài 3 — LSH** (`slide3-lsh-2026.pdf` p. 12–13, 38–62): băm ngẫu nhiên xác suất cho không gian đặc trưng **nhiều chiều** (văn bản/ảnh); tìm cặp tương đồng gần đúng; chỉ nhắc Haversine/Manhattan ở mức công thức độ đo.
  - **Bài 9 — k-NN Graph / NN-Descent** (`Graph_2024.pdf` p. 34–40): xây dựng đồ thị $k$ láng giềng gần nhất xấp xỉ trên tập điểm tổng quát bằng heuristic *"bạn của bạn"*.
  - **Seminar này — Spatial Indexing 2D/Cầu:** phân hoạch **tất định** (deterministic) bề mặt Trái Đất theo lưới phân cấp (Geohash, S2, H3) hoặc cây bao hình học (R-Tree/QuadTree trên Sedona) để hỗ trợ truy vấn chính xác theo vùng (range/polygon join) và cấu trúc hàng xóm địa lý. **Nhấn mạnh:** Geohash/H3 **không phải** LSH.
- **Nguồn:** `seminar/lecture_coverage.md` (`slide3-lsh-2026.pdf` p. 12–13, `Graph_2024.pdf` p. 34–40), `seminar/topic_overlap_check.md`.

### Slide 4 — Cách tiếp cận Cơ sở: Lưới vuông Lat/Lng & Các Hạn chế Thực tế
- **Nội dung:** Công thức đang dùng trong mini-project: `floor((lat - lat_min)/step)` với `step = 0.0025°` (≈ 275 m tại TP.HCM). Ưu điểm: cực nhanh $O(1)$ (`0.0051 s` NumPy / `0.0832 s` vòng lặp Python cho `1.93M` ping), không phụ thuộc thư viện ngoài. Đánh giá trung thực theo số đo:
  - **Ở quy mô một thành phố (TP.HCM):** lưới vuông gần như **không méo diện tích** (`max/min = 1.0014`, thậm chí thấp hơn H3 `1.0037` trong cùng vùng). Biến dạng theo $\cos(\text{lat})$ chỉ đáng kể khi dữ liệu trải rộng nhiều vĩ độ (quy mô quốc gia/toàn cầu).
  - **Hạn chế thực sự ngay ở quy mô đô thị:** (1) **2 khoảng cách hàng xóm không đều** (4 cạnh kề cách $d$, 4 góc chéo cách $\sqrt{2}d$ — ảnh hưởng trực tiếp tới đặc trưng 8-neighbor trong RQ2), và (2) không có cấu trúc phân cấp đa mức theo 1 khóa nguyên 64-bit chuẩn toàn cầu.
- **Nguồn:** `config/project.yaml`, `pipelines/common/cleaning.py`, `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 5 — Geohash: Đường cong Z-Order (Morton) & Mã Base32
- **Nội dung:** Cơ chế chia đôi luân phiên kinh độ / vĩ độ → trộn bit (bit interleaving) tạo đường cong **Z-order (Morton)** → mã hóa **Base32** (chuỗi ký tự có tính tiền tố phân cấp: `w3gv...`). Ưu điểm: lưu dạng chuỗi/số nguyên 1D, truy vấn tiền tố bằng B-Tree chuẩn. Hạn chế cốt lõi: **edge/boundary discontinuity** (2 điểm sát nhau qua ranh giới chia đôi có tiền tố hoàn toàn khác nhau, cần truy vấn 8 ô lân cận) và biến dạng hình chữ nhật khi mở rộng vĩ độ.
- **Nguồn:** Niemeyer (2008, `geohash.org`), Morton (1966).

### Slide 6 — Google S2: Đường cong Hilbert trên Khối Lập phương Cầu
- **Nội dung:** Chiếu mặt cầu Trái Đất lên **6 mặt khối lập phương** (cube projection với biến đổi phi tuyến giảm méo diện tích trên quy mô toàn cầu) → chia tứ phân (quadtree, **31 mức độ phân giải: level 0–30** từ toàn mặt đến $\sim 1\text{ cm}^2$) → đánh chỉ số 1D bằng **đường cong Hilbert** (bảo toàn tính cục bộ tốt hơn Z-order) thành khóa 64-bit `S2CellId`. Điểm mạnh: phủ vùng (region covering) bằng tập các khoảng `[min_id, max_id]` và quan hệ cha–con **chính xác tuyệt đối**, tối ưu cho Bigtable/NoSQL.
- **Nguồn:** Google S2 Geometry Documentation (`https://s2geometry.io/`).

### Slide 7 — Uber H3: Lưới Lục giác Phân cấp trên Khối Nhị thập diện (Icosahedron)
- **Nội dung:** Chiếu mặt cầu lên khối **20 mặt (icosahedron)** → lát gạch bằng **lục giác đều** (cùng 12 ngũ giác tại đỉnh mỗi mức), 16 mức độ phân giải (`res 0` → `res 15`, tỷ lệ diện tích xấp xỉ $7:1$), định danh 64-bit.
  - **Ưu điểm thật (đối chiếu với số đo TP.HCM):** (1) **đúng 6 hàng xóm cách tâm đều nhau** (loại bỏ bất đối xứng góc chéo $\sqrt{2}d$ của lưới 8 hàng xóm trong RQ2), (2) **phân cấp đa độ phân giải** (gom/tách mượt `res 9 ↔ res 8`), (3) **nhất quán toàn cầu** (một hệ mã duy nhất trên toàn cầu, không cần đặt `lat_min/lng_min` riêng từng thành phố). *(Lưu ý: ở quy mô nội đô TP.HCM, độ biến thiên diện tích `max/min = 1.0037` gần tương đương lưới vuông `1.0014`.)*
  - **Đánh đổi:** quan hệ cha–con là **xấp xỉ (aperture 7)**, ô con không nằm gọn tuyệt đối trong biên ô cha như S2/Geohash.
- **Nguồn:** Brodsky (2018), Uber H3 Official Docs (`https://h3geo.org/`), `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 8 — Bảng So sánh & Đánh đổi: Lat/Lng Grid vs Geohash vs S2 vs H3
- **Nội dung:** Bảng tổng hợp so sánh theo 7 tiêu chí: hình dạng ô, phép chiếu, đường cong điền đầy, tính bao hàm cha–con (exact vs approximate), số hàng xóm & độ đồng đều khoảng cách, độ méo diện tích (phân biệt quy mô thành phố — vuông `1.0014` vs H3 `1.0037` — với quy mô nhiều vĩ độ/toàn cầu), và trường hợp dùng tối ưu.
- **Nguồn:** Niemeyer (2008), `s2geometry.io`, `h3geo.org`, `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 9 — Xử lý Phân tán Hình học Phức tạp: Apache Sedona (GeoSpark) trên Spark
- **Nội dung:** *(Không lặp lại kiến trúc Spark/RDD cơ bản của Bài 2; chỉ trình bày lớp mở rộng không gian của Sedona.)* Vì sao DGGS (H3/S2) chưa đủ cho hình học phức tạp (đa giác tùy ý, kiểm `ST_Contains` chính xác): giới thiệu **Apache Sedona** (tiền thân GeoSpark, Yu et al. 2015, 2018/2019):
  - **SpatialRDD / Spatial DataFrame** & kiểu hình học chuẩn OGC (`ST_Point`, `ST_Polygon`, `ST_Contains`).
  - **Spatial Partitioning** chống data skew (phân hoạch phân tán theo mật độ bằng **QuadTree / KDB-Tree**).
  - **Local Spatial Indexing** (R-Tree / QuadTree trên từng partition, Guttman 1984) kết hợp **Filter-and-Refine** cho **Distributed Spatial Join** — được thiết kế để xử lý dữ liệu vượt bộ nhớ 1 máy.
- **Nguồn:** Guttman (1984), Yu, Wu & Sarwat (2015), Yu, Zhang & Sarwat (2018/2019), Apache Sedona Docs (`https://sedona.apache.org/`).

### Slide 10 — Thiết kế Thực nghiệm Công bằng trên Dữ liệu Xe buýt TP.HCM
- **Nội dung:** 3 bài đo thực tế (tách biệt hoàn toàn pipeline mini-project; mọi thời gian là TB 3 lần chạy trên Apple M5 / 16 GB RAM):
  - **Bài đo (i) — Ngày thường chuẩn `2025-04-01`** (`1,926,819` pings, 0 outage, ngoài 18–30/04): so lưới vuông `0.0025°` (đo cả NumPy lẫn vòng lặp Python cùng điều kiện với H3), **lưới vuông cùng diện tích H3 res 9 (`0.003156°`)** để cô lập yếu tố diện tích khỏi hình lục giác, và H3 res 8 / res 9.
  - **Bài đo (ii) — Ngày sự kiện Tổng duyệt `2025-04-27`** *(1 polygon Q1, `1,888,273` pings)*: so với **baseline mạnh nhất `bbox_prefilter_vectorized`** (lọc MBR bằng NumPy rồi `contains_xy`, không cần cây chỉ mục), quét vector hóa thuần, STRtree (dựng TB 3 lần), H3 polyfill (± refine) và Sedona 1.9.1.
  - **Bài đo (iv) — Điểm hòa vốn nhiều polygon `M ∈ {1, 10, 100, 300, 1000, 3000}`** (ngày `2025-04-27`, buffer 300 m quanh $M$ ping ngẫu nhiên `seed=42`): tìm điểm hòa vốn $M$ so với `bbox_prefilter_vectorized`.
- **Nguồn:** `config/project.yaml`, `results/01_outage_slots.csv`, `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 11 — Kết quả Demo (i): Lưới vuông vs H3 & Kiểm soát Yếu tố Diện tích (`2025-04-01`)
- **Nội dung:** Bảng số liệu từ `results/seminar/ss2a_spatial_benchmark.json`:
  - **Độ phủ ≥ 2 xe/slot 15 phút** *(tính trên mọi ping sạch ngày 01/04 — ghi rõ khác chỉ số `(i') = 74.6405%` trong report)*: vuông `0.0025°` (`71.01%`) vs **vuông cùng diện tích H3 res 9 (`0.003156°`, `73.71%`)** vs **H3 res 9 (`73.85%`)** → chênh lệch chỉ `+0.14` điểm % → **kết luận: tăng độ phủ chủ yếu do kích thước ô to hơn (`0.121` vs `0.076 km²`), không phải do hình lục giác**.
  - **Tốc độ gán ô cùng điều kiện (vòng lặp Python):** vuông `0.0832 s` vs H3 res 9 `0.5190 s` (~6.2×); nếu dùng NumPy vector hóa thì vuông chỉ `0.0051 s`.
- **Nguồn:** `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 12 — Trực quan Hóa: Phủ Lưới Vuông vs Lục giác H3 trên Đa giác Cấm đường Quận 1
- **Nội dung:** Hình bản đồ `seminar/figures/q1_square_vs_h3_grid.png` (vuông `0.0025°`: 28 ô trong / 31 ô cắt biên vs H3 res 9: 16 ô trong / 23 ô cắt biên) và minh họa định lượng sai lệch biên của H3 polyfill thuần trên ngày `2025-04-27` (`21,312` vs `15,836` chính xác → `7,444` FP + `1,968` FN = `9,412` ping biên sai nếu bỏ bước refine).
- **Nguồn:** `seminar/figures/q1_square_vs_h3_grid.png`, `results/seminar/ss2a_spatial_benchmark.json`.

### Slide 13 — Kết quả Demo (ii) & (iv): 1 Polygon vs Nhiều Polygon & Điểm Hòa vốn `M` (`2025-04-27`)
- **Nội dung:**
  - **Thông điệp cốt lõi:** Cơ chế **filter-and-refine bằng MBR (`bbox + vectorized`)** mang lại phần tăng tốc chính (~7–8× so với quét vector hóa thuần) mà **không cần cấu trúc cây**.
  - **Với `M = 1` polygon (Q1):** `bbox + vectorized` là nhanh nhất, vượt xa STRtree tổng, H3+refine và Sedona (gánh chi phí lập lịch Spark local).
  - **Với nhiều polygon `M ∈ {1, 10, 100, 300, 1000, 3000}`** *(khớp tuyệt đối tổng số cặp `(ping, polygon)` ở mọi phương pháp chạy)*:
    - `M = 1, 10, 100`: `bbox + vectorized` vẫn nhanh hơn STRtree tổng.
    - **Điểm hòa vốn của STRtree so với `bbox + vectorized`: `M = 300`** (nhanh hơn `1.36×` tại `M = 300`, `1.63×` tại `M = 1,000`, `1.69×` tại `M = 3,000`).
    - **Apache Sedona trên 1 máy (`local[8]`):** **không thắng `bbox + vectorized` ở bất kỳ mức `M ≤ 3,000` nào** (`10.57 s` vs `7.63 s` tại `M = 3,000`) do chi phí lập lịch Spark/JVM; Sedona dùng khi dữ liệu vượt RAM 1 máy.
  - Biểu đồ log-log thời gian theo `M` đánh dấu điểm hòa vốn (`seminar/figures/multi_polygon_breakeven_loglog.png`).
- **Nguồn:** `results/seminar/ss2a_spatial_benchmark.json`, `seminar/figures/multi_polygon_breakeven_loglog.png`.

### Slide 14 — Hướng dẫn Lựa chọn Dựa trên Điểm Hòa vốn Đo được
- **Nội dung:** Cây quyết định thực tiễn neo trực tiếp vào kết quả đo:
  - Gán ô nội đô, không cần phân cấp toàn cầu, ưu tiên tốc độ → **Lat/Lng grid** (NumPy/Spark expression).
  - Cần **6 hàng xóm cách đều** (dự báo lan truyền k-ring), gom/tách đa mức hoặc hệ mã toàn cầu → **Uber H3** (hoặc **Google S2** nếu cần bao hàm cha–con chính xác tuyệt đối).
  - Spatial join trên 1 máy với **`M ≤ 100` polygon** → **lọc MBR (`bbox`) + quét vector hóa** (tối ưu rẻ, không cần cây chỉ mục).
  - Spatial join trên 1 máy với **hàng trăm–nghìn polygon (`M ≥ 300`, điểm hòa vốn đo được) hoặc truy vấn lặp lại** → **R-Tree cục bộ (`STRtree`)** (hoặc **H3 filter + boundary refine** khi đã có sẵn cột H3).
  - Dữ liệu **vượt RAM 1 máy / cụm Spark phân tán** → **Apache Sedona** (R-Tree/QuadTree + KDB-Tree partitioning).
- **Nguồn:** `results/seminar/ss2a_spatial_benchmark.json`, tài liệu tham khảo.

### Slide 15 — Kết luận & Tài liệu Tham khảo
- **Nội dung:** 3 kết luận chính (độ phủ phụ thuộc diện tích ô, không chỉ hình dạng; chỉ mục có điểm hòa vốn $M$ rõ ràng; chọn công cụ theo $M$ và quy mô RAM) + danh sách tài liệu tham khảo đã kiểm chứng Crossref.
- **Nguồn:** Tổng hợp toàn bài seminar.

---

## Tài liệu Tham khảo Chính thức (Đã kiểm tra Crossref API)

1. **Guttman, A. (1984).** *R-trees: a dynamic index structure for spatial searching.* Proceedings of the 1984 ACM SIGMOD International Conference on Management of Data (SIGMOD '84), pp. 47–57. DOI: `https://doi.org/10.1145/602259.602266`
2. **Morton, G. M. (1966).** *A Computer Oriented Geodetic Data Base and a New Technique in File Sequencing.* Technical Report, IBM Ltd., Ottawa, Canada.
3. **Niemeyer, G. (2008).** *Geohash.* Official site: `https://geohash.org/` *(nguồn phụ: `https://en.wikipedia.org/wiki/Geohash`)*.
4. **Google S2 Geometry Library.** Official Documentation (Cube-to-sphere projection, 31 levels 0–30, Hilbert curve): `https://s2geometry.io/`
5. **Brodsky, I. (2018).** *H3: Uber's Hexagonal Hierarchical Spatial Index.* Uber Engineering Blog (June 2018) & Official H3 Documentation: `https://h3geo.org/`
6. **Yu, J., Wu, J., & Sarwat, M. (2015).** *GeoSpark: a cluster computing framework for processing large-scale spatial data.* Proceedings of the 23rd SIGSPATIAL International Conference on Advances in Geographic Information Systems (SIGSPATIAL '15), pp. 1–4. DOI: `https://doi.org/10.1145/2820783.2820860`
7. **Yu, J., Zhang, Z., & Sarwat, M. (2018/2019).** *Spatial data management in apache spark: the GeoSpark perspective and beyond.* *GeoInformatica*, Vol. 23, Issue 1, pp. 37–78 (published online Oct 2018; print issue Jan 2019). DOI: `https://doi.org/10.1007/s10707-018-0330-9` & Apache Sedona Official Docs: `https://sedona.apache.org/`
