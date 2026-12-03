# Tài liệu Seminar CO5135 Big Data: Spatial Indexing cho Dữ liệu Quỹ đạo Lớn — Geohash vs Google S2 vs Uber H3 và Apache Sedona trên Spark

**Môn học:** CO5135 Big Data (HCMUT)  
**Giảng viên hướng dẫn:** `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]`  
**Ngôn ngữ:** `[NGÔN NGỮ — CẦN NHÓM CHỐT: Tiếng Việt hoặc Tiếng Anh]`  
**Nhóm thực hiện:** `[PHÂN CÔNG — CẦN NHÓM BỔ SUNG]`  
**Nguồn số liệu thực nghiệm:** `results/seminar/ss2a_spatial_benchmark.json` (`git_sha = e902e79`, `config_hash = 62a0aebfbde6`)

---

## 1. Giới thiệu & Động lực Bài toán

Trong các hệ thống giao thông thông minh (ITS) và phân tích dữ liệu quỹ đạo đô thị (GPS Floating Car Data), khối lượng điểm tọa độ thu thập được tăng rất nhanh theo thời gian. Trên bộ dữ liệu thực tế của mini-project xe buýt TP.HCM, hệ thống thu nhận **103,022,631 ping GPS thô** (**98,339,279 ping** sau khử trùng lặp chính xác toàn cục) từ **528 xe buýt** trong **53 ngày lịch Việt Nam** (**51 ngày đủ**).

Trên quy mô hàng trăm triệu điểm quỹ đạo, ba tác vụ không gian xuất hiện thường xuyên nhất gồm:
1. **Gán điểm vào ô lưới (Point-to-Cell Aggregation):** tổng hợp vận tốc và lưu lượng theo từng đơn vị không gian–thời gian.
2. **Truy vấn lân cận (k-Ring / Neighbor Lookup):** lấy trạng thái của các ô xung quanh để phân tích lan truyền không gian.
3. **Kết nối không gian điểm–đa giác (Point-in-Polygon Spatial Join):** lọc và đếm số điểm nằm trong $M$ vùng quan tâm — từ $M = 1$ đa giác cấm đường trung tâm Quận 1 (7 đỉnh) đến $M = 1\text{–}3,000$ vùng buffer bán kính 300 m quanh $M$ ping chọn ngẫu nhiên.

Tài liệu này khảo sát có hệ thống bốn cách tổ chức chỉ mục không gian phổ biến (**Lưới vuông Lat/Lng**, **Geohash**, **Google S2**, **Uber H3**) cùng bộ mở rộng xử lý không gian phân tán **Apache Sedona** trên Spark, sau đó thực hiện kiểm chứng định lượng công bằng trên dữ liệu quỹ đạo xe buýt TP.HCM để xác định rõ các yếu tố gây nhiễu và điểm hòa vốn thực tế $M$.

### 1.1 Phân biệt Phạm vi với 10 Bài giảng Chính khóa

Theo yêu cầu môn học (`_Intro_Big data_2026-2027-HK1 (IMP).pdf`, trang 16), chủ đề seminar phải **khác 10 bài giảng** và được phép lấy từ mini-project. Kết quả rà soát toàn bộ 15 file PDF bài giảng (`seminar/lecture_coverage.md`, `seminar/topic_overlap_check.md`) xác nhận chủ đề này có **0 trang trùng lặp**:

| Khía cạnh | Bài 3 — LSH (`slide3-lsh-2026.pdf` p. 12–13, 38–62) | Bài 9 — k-NN Graph (`Graph_2024.pdf` p. 34–40) | Seminar này — Spatial Indexing 2D / Cầu |
|---|---|---|---|
| Không gian dữ liệu | Vector đặc trưng nhiều chiều (văn bản, ảnh) | Không gian khoảng cách tổng quát | Tọa độ địa lý 2D / bề mặt cầu WGS84 |
| Bản chất thuật toán | Băm xác suất ngẫu nhiên (Min-Hash, Random Hyperplanes) | Heuristic lặp NN-Descent (*"bạn của bạn"*) | Phân hoạch **tất định** (DGGS) hoặc cây bao hình học (R-Tree/QuadTree) |
| Mục tiêu truy vấn | Tìm cặp tương đồng xấp xỉ | Xây đồ thị $k$ láng giềng xấp xỉ | Gom ô lưới, k-ring địa lý, truy vấn vùng / spatial join chính xác |
| Ranh giới thuật ngữ | Chỉ nhắc Haversine/Manhattan như độ đo | Không dùng cấu trúc chỉ mục địa lý | **Không gọi Geohash/S2/H3 là LSH**; không lặp lại Spark/RDD cơ bản của Bài 2 |

---

## 2. Các Hệ Lưới & Chỉ mục Không gian: Lat/Lng Grid, Geohash, Google S2 và Uber H3

### 2.1 Lưới vuông Lat/Lng (Baseline)
Lưới vuông chia trực tiếp mặt phẳng kinh độ–vĩ độ WGS84 bằng phép toán số học $O(1)$:
`i_lat = floor((lat - lat_min) / step)`, `i_lng = floor((lng - lng_min) / step)`.
Với `step = 0.0025°` (≈ 275 m tại TP.HCM), lưới vuông cực nhanh và không cần thư viện ngoài. Tuy nhiên, cần phân biệt rõ hai khía cạnh hình học:
- **Ở quy mô một thành phố (TP.HCM):** tỷ số diện tích lớn nhất / nhỏ nhất đo được của lưới vuông chỉ là **1.0014** (từ `0.075852` đến `0.075959` km²), tức hầu như không méo diện tích. Biến dạng theo $\cos(\text{lat})$ chỉ trở nên nghiêm trọng khi dữ liệu trải rộng qua nhiều dải vĩ độ (quy mô quốc gia hoặc toàn cầu).
- **Hạn chế thực sự ngay ở quy mô đô thị:** (a) **hai khoảng cách hàng xóm khác nhau** — 4 ô kề cạnh cách tâm $d$, trong khi 4 ô góc chéo cách tâm $\sqrt{2}d$ (tạo bất đối xứng trong các mô hình lan truyền 8 hàng xóm); (b) **không có hệ mã phân cấp 64-bit chuẩn toàn cầu** (mỗi thành phố phải tự định nghĩa `lat_min/lng_min`).

### 2.2 Geohash (Z-Order / Morton Curve + Base32)
Được Gustavo Niemeyer giới thiệu năm 2008 (`geohash.org`) dựa trên đường cong **Z-order (Morton, 1966)**, Geohash chia đôi luân phiên khoảng kinh độ `[-180, 180]` và vĩ độ `[-90, 90]`, trộn các bit kinh độ (vị trí chẵn) và vĩ độ (vị trí lẻ) rồi mã hóa theo nhóm 5 bit bằng bảng chữ cái **Base32**.
- **Ưu điểm:** biểu diễn 2D thành chuỗi 1D có tính tiền tố phân cấp (cắt bớt ký tự cuối để tăng kích thước ô), tương thích trực tiếp với B-Tree trong RDBMS hoặc khóa hàng trong NoSQL.
- **Hạn chế:** (1) **đứt gãy tại biên (edge discontinuity)** — hai điểm rất gần nhau nằm hai bên đường kinh tuyến/vĩ tuyến chia đôi có tiền tố hoàn toàn khác nhau, buộc truy vấn lân cận phải mở rộng 8 ô xung quanh; (2) hình chữ nhật biến dạng theo vĩ độ trên phạm vi rộng.

### 2.3 Google S2 Geometry (Cube-to-Sphere + Đường cong Hilbert)
Thư viện mã nguồn mở **Google S2** (`s2geometry.io`) giải quyết biến dạng chiếu phẳng bằng cách chiếu bề mặt hình cầu lên **6 mặt khối lập phương** kèm phép biến đổi phi tuyến giúp diện tích các ô đồng đều hơn trên toàn cầu. Mỗi mặt lập phương được chia tứ phân (quadtree) qua **31 mức độ phân giải (level 0 đến level 30)** — từ toàn bộ một mặt khối lập phương (~85 triệu km²) xuống cỡ ~1 cm².

Thứ tự duyệt các ô trên mỗi mặt sử dụng **đường cong Hilbert**, vốn bảo toàn tính cục bộ không gian tốt hơn Z-order (tránh các bước nhảy dài cắt ngang vùng). Mỗi ô được mã hóa thành một số nguyên 64-bit `S2CellId`. Điểm mạnh nhất của S2 là **quan hệ cha–con chính xác tuyệt đối** (mọi ô con nằm hoàn toàn bên trong biên ô cha) và thuật toán **Region Covering** biểu diễn vùng bất kỳ bằng tập hợp nhỏ các khoảng 1D `[min_id, max_id]`, tối ưu cho lưu trữ phân tán theo dải khóa.

### 2.4 Uber H3 (Icosahedron + Lục giác Phân cấp)
**Uber H3** (Brodsky, 2018; `h3geo.org`) chiếu mặt cầu lên **khối nhị thập diện (20 mặt tam giác)** và lát gạch bằng **lục giác đều** (kèm đúng 12 ngũ giác tại các đỉnh ở mỗi độ phân giải) qua **16 mức độ phân giải (`res 0` đến `res 15`)**, tỷ lệ diện tích giữa hai mức liên tiếp xấp xỉ $7:1$, định danh bằng số nguyên 64-bit.
- **Ưu điểm nổi bật cho dữ liệu giao thông đô thị:** (1) **đúng 6 hàng xóm kề cạnh có khoảng cách tâm bằng nhau** (loại bỏ hoàn toàn bất đối xứng cạnh/chéo $\sqrt{2}d$ của lưới vuông), (2) **phân cấp đa mức** cho phép gom/tách linh hoạt (ví dụ `res 9 ↔ res 8`), (3) **nhất quán toàn cầu** không phụ thuộc gốc tọa độ địa phương.
- **Đánh đổi:** lưới lục giác có hệ số chia **aperture 7** nên quan hệ cha–con là **xấp xỉ** (biên của 7 ô con hơi thò ra/thụt vào so với biên ô cha, khác với tính bao hàm tuyệt đối của S2 và Geohash).

### 2.5 Bảng So sánh Tổng hợp

| Tiêu chí | Lưới vuông Lat/Lng | Geohash | Google S2 | Uber H3 |
|---|---|---|---|---|
| Hình dạng ô | Hình chữ nhật (độ) | Hình chữ nhật (độ) | Tứ giác cầu | Lục giác (+12 ngũ giác) |
| Phép chiếu | Phẳng WGS84 | Phẳng WGS84 | Khối lập phương 6 mặt | Khối 20 mặt (Icosahedron) |
| Đường cong điền đầy | Không (2 chỉ số) | Z-order (Morton) | Hilbert curve | Hệ trục lục giác phân cấp |
| Số mức phân giải | 1 mức cố định | Theo độ dài chuỗi | **31 mức (level 0–30)** | **16 mức (res 0–15)** |
| Quan hệ cha–con | Không tự nhiên | Chính xác | Chính xác | Xấp xỉ (aperture 7) |
| Hàng xóm kề | 4 cạnh ($d$) / 8 cả chéo ($\sqrt{2}d$) | 4 cạnh / 8 cả chéo | 4 cạnh | **6 cạnh cách đều** |
| Độ đều diện tích (TP.HCM) | `max/min = 1.0014` | Tương tự vuông | Rất đều toàn cầu | `max/min = 1.0037` (toàn cầu rất đều) |

---

## 3. Xử lý Không gian Phân tán trên Spark: Apache Sedona (GeoSpark)

Các hệ lưới rời rạc DGGS (Geohash, S2, H3) rất mạnh cho gom nhóm điểm và truy vấn k-ring, nhưng không thể tự mình thực hiện phép kiểm tra hình học chính xác (`ST_Contains`, `ST_Intersects`) với đa giác tùy ý mà không phát sinh sai số ở các ô cắt biên. Để giải quyết bài toán hình học vector ở quy mô dữ liệu vượt bộ nhớ một máy, **Apache Sedona** (tiền thân là **GeoSpark**, Yu, Wu & Sarwat, 2015; Yu, Zhang & Sarwat, 2018/2019; `sedona.apache.org`) mở rộng trực tiếp Apache Spark theo ba lớp kỹ thuật chuyên biệt (không lặp lại cơ chế RDD/DataFrame cơ bản của Bài 2):

1. **SpatialRDD / Spatial DataFrame & Chuẩn OGC:** cung cấp kiểu hình học gốc (`Point`, `Polygon`, `LineString`) cùng bộ hàm SQL không gian (`ST_Point`, `ST_GeomFromText`, `ST_Contains`, `ST_Intersects`) với bộ tuần tự hóa tối ưu bộ nhớ.
2. **Spatial Partitioning chống lệch dữ liệu (Data Skew):** thay vì phân hoạch ngẫu nhiên theo hash (khiến các điểm cùng vùng địa lý nằm rải rác trên nhiều node), Sedona lấy mẫu phân bố không gian và chia lưới phân hoạch theo mật độ bằng **QuadTree** hoặc **KDB-Tree**, đảm bảo các đối tượng gần nhau về mặt địa lý rơi vào cùng partition và cân bằng tải giữa các executor.
3. **Local Spatial Indexing & Filter-and-Refine:** bên trong từng partition, Sedona dựng chỉ mục cục bộ **R-Tree** (Guttman, 1984) hoặc **QuadTree** bao quanh các hộp giới hạn tối thiểu (**MBR — Minimum Bounding Rectangle**). Khi thực hiện **Distributed Spatial Join** (`pings × polygons`), bước *Filter* dùng R-Tree loại nhanh hầu hết cặp không giao MBR, sau đó bước *Refine* mới chạy phép kiểm hình học chính xác trên tập ứng viên nhỏ.

---

## 4. Thiết kế Thực nghiệm Công bằng trên Dữ liệu Xe buýt TP.HCM

Toàn bộ thực nghiệm được viết độc lập tại `seminar/demo/run_spatial_demo.py` (không chỉnh sửa pipeline của mini-project), chạy trên máy **Apple M5** (10 nhân logic, **16.0 GB RAM**, Darwin 26.5.1 (arm64), Python `3.11.18`, `h3==4.5.1`, `shapely==2.2.0`, `pyspark==3.5.3`, `apache-sedona==1.9.1`, JAR `org.apache.sedona:sedona-spark-shaded-3.5_2.12:1.9.1`). Mọi thời gian đều là **trung bình của 3 lần chạy** (kể cả thời gian dựng cây `STRtree`).

- **Bài đo (i) — Ngày thường chuẩn `2025-04-01`:** Đã kiểm chứng từ `config/project.yaml` và `results/01_outage_slots.csv`: không lễ, không sự kiện, ngoài chế độ phân luồng 18–30/04, **`0` slot outage**, tổng **`1,926,819` pings**. So sánh 4 cấu hình: lưới vuông `0.0025°`, **lưới vuông đối chứng cùng diện tích với H3 res 9 (`0.003156°`)**, H3 res 8 và H3 res 9. Lưới vuông được đo gán ô theo **cả NumPy lẫn vòng lặp Python** để so cùng điều kiện với `h3.latlng_to_cell`.
- **Bài đo (ii) — Spatial Join 1 đa giác (Quận 1) trên ngày sự kiện `2025-04-27`:** Ghi rõ `2025-04-27` là **ngày sự kiện Tổng duyệt** (cấm xe 03:00–13:00 ICT, `0` slot outage, **`1,888,273` pings**). Đặt **`bbox_prefilter_vectorized`** (lọc MBR bằng NumPy rồi `shapely.contains_xy`, không cần cây) làm baseline mạnh nhất, so với quét vector hóa thuần, vòng lặp Python, `STRtree`, H3 res 9 (polyfill thuần và polyfill + refine biên), và Apache Sedona 1.9.1.
- **Bài đo (iv) — Điểm hòa vốn nhiều đa giác (`M ∈ {1, 10, 100, 300, 1000, 3000}`) trên ngày `2025-04-27`:** Sinh $M$ vùng buffer bán kính 300 m (16 đỉnh xấp xỉ WGS84 theo $\cos(\text{lat})$) quanh $M$ ping chọn ngẫu nhiên (`seed = 42`). So sánh `bbox_prefilter_vectorized`, quét vector hóa thuần (chạy tới $M = 1,000$; bỏ qua $M = 3,000$ vì tốn khoảng 55 s × 3 lần và bị `bbox + vectorized` áp đảo), `STRtree` (dựng 1 lần trung bình 3 lần chạy + query $M$), và Apache Sedona 1.9.1. Mọi phương pháp chạy đều được `assert` khớp tuyệt đối số cặp `(ping, polygon)`.

---

## 5. Kết quả Thực nghiệm

### 5.1 Bài đo (i): Lưới vuông vs H3 & Cô lập Yếu tố Diện tích (`2025-04-01`)

| Hệ lưới | Số ô có dữ liệu | Diện tích min / median / max (km²) | Tỷ số max/min | Độ phủ ≥ 2 xe/slot 15p* | Gán ô (NumPy) | Gán ô (Vòng lặp Python) |
|---|---:|---|---:|---:|---:|---:|
| Lưới vuông `0.0025°` | `2,636` | `0.0759` / `0.0759` / `0.0760` | `1.0014` | `71.01%` | `0.0089 s` | `0.0850 s` |
| **Vuông cùng diện tích H3 r9** (`0.003156°`) | `1,976` | `0.1209` / `0.1209` / `0.1210` | `1.0014` | **`73.71%`** | `0.0039 s` | `0.0824 s` |
| **Uber H3 Res 9** *(gần nhất diện tích)* | `1,936` | `0.1207` / `0.1209` / `0.1212` | `1.0037` | **`73.85%`** | — | `0.5200 s` |
| Uber H3 Res 8 | `508` | `0.8451` / `0.8466` / `0.8482` | `1.0037` | `80.04%` | — | `0.4897 s` |

> *Ghi chú phạm vi độ phủ:* Chỉ số ≥ 2 xe/slot 15p ở bảng trên tính trên **toàn bộ ping sạch mọi giờ/mọi ô của ngày `2025-04-01`**, khác với chỉ số `(i') = 74.64%` trong báo cáo mini-project (tính trên tập ô có `v_ff`, khung giờ hoạt động 05–22h, 51 ngày đủ và chỉ lấy segment đang di chuyển).

**Hai phát hiện định lượng quan trọng:**
1. **Chênh lệch độ phủ chủ yếu do kích thước ô, không phải hình lục giác:** Khi phóng lưới vuông lên cùng diện tích với H3 res 9 (`0.003156°`, `0.120939 km²`), độ phủ tăng ngay từ `71.01%` lên **`73.71%`**, gần như trùng khít với H3 res 9 (**`73.85%`**, chênh chỉ `+0.14` điểm %).
2. **So sánh tốc độ gán ô công bằng:** Khi cùng chạy vòng lặp Python trên `1,926,819` ping, lưới vuông mất `0.0850 s` còn H3 res 9 mất `0.5200 s` (chênh ~`6.1×`), thay vì chênh lệch ảo hàng chục lần nếu so NumPy (`0.0089 s`) với vòng lặp Python.

### 5.2 Bài đo (ii) & (iii): Spatial Join 1 Đa giác Quận 1 và Sai lệch Biên H3 (`2025-04-27`)

Mọi phương pháp chính xác đều khớp tuyệt đối **`15,836` pings** nằm trong đa giác Quận 1:

| Phương pháp | Chỉ mục | Chính xác | Số ping trong polygon | Thời gian TB (3 lần) | Tỷ số so với `bbox + vec` |
|---|---|---|---:|---:|---:|
| **Lọc bbox + vector hóa C** *(baseline mạnh nhất)* | Không | Có | `15,836` | **`0.0029 s`** | `1.00×` |
| Quét vector hóa C thuần | Không | Có | `15,836` | `0.0178 s` | `0.16×` |
| H3 Res 9 polyfill + refine biên *(có sẵn cột H3)* | H3 + Refine | Có | `15,836` | `0.0688 s` | `0.04×` |
| Shapely `STRtree` (dựng + query) | R-Tree | Có | `15,836` | `0.1676 s` *(query `0.0028 s`)* | `0.02×` *(query `1.02×`)* |
| Apache Sedona 1.9.1 (Spark `local[8]`) | R-Tree + KDB | Có | `15,836` | `0.2368 s` | `0.01×` |
| Vòng lặp Python từng điểm | Không | Có | `15,836` | `2.4514 s` | — |
| H3 Res 9 polyfill thuần *(không refine)* | H3 only | **Không** | `21,312` | `0.0165 s` | Lệch `+5,476` (`7,444` FP + `1,968` FN) |

![So sánh phủ lưới vuông và H3 Res 9 trên Quận 1](figures/q1_square_vs_h3_grid.png)

### 5.3 Bài đo (iv): Điểm Hòa vốn Nhiều Đa giác (`M ∈ {1, 10, 100, 300, 1000, 3000}`, ngày `2025-04-27`)

Thời gian dựng `STRtree` (trung bình 3 lần chạy): **`0.1599 s`** (`runs = [0.1683, 0.1657, 0.1458]`).

| `M` polygon | Cặp `(ping, poly)` khớp | `bbox + vec` *(baseline chính)* | Quét vec thuần | `STRtree` tổng | `STRtree` query | Sedona 1.9.1 | Speedup `STRtree` vs `bbox+vec` | Speedup Sedona vs `bbox+vec` |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1,774 | 0.0021 s | 0.0265 s | 0.1601 s | 0.0002 s | 0.2164 s | 0.01× | 0.01× |
| 10 | 106,624 | 0.0239 s | 0.1809 s | 0.1724 s | 0.0125 s | 0.1932 s | 0.14× | 0.12× |
| 100 | 2,026,186 | 0.2447 s | 1.8676 s | 0.3008 s | 0.1409 s | 0.4652 s | 0.81× | 0.53× |
| 300 | 6,536,643 | 0.7541 s | 5.5885 s | 0.5555 s | 0.3956 s | 1.0164 s | 1.36× | 0.74× |
| 1,000 | 22,558,395 | 2.5357 s | 18.6872 s | 1.5516 s | 1.3916 s | 3.2000 s | 1.63× | 0.79× |
| 3,000 | 70,142,159 | 7.6349 s | Bỏ qua (>55s × 3) | 4.5201 s | 4.3602 s | 10.5737 s | 1.69× | 0.72× |

![Biểu đồ log-log thời gian spatial join theo số đa giác M](figures/multi_polygon_breakeven_loglog.png)

**Kết luận điểm hòa vốn:**
- **Cơ chế lọc MBR (`bbox + vectorized`)** mang lại phần tăng tốc lớn nhất mà không cần cấu trúc cây (~`7.4×` nhanh hơn quét vector hóa thuần tại `M = 1,000`).
- **Điểm hòa vốn của `STRtree` (dựng + query) so với `bbox + vectorized`:** **`M = 300`** (tại `M = 300`, STRtree đạt `0.5555 s` vs `0.7541 s`, nhanh hơn **`1.36×`**, và tăng lên **`1.69×`** tại `M = 3,000`).
- **Apache Sedona trên 1 máy (`local[8]`):** **không thắng ở bất kỳ mức M <= 3,000 nào trên 1 máy** (`10.5737 s` vs `7.6349 s` tại `M = 3,000`), do chi phí lập lịch job Spark và tuần tự hóa JVM. Sedona phát huy ưu thế khi tổng khối lượng dữ liệu vượt bộ nhớ một máy hoặc cần mở rộng ngang trên cụm nhiều node.

---

## 6. Thảo luận, Các Yếu tố Gây nhiễu & Hướng dẫn Lựa chọn

### 6.1 Các yếu tố gây nhiễu cần lưu ý (từ `baseline_note`)
1. **Baseline quá yếu dẫn tới thổi phồng speedup:** So chỉ mục với vòng lặp Python từng điểm (`2.4514 s`) dễ tạo cảm giác chỉ mục nhanh hàng chục lần ngay ở `M = 1`, trong khi tối ưu rẻ không cần cây (`bbox + vectorized`) chỉ mất `0.0029 s`.
2. **Chi phí lập lịch Spark trên 1 máy:** So sánh thời gian chạy Sedona trên `local[8]` với thư viện C đơn máy (`shapely`/`numpy`) mang yếu tố bất lợi cố hữu cho Sedona vì overhead khởi tạo stage và tuần tự hóa JVM.
3. **Khác biệt ngôn ngữ khi đo tốc độ gán ô:** Phải đặt lưới vuông chạy vòng lặp Python cạnh `h3.latlng_to_cell` để tách chi phí thuật toán khỏi chi phí vector hóa C/NumPy.
4. **Nhiễu diện tích ô khi so độ phủ:** Cần ô vuông đối chứng cùng diện tích (`0.003156°`) mới thấy rõ hình lục giác không phải nguyên nhân chính làm tăng độ phủ ≥ 2 xe.
5. **Khác biệt phạm vi ngày & định nghĩa độ phủ:** Ngày `2025-04-01` (ngày thường sạch) và `2025-04-27` (ngày sự kiện Tổng duyệt) được tách rõ vai trò; định nghĩa độ phủ toàn bộ ping trong ngày khác với chỉ số `(i')` của báo cáo mini-project.

### 6.2 Khuyến nghị Lựa chọn Công cụ
- **Gán ô nhanh trong phạm vi 1 thành phố, không yêu cầu phân cấp:** Lưới vuông Lat/Lng (NumPy / biểu thức Spark).
- **Phân tích lan truyền lân cận đẳng hướng (6 hàng xóm đều), gom/tách đa độ phân giải hoặc đa thành phố:** **Uber H3** (dùng **Google S2** nếu cần quan hệ cha–con chính xác tuyệt đối).
- **Spatial join trên 1 máy với `M ≤ 100`:** Lọc MBR (`bbox`) + quét vector hóa C (không cần dựng cây).
- **Spatial join trên 1 máy với `M ≥ 300` hoặc nhiều truy vấn lặp lại:** R-Tree cục bộ (`STRtree`), hoặc H3 filter + refine biên khi bảng đã có sẵn cột H3.
- **Dữ liệu vượt RAM 1 máy / xử lý trên cụm Spark:** **Apache Sedona** (QuadTree/KDB-Tree partitioning + R-Tree cục bộ).

---

## 7. Kết luận & Tài liệu Tham khảo

Thực nghiệm trên dữ liệu quỹ đạo xe buýt TP.HCM cho thấy lựa chọn chỉ mục không gian cần bám sát đặc thù truy vấn và quy mô thực tế: (1) ở nội đô, lợi thế thực chất của Uber H3 nằm ở 6 hàng xóm cách đều và phân cấp toàn cầu chứ không phải độ đều diện tích hay độ phủ; (2) với spatial join, lọc MBR (`bbox + vectorized`) mang lại phần lớn tốc độ ở `M` nhỏ, cây R-Tree vượt qua tại điểm hòa vốn `M = 300`, và Apache Sedona là lời giải khi bài toán vượt giới hạn bộ nhớ đơn máy.

### Tài liệu Tham khảo (Đã kiểm chứng Crossref API)
1. **Guttman, A. (1984).** *R-trees: a dynamic index structure for spatial searching.* Proceedings of the 1984 ACM SIGMOD International Conference on Management of Data (SIGMOD '84), pp. 47–57. DOI: `https://doi.org/10.1145/602259.602266`
2. **Morton, G. M. (1966).** *A Computer Oriented Geodetic Data Base and a New Technique in File Sequencing.* Technical Report, IBM Ltd., Ottawa, Canada.
3. **Niemeyer, G. (2008).** *Geohash.* Official site: `https://geohash.org/` *(nguồn phụ: `https://en.wikipedia.org/wiki/Geohash`)*.
4. **Google S2 Geometry Library.** Official Documentation (Cube-to-sphere projection, 31 levels 0–30, Hilbert curve): `https://s2geometry.io/`
5. **Brodsky, I. (2018).** *H3: Uber's Hexagonal Hierarchical Spatial Index.* Uber Engineering Blog (June 2018) & Official H3 Documentation: `https://h3geo.org/`
6. **Yu, J., Wu, J., & Sarwat, M. (2015).** *GeoSpark: a cluster computing framework for processing large-scale spatial data.* Proceedings of the 23rd SIGSPATIAL International Conference on Advances in Geographic Information Systems (SIGSPATIAL '15), pp. 1–4. DOI: `https://doi.org/10.1145/2820783.2820860`
7. **Yu, J., Zhang, Z., & Sarwat, M. (2018/2019).** *Spatial data management in apache spark: the GeoSpark perspective and beyond.* *GeoInformatica*, Vol. 23, Issue 1, pp. 37–78 (online Oct 2018; print Jan 2019). DOI: `https://doi.org/10.1007/s10707-018-0330-9` & Apache Sedona Docs: `https://sedona.apache.org/`
