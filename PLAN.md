# PLAN — CO5135 Mini-project Final (deadline nộp: 12/12/2026 00:00)

> Kế hoạch tổng để hoàn thành bài tập lớn. Làm **tuần tự theo Step**. Mỗi Step có **Gate (kiểm chứng)**.
> Qua Gate mới sang Step tiếp. Không qua Gate → dừng, báo cáo, điều chỉnh plan (ghi vào mục *Change log* cuối file).
>
> Người thực thi code: Gemini + team. Reviewer: thành viên review (ở các điểm **🔍 REVIEW**).
> Đọc kèm: `GEMINI.md` (luật bắt buộc cho agent viết code).

---

## 0. Bối cảnh & quyết định nền tảng

### 0.1 Hiện trạng (tính đến 01/12/2026)
- Repo hiện tại là **prototype UI chạy trên dữ liệu giả lập**. Các file sau chứa số liệu hardcode / mô phỏng, **không phải kết quả phân tích**:
  - `backend/app/services/analytics_service.py` (toàn bộ số liệu dashboard, model benchmark, K-Means, PageRank, thời tiết, parade)
  - `backend/app/services/congestion_engine.py` (tốc độ = hàm Gauss + random; "dự báo GBT" = công thức tay)
  - `backend/app/services/replay_manager.py` (counter khởi tạo cứng + randint)
  - `backend/app/services/trip_planner.py` (dựa trên profile giả lập)
  - `pipelines/enrichment/snap_corridors_osrm.py` (free_flow_speed, peak_vulnerability gõ tay)
- Pipeline Spark có viết nhưng **chưa từng chạy trên dữ liệu thật**, và có bug:
  - `spark_streaming_job.py`: `countDistinct` không được hỗ trợ trong streaming → crash; sink chỉ là console.
  - `train_gbt_model.py`: `lag/lead` theo thứ tự dòng trong khi ~36% ô-slot trống → "t−15m" sai; historical profile/free-flow tính trên cả tập test → leakage.
  - `compute_baselines.py`: `avg(speed)` trên ping = time-mean speed, bị lệch về phía chậm.
- Máy dev: macOS, 16 GB RAM, 10 core, ~375 GB trống. **Chưa có Java** (PySpark không chạy được). **Chưa có dữ liệu thô 34 GB** trên máy.

### 0.2 Bài toán (đã chốt)

**Goal:** *Dùng 400 xe buýt làm "cảm biến di động" để giúp đơn vị vận hành xe buýt (MCPT) biết **xe buýt đang mất thời gian ở đâu, vào lúc nào, có dự báo trước 15–30 phút được không, và sự kiện lớn ảnh hưởng thế nào** — từ đó ưu tiên làn/đèn ưu tiên xe buýt, chỉnh lịch chạy, chuẩn bị phương án sự kiện.*

Giữ nguyên RQ1 & RQ2 của Milestone 1 (để nhất quán với những gì đã trình bày với thầy), bổ sung RQ3 & RQ4 để có **insight vận hành**:

| RQ | Câu hỏi | Đầu ra cụ thể | Ai dùng / quyết định gì |
|---|---|---|---|
| **RQ1** Estimation | Có ước lượng được mức ùn tắc từng ô ~275 m theo khung 15 phút từ GPS xe buýt không? Độ phủ/độ tin cậy bao nhiêu? | Congestion index `r = v_space_mean / v_freeflow` cho cell × 15-min; bản đồ; coverage | Nền cho RQ2–RQ4 |
| **RQ2** Forecasting | Dự báo +15/+30 phút có tốt hơn historical baseline & persistence không? Tốt hơn ở đâu (lúc bắt đầu kẹt?) | MAE/RMSE + Precision/Recall/F1 (nhãn kẹt r<0.6) theo horizon, theo loại ngày | Có đáng đầu tư hệ thống real-time không |
| **RQ3** Bus delay hotspots | Xe buýt mất bao nhiêu **bus-hours** vì ùn tắc, tập trung ở ô/giờ nào? Hotspot có ổn định theo tuần không? | Top-N ô theo tổng delay & delay/lượt; độ ổn định (Spearman, Jaccard top-20 giữa các tuần) | Ứng viên làn ưu tiên / ưu tiên tín hiệu |
| **RQ4** Event impact | Diễu binh 30/4 (các ngày cấm đường) & lễ 30/4–1/5 làm thay đổi tốc độ/lộ trình bao nhiêu so với ngày thường tương ứng? | Difference-in-differences vùng cấm vs ngoài vùng; phát hiện ô "mất xe" (detour) bằng dữ liệu | Chuẩn bị phương án cho sự kiện sau |

**Ngoài scope (cắt bỏ):** Trip planner, kịch bản "Heavy Rain" giả lập, K-Means, GraphX PageRank, "BI pyramid", giao diện mô phỏng. Chỉ đưa lại nếu có code thật + số thật (xem Cut-line §4).

### 0.3 Deliverables phải nộp (theo LMS)

| # | Deliverable | Step tạo ra |
|---|---|---|
| D1 | Final report (.pdf hoặc .docx) | Phase 9 |
| D2 | Source code (repo GitHub + zip, không kèm raw data, không kèm `.env`) | Phase 10 |
| D3 | Slides Mini-project | Phase 9 |
| D4 | Link video thuyết trình Mini-project | Phase 9 |
| D5 | Slides Seminar (**khác** slides Mini-project) | Track S |
| D6 | Link video Seminar (**khác** video Mini-project) | Track S |

> Due: **Thứ Bảy 12/12/2026 00:00** = thực tế phải nộp **trước nửa đêm thứ Sáu 11/12**. Mục tiêu nội bộ: nộp xong trước 22:00 ngày 11/12.

---

## 1. Cách vận hành plan (Working agreement)

1. **Một Step = một commit (hoặc một nhóm commit nhỏ)**, message dạng `S2.3: <mô tả>`.
2. Sau mỗi Step, người/agent thực hiện viết **STEP REPORT** (mẫu ở §6) gồm lệnh đã chạy, output thật, gate pass/fail.
3. Tại các điểm **🔍 REVIEW**: dán STEP REPORT + diff cho reviewer review trước khi đi tiếp.
4. **Gate fail** → không sang Step sau. Ghi nguyên nhân, đề xuất điều chỉnh, cập nhật *Change log* (§7).
5. **Provenance:** mọi con số xuất hiện trong report / slides / dashboard phải truy được về một file trong `results/` do một script trong repo sinh ra. Mỗi file result có block `_meta` (xem §5).
6. **Reproducible:** mỗi phase batch chạy được bằng một target `make ...`.

### Cấu trúc thư mục đích
```
hcmc-traffic-platform/
├── PLAN.md, GEMINI.md, README.md
├── config/project.yaml            # ngày train/test, ngày sự kiện, ngưỡng, đường dẫn — NGUỒN DUY NHẤT
├── pipelines/
│   ├── common/                    # schema, cleaning, geo utils, result writer (_meta)
│   ├── batch/                     # 00_profile_raw … 07_forecast (đánh số theo thứ tự chạy)
│   ├── streaming/                 # replay_producer, speed_layer
│   └── enrichment/                # osm bus stops, (weather – P2)
├── notebooks/                     # EDA & vẽ hình — CHỈ đọc từ results/, không tính lại số
├── results/                       # output nhỏ (json/csv) + figures/ — được commit
├── tests/                         # unit test, fixtures (dữ liệu giả CHỈ ở đây)
├── backend/, frontend/            # serving + dashboard đọc từ results/ & Postgres
└── report/, slides/, seminar/     # nguồn report & slides
data/ (gitignored): raw/, lake/, baselines/, models/
```

---

## 2. Các Phase & Step

Ký hiệu ưu tiên: **P0** = bắt buộc để nộp được · **P1** = nên có · **P2** = làm nếu còn thời gian.

---

### PHASE 0 — Dọn nền & môi trường  (P0)

**S0.1 Đóng băng prototype**
- `git tag prototype-sim-v0` trên commit hiện tại, push tag. (Lịch sử vẫn còn nếu cần xem lại UI cũ.)
- Gate: `git tag` có `prototype-sim-v0` trên remote.

**S0.2 Môi trường chạy Spark local**
- Cài JDK 17 (`brew install openjdk@17`, set `JAVA_HOME`), Python 3.11 venv, `pip install -r pipelines/requirements.txt`.
- Spark chạy **local mode** (`local[8]`, `spark.driver.memory=10g`) — KHÔNG dùng spark-worker Docker 4 GB cho batch.
- Gate: script `scripts/check_env.py` tạo SparkSession, đọc `data/sample/*.jsonl`, in `count()` và version. Pass khi chạy không lỗi.

**S0.3 Lấy dữ liệu thật**
- Tải full dataset (Kaggle / sharefile.hpcc.vn) vào `data/raw/` (gitignored).
- **Kiểm tra định dạng trước khi viết ETL:** 1 file/ngày hay khác? JSON Lines hay JSON array (array → Spark phải `multiLine=true`, không split được → cực chậm, cần convert sang JSONL trước)? Có nén không? Tên field có đúng Table 3 không?
- Gate: `results/00_raw_inventory.json` liệt kê: số file, tổng dung lượng, định dạng, 3 bản ghi mẫu thật, danh sách field thực tế. **Nếu không tải được dữ liệu → DỪNG toàn bộ plan, báo ngay.**

**S0.4 Config trung tâm**
- Tạo `config/project.yaml`: đường dẫn, grid step 0.0025°, ngưỡng (0.8/0.6/0.4), khung free-flow, **lịch ngày** (xem dưới), split train/val/test.
- Lịch ngày cần **verify từ nguồn chính thống, ghi link nguồn trong yaml**:
  - Giỗ Tổ 07/04/2025; nghỉ lễ 30/4–1/5 (kiểm tra việc nghỉ liền 30/4–4/5/2025 và ngày làm bù).
  - Các ngày hợp luyện/sơ duyệt/tổng duyệt diễu binh có cấm đường (Milestone nói 25 & 27/04; tài liệu dataset nói giai đoạn 24–30/04).
- Gate: yaml load được; mọi script về sau đọc tham số từ đây (không hardcode ngày/ngưỡng trong script).

**S0.5 Gỡ phần giả lập khỏi đường chạy chính**
- Xóa: `congestion_engine.py` (phần simulate), `analytics_service.py` (số hardcode), `replay_manager.py` (counter giả), `trip_planner.py` + route/UI liên quan, kịch bản `heavy_rain`/`parade_apr27` giả lập, `.interface-design/` nếu không dùng.
- Backend tạm thời trả `503 results not generated yet` cho các endpoint chưa có dữ liệu thật. Frontend hiển thị trạng thái rỗng tương ứng.
- Sửa `generate_sample_gps.py` → chuyển vào `tests/fixtures/`, ghi rõ "synthetic, chỉ cho unit test".
- Gate: `grep -rnE "random\.|randint|gauss" backend/app` không còn kết quả trong code serving; `pytest` pass (sửa test cho phù hợp).

**🔍 REVIEW #1** — gửi: `00_raw_inventory.json`, `config/project.yaml`, diff S0.5.

---

### PHASE 1 — Profiling dữ liệu thô  (P0)
*Mục tiêu: biết sự thật về dữ liệu trước khi xử lý. Số ở đây thay cho toàn bộ "data quality audit" bịa.*

> **Sự thật đã xác minh ở REVIEW #1 (áp dụng cho mọi step sau):**
> - Shard **không** chia theo thời gian: các shard chồng thời gian lên nhau (vd `sub_raw_434` phủ 24/04 02:00 → 25/04 04:21, `sub_raw_764` phủ 07/04 → 29/04). Số thứ tự shard không theo thứ tự thời gian. Có ID bị thiếu (587–628, 630–752, 754–763), không chắc đó là mất dữ liệu.
> - Trùng lặp **trong cùng shard** dao động từ 0.3% đến khoảng 19%. Phải dedup **toàn cục**, không dedup theo từng shard.
> - Field vắng mặt = giá trị mặc định kiểu protobuf: khi có mặt thì không bao giờ là 0/False. Vậy thiếu `speed` → 0, thiếu `ignition` → **False**, thiếu `door_*` → False. `heading` chỉ có ở ~12% ping → không dùng.
> - Hướng tọa độ chuẩn của dữ liệu thật: **x = lng, y = lat**. Tài liệu ghi ngược. Đây không phải "nhiễu đảo tọa độ".
> - Biên dữ liệu theo **ngày UTC**: giờ VN phủ 20/03 07:00 → 11/05 06:59.
>
> **Bổ sung từ REVIEW #2 (đã xác minh bằng S1.1 và kiểm tra độc lập):**
> - 103,022,631 dòng thô; 528 xe; 4.55% trùng `(vehicle, datetime)` → 98,339,279 dòng duy nhất.
> - "Xung đột payload" ban đầu chủ yếu do **sai số biểu diễn float**. Sau khi làm tròn tọa độ đến 6 chữ số: 35,896 nhóm (1.09% nhóm trùng) xung đột thật, chủ yếu `ignition` và `speed`. Xung đột vị trí có 4,090 nhóm: p50 113 m, p99 11 km, max 14.8 km. Trong các cặp lệch xa, một bản ghi đầy đủ (có speed, driver) còn bản kia thưa field. (REVIEW #2b sửa lại con số "max ~150 m" của REVIEW #2, vốn chỉ đo trên vài ngày mẫu.)
> - Ngữ nghĩa `ignition` đáng tin: ping thiếu ignition (tắt máy) chỉ có ~0.6% đang di chuyển; tỷ lệ tắt máy là 60–70% lúc 0–3h và 7–11% ban ngày.
> - **Outage (kiểm ở mức 15 phút, REVIEW #2b):**
>   - **Một phần**, chỉ còn ~128/450 xe gửi dữ liệu: **21/04 10:45 → 22/04 08:15**, liên tục qua đêm.
>   - **Toàn thành phố**:
>     - 22/04 16:30 → 23/04 ~01:00;
>     - 24/04 12:00 → ~22:15;
>     - **30/04 07:49 → 17:00**;
>     - 05/05 10:45–12:15.
>   - Biên outage **không khớp ranh giới giờ**, nên mask phải ở mức **slot 15 phút**, không phải mức giờ.
>   - **Trong tập train cũng có outage** (S1.1b phát hiện; REVIEW #2c kiểm theo từng phút, đều là thật):
>     - 20/03 12:13–12:29 (dữ liệu chập chờn);
>     - 26/03 18:30–19:30 (chỉ còn 192/433 xe), buổi tối suy giảm kéo dài đến khoảng 21:00;
>     - 13/04 14:0x–14:30.
>
>     → Các baseline/free-flow ở S3 cũng phải lọc theo cờ outage, không chỉ riêng tập test.
>   - Outage thường bắt đầu hoặc kết thúc giữa slot (vd 21/04 10:45, 30/04 07:45), nên slot biên bị suy giảm một phần mà vẫn trên ngưỡng 0.5. → Đệm **±`outage_guard_slots` (= 1) slot** quanh mỗi episode.
> - **Near-duplicate (REVIEW #2b xác định nguyên nhân):**
>   - Không phải do shard chồng thời gian: 94% nằm **cùng shard**.
>   - Đây là một **luồng ping phụ chứa bản sao của các fix GPS, mang timestamp lệch**: xe đỗ ping đều 20 s, nhưng xen thêm các ping ở :29 và :59 với vị trí y hệt.
>   - Xuất hiện ở 24–31/03 (~10–11% ping/ngày), 14/04, 18/04, 21/04, 25/04 (5–7%).
>   - Hệ quả: trên ngày 26/03, 14.8% đoạn có dt 1–9 s vượt 85 km/h, vì thời gian của đoạn bị nén. Tổng quãng đường / tổng thời gian không đổi, nhưng tốc độ từng đoạn và mọi chỉ số đếm ping bị méo.
> - **Bổ sung REVIEW #2-P2a** (S2.1 chạy lần 1, đã kiểm độc lập trên staging):
>   - Bản sao lệch **cả về trước lẫn về sau**, tối đa khoảng 20–30 s. Trong các cặp quyết định được, bản sớm hơn đúng 69%, bản muộn hơn đúng 31%; **26% không phân định được**. Không có field nào phân biệt hai luồng (tỷ lệ có driver/ignition/heading như nhau).
>     → Không có quy tắc "giữ bản sớm" hay "giữ bản muộn" nào đúng.
>   - Bản sao của fix khi xe đang chạy (cùng vị trí làm tròn 5 chữ số + cùng speed > 0, cách ≤ 30 s) có cả ở ngày thường (~11–13k cặp/ngày), tăng lên 122k ngày 26/03 và 85k ngày 18/04. Ngày 18/04 có 80% cặp là **xuyên shard**, tức là một cơ chế khác.
>   - Quy tắc chốt cho S2.1: **bỏ cả hai bản sao**, vì timestamp nào cũng không tin được.
>     - Mô phỏng: tỷ lệ đoạn > 85 km/h ngày 26/03 giảm từ 0.785% xuống 0.122%; ngày thường giảm từ 0.075% xuống 0.03%. Đánh đổi: dt > 60 s ở ngày 26/03 tăng từ 3.3% lên 4.0%.
>     - Phần còn dư (~0.09% đoạn, gồm các bản sao lệch không trùng đúng fix nào) do bộ lọc `v_seg ≤ 85` ở S2.2 xử lý.
> - Ngoài bbox: 236,474 ping của 8 xe. 3 xe nằm ngoài vùng 100% thời gian; 10 ping có tọa độ rác (~1e14). → Loại theo bbox, và loại cả **xe-ngày** có > 50% ping nằm ngoài vùng.
> - Ngày cấm đường **xác minh được bằng dữ liệu**. Chỉ số theo tỷ trọng (ping trong polygon / ping toàn TP, so với đối chứng cùng thứ), tính trên dữ liệu dedup chính xác:
>   - 18/04 tối: −73.2%;
>   - 25/04: −82.0%;
>   - 27/04: −85.4%;
>   - 30/04 03:00–07:44 (sau mask có đệm guard): −98.5%.
>
>   REVIEW #2b đã tính lại độc lập 18/04 và 25/04, khớp đến 0.01. Ngày 22/04 **không xác minh được** vì outage. Con số chính thức cho RQ4 sẽ tính lại sau S2.1, trên dữ liệu đã gộp near-dup.

**S1.0 Staging Parquet (lossless)** `pipelines/batch/00_stage_raw.py`
- Mỗi shard JSON array → Parquet staging `data/lake/staging/` (đọc từng shard, có resume theo shard). Flatten `msgBusWayPoint`, giữ nguyên null (chưa coalesce), thêm cột `shard_id`, `msgType`.
- Chưa làm sạch, dedup hay lọc gì. Mục đích: chỉ parse JSON đúng một lần. Các step từ S1.1 trở đi đều đọc từ staging.
- Gate: tổng số dòng staging = tổng số phần tử của 517 array (đếm độc lập bằng Python trên từng shard); ghi `results/01_staging_counts.json` (số dòng theo shard, thời gian chạy).

**S1.1 `pipelines/batch/01_profile_raw.py`** — trên staging, tính và ghi `results/01_data_profile.json`:
- **Độ phủ thời gian:** số ping theo (ngày VN × giờ) để phát hiện khoảng trống, đặc biệt quanh các shard ID bị thiếu. Ghi min/max thời gian của từng shard.
- **Trùng lặp:** trong cùng shard, giữa các shard, và tổng sau dedup toàn cục theo `(vehicle, datetime)`. Với các bản ghi cùng khóa: bao nhiêu % có nội dung khác nhau?
- **Ngữ nghĩa field:** với mỗi field, ghi % có mặt và % giá trị 0/False khi có mặt (kỳ vọng là 0%). Với ping thiếu `speed`: % ping thực sự di chuyển > 5 km/h tính theo tọa độ (đo nhanh trên 1 shard được khoảng 7%).
- **Xe:** số xe distinct trong dữ liệu (Milestone ghi 528). Đối chiếu với `vehicle_route_mapping.csv`: file này có 967 xe, 264 xe gắn với nhiều tuyến, và mã tuyến có cả '01'/'1', '03'/'3'. Ghi % ping của xe có trong mapping.
- **Xác minh ngày cấm đường bằng dữ liệu:** với mỗi ngày trong `parade_closure_events`, đếm số ping và số xe **trong polygon** theo giờ, so với cùng thứ của tuần trước. Ngày nào không thấy sụt rõ trong khung giờ cấm thì đánh dấu `unverified_by_data`.
- Tổng bản ghi, số xe distinct, số ngày, bản ghi/ngày, xe active/ngày.
- % theo hướng tọa độ: x=lng (chuẩn), x=lat (đảo thật), không thuộc hướng nào (lấy mẫu 20 bản ghi: tọa độ 0? hay nằm ngoài TP?), % ngoài bbox HCMC.
- Phân phối khoảng lấy mẫu giữa 2 ping liên tiếp cùng xe (p5/p50/p95, % > 60 s, % > 5 phút).
- Phân phối `speed` (gồm % = 0, % > 85 km/h), % `door_up|door_down` = true, % `ignition` = false.
- **Histogram giờ** theo cả UTC và UTC+7 (để kiểm chứng giả định timezone).
- Gate:
  - Số tổng khớp Milestone (≈103 M bản ghi, 528 xe, 50 ngày) trong ±5%. Lệch nhiều hơn → ghi rõ, giải thích, **cập nhật số trong report** (không giữ số cũ).
  - Histogram giờ theo UTC+7 phải cho thấy dịch vụ bắt đầu khoảng 04:30–05:30 và vắng vào ban đêm. Nếu không → giả định timezone sai, dừng và báo.
  - Ghi rõ dung lượng thật và thời gian chạy.

**S1.2 Notebook `notebooks/01_data_profile.ipynb`**: vẽ hình từ `01_data_profile.json` (không tính lại). Lưu figures vào `results/figures/`.

---

### PHASE 2 — ETL raw → Parquet lake + tốc độ space-mean  (P0)

**S2.1 Sửa & chạy ETL** `pipelines/batch/02_etl.py`
- Đọc từ **staging** (S1.0), không đọc lại JSON.
- Loại **xe-ngày** có > `cleaning.vehicle_day_max_outside_bbox_pct` (= 50) % ping nằm ngoài bbox, tính trên toàn bộ ping của xe-ngày **trước** khi lọc bbox. Ghi danh sách xe-ngày bị loại vào funnel.
- Làm sạch: hướng tọa độ chuẩn x=lng/y=lat (chỉ đảo khi phát hiện ngược thật), lọc bbox, coalesce theo ngữ nghĩa protobuf (thiếu `ignition` → **False**), timezone (theo kết luận S1.1), **dedup toàn cục** `(vehicle, datetime)`, lọc speed ngoài [0, 85].
- Tie-break khi trùng khóa (phải xác định, chạy lại cho cùng kết quả): làm tròn x/y đến 6 chữ số → ưu tiên bản ghi có **nhiều field không-null nhất** → nếu vẫn hòa thì lấy `shard_id` nhỏ nhất. Không dùng tiêu chí "shard mới nhất" vì số thứ tự shard không theo thời gian.
- **Xử lý bản sao fix và near-duplicate.** Thực hiện sau dedup chính xác, theo đúng thứ tự:
  - **R1 – bản sao fix khi đang chạy:** nhóm theo `(vehicle, round(lat,5), round(lng,5), speed)` với `speed > 0`, sắp theo `datetime`. Ping nào có một ping khác trong nhóm cách ≤ `cleaning.dup_fix_window_sec` (= 30 s) → **bỏ tất cả bản sao**, không chọn bản nào.
  - **R2 – ping lặp khi đứng yên:** áp dụng quy tắc cũ trên phần còn lại. Bỏ ping i nếu `0 < dt ≤ near_dup_max_dt_sec` và vị trí trùng ping trước (làm tròn 5 chữ số) hoặc cách < `near_dup_max_dist_m`.
    - Quy tắc này không mất thông tin, vì segment ở S2.2 dựng lại từ các ping còn lại.
    - **Không** nới dt của R2 lên quá 9 s: sẽ gộp mất các chuỗi đứng yên thành đoạn > 60 s, làm mất thời gian dừng.
  - **Cờ `is_aux_stream_vd`** cho xe-ngày có > `cleaning.aux_stream_vehday_r1_pct` (= 10) % ping bị R1 bỏ. Giữ cờ này trong lake để chạy kiểm tra độ nhạy ở RQ1/RQ4.
    - REVIEW #2-P2b đã đổi tiêu chí. Tiêu chí cũ "> 20% cặp dt 1–9 s" gắn cờ ~30 xe-ngày ở **mọi** ngày.
    - Với tiêu chí mới: ngày thường có 7–11 xe-ngày bị cờ, ngày có aux stream có 105–107.
    - Ngày thường cũng có ~30–50 xe mang một luồng phụ nhỏ (R1 > 5%). Đây **không phải** xe có chu kỳ gửi nhanh: median dt của các xe này vẫn là 10 s.
  - **Ngày aux** là ngày có ≥ `etl_validation.aux_day_min_flagged_vd` (= 20) xe-ngày bị cờ. Gate R1 ≤ 2% chỉ áp cho các ngày không phải ngày aux. Nếu không có ngày nào để xét thì gate **FAIL**, không được PASS rỗng.
  - Ghi số dòng bị bỏ theo từng quy tắc (R1, R2) và theo ngày vào funnel.
  - Gate (REVIEW #2-P2a):
    - Tỷ lệ đoạn (0 < dt ≤ 60 s) > 85 km/h ngày 26/03 sau R1+R2 phải **≤ 0.15%**, so với 0.785% trước đó. Ngày 22/03 không được tăng.
    - Các ngày thường mất ≤ 2% ping do R1.
    - Bỏ gate "±3% số ping/ngày": R1 bỏ cả hai bản sao nên số ping các ngày bị ảnh hưởng **sẽ thấp hơn** ngày thường, và đó là kết quả đúng.
- Gắn cờ `is_outage_slot` ở mức **slot 15 phút**, join với `results/01_outage_slots.csv` (S1.1b). Giữ cờ này trong lake; các phase sau tự lọc theo cờ.
- Sửa `pipelines/common/cleaning.py` và `schema.py` cho khớp. Code hiện tại coi x=lat là chuẩn và mặc định `ignition=True` khi thiếu, **cả hai đều sai** với dữ liệu thật.
- Output: `data/lake/pings/` partition theo `date_vn`, Snappy Parquet.
- Ghi `results/02_etl_funnel.json`: số bản ghi sau từng bước lọc (đây là "cleaning funnel" thật), dung lượng Parquet, thời gian chạy từng ngày.
- Gate: tổng in − tổng loại = tổng out (đối soát đúng từng bước); tổng in = tổng ở S1.1.

**S2.2 Tạo segment (cặp ping liên tiếp)** `pipelines/batch/02_segments.py`
- Window `partitionBy(vehicle, date_vn).orderBy(datetime)`: lấy ping trước → `dt`, `dist` (haversine), `v_seg = dist/dt`.
- Segment hợp lệ: `0 < dt ≤ 60 s` (lấy theo phân phối ở S1.1), `v_seg ≤ 85 km/h` (loại nhảy GPS).
- Gán segment vào ô của **điểm giữa** segment; gán slot 15 phút theo thời điểm đầu.
- Cờ `is_dwell_seg`: cửa mở ở một trong hai đầu, hoặc `ignition=false`.
- Cờ `is_layover`: xe đứng yên (`v_seg < 1 km/h`) liên tục > N phút (đầu bến / nghỉ). N lấy trong config.
- Output: `data/lake/segments/` partition theo `date_vn`.
- Gate:
  - Tương quan `speed` báo cáo vs `v_seg` (trên segment chạy) → ghi vào `results/02_speed_validation.json`. Milestone nói r = 0.95; phải tái lập được hoặc cập nhật số.
  - % segment hợp lệ, % dwell, % layover được ghi lại.

**S2.3 Unit tests** cho: sửa tọa độ, haversine, gán ô, gán slot qua mốc nửa đêm, dedup, cờ dwell. Dùng fixture nhỏ tự viết với kết quả mong đợi tính tay.
- **Test phải gọi đúng hàm mà batch job chạy** (REVIEW #2-P2). Mỗi logic (R1, R2, cell_id, slot, dwell_seg, layover) chỉ được có **một** bản cài đặt Spark trong `pipelines/common/`; `02_etl.py` / `02_segments.py` import hàm đó, không được viết lại inline. Không giữ hai bản Python và Spark khác nhau cho cùng một quy tắc.
- Gate: `pytest tests/` pass. Sau khi refactor, chạy lại S2.1 và S2.2 phải ra **đúng** các số cũ (rows_out, valid, dwell, layover, moving, r).

> **Facts Phase 2** (REVIEW #2-P2, đã dựng lại độc lập ngày 01/04 và khớp từng con số):
> - 93,047,506 ping sạch; 89,605,683 segment hợp lệ; 57.5% là segment moving.
> - Độ tương quan giữa `v_seg` và speed báo cáo (trung bình hai đầu) trên segment moving:
>   - r = 0.945 trên toàn bộ;
>   - r = 0.930 khi chỉ xét speed báo cáo > 0;
>   - r = 0.950 khi bỏ cả outage và aux.
> - Sai lệch hệ thống: v_seg cao hơn speed báo cáo +0.85 km/h.
> - Space-mean trên segment moving là 18.38 km/h. Report phải nêu **cả ba** giá trị r, không chọn riêng con số đẹp.
> - Layover khi máy vẫn nổ: 95% thời gian nằm trong 50 ô, và 99% trong số đó là ô bến/bãi. Chỉ 0.8% rơi vào giờ cao điểm ngoài bến bãi, nên layover **không** che mất kẹt xe.
> - Segment phủ 4,940 ô (Milestone ghi 1,894 ô): S3 phải đặt ngưỡng độ phủ tối thiểu theo ô.

**🔍 REVIEW #2-P2** (các vòng #2, #2b, #2c, #2d đã dùng cho Phase 1) — gửi: `02_etl_funnel.json`, `02_speed_validation.json`, code S2.1–S2.3.

---

### PHASE 3 — Bảng cell × 15-min, free-flow, coverage  (P0)

**S3.1 Bảng tổng hợp** `pipelines/batch/03_cell_slot.py`
- Lọc segment chạy (không dwell, không layover). Với mỗi `(cell, date, slot)`:
  `v_sm = Σdist / Σdt` (space-mean), `n_buses` (distinct), `n_segments`, `total_dt`.
- Output: `data/lake/cell_slot/`.

**S3.2 Free-flow & historical profile — CHỈ trên tập TRAIN** `pipelines/batch/04_baselines.py`
- Free-flow `v_ff(cell)` = P85 của **`v_sm` cell-slot** (từ `data/lake/cell_slot/`) trong khung free-flow (theo config, ngày thường, train, không outage), chỉ lấy cell-slot có `total_dist_m ≥ min_cell_slot_dist_m` (= 150 m). Nếu ô có < `min_ff_cell_slots` cell-slot thì fallback sang P85 của các giờ thấp điểm; ghi cờ `ff_source`.
  - **REVIEW #2-P2c sửa định nghĩa.** Bản cũ lấy P85 của `v_seg` (segment ~10 s), nhưng `r = v_sm / v_ff` dùng `v_sm` cell-slot, tức hai vế khác mức tổng hợp.
    - Đo trên tập train, giờ 5–6 ngày thường, 2,009 ô: P85 của `v_seg` cao hơn P85 của `v_sm` khoảng 7% (median), có ô cao hơn tới 22%.
    - Hệ quả: % cell-slot "kẹt" (r < 0.4) ban ngày là **11.5%** nếu dùng `v_seg`, và **7.5%** nếu dùng `v_sm`. Chênh 50% ở con số chính của RQ1.
  - Loại xe-ngày aux không đổi `v_ff` (tỷ lệ median 1.000), nên không cần lọc aux ở bước này.
  - **REVIEW #2-P3a: ngưỡng độ tin cậy phải theo quãng đường, không theo thời gian.** `total_dt` tỷ lệ nghịch với tốc độ, nên lọc theo dt là ưu tiên giữ slot chậm.
    - Ở khung free-flow, lọc `dt ≥ 60 s` giữ 82.9% slot < 20 km/h nhưng chỉ giữ 44.6% slot ≥ 35 km/h. Trên cùng 950 ô, `v_ff` giảm 3% với dt ≥ 60 s và 9% với dt ≥ 120 s.
    - Lọc `total_dist_m ≥ 150 m` giữ 88–93% slot ở mọi dải tốc độ, nên `v_ff` không đổi, MAD giảm từ 4.25 xuống 2.16 km/h, và số ô có `v_ff` tăng từ 1,443 lên 1,764.
    - Quy tắc này áp dụng cho `v_ff`, historical profile và **mọi bước gán nhãn RQ1 về sau**.
  - Báo cáo độ nhạy của `v_ff` với `min_cell_slot_dist_m` ∈ {0, 150, 250}.
  - Báo độ phủ **có trọng số**: % bus-km ban ngày nằm trong các ô có `v_ff`. Với ngưỡng dt cũ con số này là 96.9%, nên 2,532 ô không có `v_ff` chủ yếu là vùng ven ít xe.
- Historical profile theo `(cell, day_type ∈ {weekday, sat, sun_holiday}, slot)` — dùng day_type thay vì day_of_week để mỗi nhóm có đủ mẫu.
- Gate:
  - Assert trong code: `max(date dùng để tính) ≤ train_end`.
  - Phân phối `v_ff` hợp lý (in p5/p50/p95); số ô có `v_ff` vs 1,894 ô của Milestone.

**S3.3 Coverage & chọn cửa sổ** → `results/03_coverage.json`
- % (cell, slot) có ≥ 2 xe với cửa sổ 5 / 15 / 30 phút (Milestone: 24% / 64%). Tính lại thật.
- Độ nhiễu ước lượng (độ lệch chuẩn `v_sm` giữa các cửa sổ liền kề) theo kích thước cửa sổ.
- Bỏ "responsiveness score" bịa; chỉ dùng chỉ số đo được.
- Gate: file tồn tại, số được tái lập; nếu khác Milestone → cập nhật và ghi chú trong report.

---

### PHASE 4 — RQ1: Estimation + EDA cốt lõi  (P0)

**S3.4 Bằng chứng phương pháp** `pipelines/batch/03_method_evidence.py` → `results/03_method_evidence.json` (P0, vì report cuối sẽ dẫn các số này).
- Mọi số mà reviewer tự tính và ghi trong khối Facts phải được **tái tạo bằng script trong repo**. Facts trong PLAN **không phải** nguồn hợp lệ cho report (luật 1). Gồm 5 khối:
  1. `thin_slot_bias`: tính trên tập train, ngày thường, 7–18h, NOT outage, ô có `v_ff`.
     - r < 0.4 và r > 1.2 ở slot < 150 m so với slot ≥ 150 m; số segment và dt trung bình.
     - Median tỷ số v(mỏng) / v(dày) khi so cặp cùng ô và cùng slot.
  2. `reliability_filter_speed_bias`: % slot free-flow được giữ lại theo dải tốc độ (< 20 / 20–35 / ≥ 35 km/h) với từng bộ lọc `dt ≥ 60`, `dist ≥ 150`, `n_buses ≥ 2`; median `v_ff` trên cùng tập ô.
  3. `vff_unit_consistency`: P85 `v_seg` so với P85 `v_sm` trên cùng tập ô; median r và % r < 0.4 ban ngày theo từng cách.
  4. `layover_location`: % thời gian layover khi máy nổ, cửa đóng nằm trong top-50 ô; % trong số đó là ô bãi đỗ (top-200 theo thời gian dwell + layover); % ngoài ô bãi đỗ trong giờ cao điểm.
  5. `aux_copy_direction` (trên 1 ngày aux, vd 26/03, đọc từ staging): trong các cặp bản sao fix khi đang chạy, % bản sớm đúng, % bản muộn đúng, % không phân định (chênh < 3 km/h).
     - Tiêu chí "đúng": tổng sai lệch giữa tốc độ ngầm định vào/ra và speed báo cáo nhỏ hơn.
     - Kèm % cặp cùng shard của 26/03 và 18/04.
- Gate: mỗi khối nằm trong khoảng ±10% tương đối so với số của reviewer trong Facts. Lệch hơn thì báo kèm trace, **không** chỉnh code cho khớp.

> **Facts Phase 3** (REVIEW #2-P3b, đã tự tính lại từ lake):
> - Có 1,934 ô có `v_ff` (P85 `v_sm`, train, ngưỡng ≥ 150 m), chiếm 99.3% bus-km ban ngày.
> - Ở cửa sổ 15 phút: 54.8% cell-slot của lưới (ô có `v_ff` × giờ phục vụ) có ≥ 2 xe. Tính trên các cell-slot **có quan sát** cùng miền đó thì là 74.6%.
> - Cửa sổ 15 phút được chọn vì bus-km có ≥ 2 xe tăng từ 61% (5 phút) lên 90%, và nhiễu giữa hai cửa sổ liền kề giảm từ 4.7 xuống 3.4 km/h.
> - **Slot mỏng (< 150 m) thiên chậm, không chỉ nhiễu.**
>   - r < 0.4 ở slot mỏng là 26.8%, so với 6.0% ở slot dày; đuôi nhanh (r > 1.2) chỉ 2.4% so với 1.4%.
>   - So cặp trong cùng ô và cùng khung giờ, slot mỏng chậm hơn 14%.
>   - Giả thuyết (chưa kiểm trực tiếp): slot mỏng chỉ chứa một đoạn đi ngang ô (trung bình 2 segment, 28 s), thường là lúc xe vào hoặc rời điểm dừng.
>   - Lọc ≥ 150 m làm % kẹt (r < 0.4) ban ngày giảm từ 7.6% xuống 6.0%. Report phải nêu rõ điều này.

**S4.1 Congestion index** `pipelines/batch/05_rq1_estimation.py`
- `r = v_sm / v_ff`; mức: free (≥0.8) / moderate / congested (<0.6) / severe (<0.4); confidence theo `n_buses`.
- Đầu vào: cell-slot có `total_dist_m ≥ min_cell_slot_dist_m`, NOT outage, ô có `v_ff`.
  - Profile "điển hình" phải **loại các khung cấm đường** (`parade_closure_events`) và tách riêng ngày lễ.
  - Mọi tỷ lệ % phải có hai phiên bản: theo số cell-slot và theo bus-km.
- Độ nhạy bắt buộc:
  - ngưỡng r (0.5 / 0.6 / 0.7);
  - lọc slot mỏng (0 m so với 150 m);
  - có và không có xe-ngày `is_aux_stream_vd`;
  - có và không có confidence `n_buses ≥ 2`.
- **Bổ sung REVIEW #3a:**
  - **Ô bến/bãi:** `is_terminal_cell` = ô có thời gian (dwell + layover) / tổng thời gian segment hợp lệ > `thresholds.terminal_cell_dwell_share` (= 0.5).
    - Số liệu chính của RQ1 **loại** các ô này; độ nhạy báo cả hai bản.
    - Lý do: có 26 ô có `v_ff` < 12 km/h, 18 ô trong số đó thuộc top-200 ô bãi đỗ. Ở đó `v_ff` là tốc độ xe xoay trở, nên r không có nghĩa.
    - Liệt kê mọi ô có `v_ff` < 10 km/h còn sót lại sau khi loại.
  - **`congestion_by_cell`:** chỉ xếp hạng ô có `n_peak_slots ≥ thresholds.min_rank_peak_slots` (= 50) và `peak_bus_km ≥ thresholds.min_rank_peak_bus_km` (= 20).
    - Lý do: 10/20 ô đứng đầu bảng hiện tại chỉ có 1–3 slot, < 1 bus-km.
    - Ô không đủ mẫu vẫn giữ trong file nhưng gắn `rank_eligible = false`.
> **Facts RQ1** (REVIEW #3a, reviewer đã tính lại khớp 4 chữ số thập phân; phạm vi: ban ngày 7–18h điển hình, ≥ 150 m, NOT outage, NOT khung cấm đường):
> - Tốc độ toàn mạng: ngày thường 17.43 km/h, cuối tuần 18.52 km/h, ngày lễ 19.89 km/h.
> - % r < 0.6 ngày thường: 22.4% theo slot, 20.0% theo bus-km.
> - **Đáy chiều vững:** 17h là giờ chậm nhất ở 29/32 ngày thường.
> - **Buổi sáng là cao nguyên 7–11h** (17.3–17.8 km/h), không có đỉnh rõ: giờ chậm nhất sáng rơi vào 7h ở 18/33 ngày, vào 9–10h ở 14 ngày. Report **không** được viết "đỉnh sáng 7h".
> - 0–1h có tốc độ 6–9 km/h (xe di chuyển trong bãi), nên RQ1 chỉ dùng giờ phục vụ.
- Output `results/rq1/`:
  - `time_of_day_profile.json`: median tốc độ & % ô congested theo giờ, tách weekday / weekend / holiday.
  - `congestion_by_cell.parquet|csv` (nhỏ): % thời gian congested ở giờ cao điểm cho mỗi ô.
  - `sensitivity_threshold.json`: % ô congested khi ngưỡng 0.5 / 0.6 / 0.7.
  - `dwell_filter_effect.json`: phân phối tốc độ trước/sau lọc dwell (thay bảng bịa cũ).

**S4.2 Kiểm chứng RQ1 (không có ground truth → kiểm chứng gián tiếp, phải ghi rõ trong report)**
- (a) Đồng nhất nội tại: `speed` báo cáo vs `v_seg` (S2.2).
- (b) Hợp lý theo thời gian: đáy tốc độ rơi vào 7–9h và 17–19h ngày thường; ngày lễ cao hơn.
- (c) Kiểm chứng bằng sự kiện: ngày cấm đường diễu binh → ô vùng trung tâm mất xe/giảm tốc (liên kết RQ4).
- (d) Định tính (P1): đối chiếu top-5 ô kẹt nhất với lớp traffic điển hình của Google Maps cùng khung giờ (ảnh chụp, ghi rõ là định tính).
- Gate: (a)(b) pass. Nếu (b) fail → nghi ngờ timezone/free-flow, quay lại S1.1/S3.2.
- (b) phải kèm **độ vững theo ngày**: phân phối giờ chậm nhất (sáng 5–11h, chiều 14–21h) tính trên từng ngày thường, cùng khoảng chênh (margin) giữa giờ đáy và giờ đứng thứ hai.
- (c) tốc độ của các xe còn lại trong polygon lúc cấm đường **không phải** tốc độ giao thông chung (có thể là xe ở bến trong vùng). Chỉ dùng số cell-slot và bus-km làm bằng chứng.

**S4.3 Gắn tên đường cho ô** (P1): reverse-geocode tâm ô của top-50 ô **có `rank_eligible = true`, không phải ô bến/bãi** (OSM Nominatim, ≤1 request/s, cache kết quả vào `results/cell_names.csv`). Cần thiết để insight đọc được ("Cộng Hòa gần Lăng Cha Cả" thay cho "hcmc_181_120").

**🔍 REVIEW #3** — gửi: `results/03_*`, `results/rq1/*`, hình vẽ.

---

### PHASE 5 — RQ3 Hotspots & RQ4 Event impact  (P0)

**S5.1 RQ3 – Bus delay** `pipelines/batch/06_rq3_hotspots.py`
- **Đơn vị là lượt (pass)**: các segment moving liên tiếp của cùng một xe trong cùng một ô.
  - `delay_pass = max(0, Σdt − Σdist / v_ff(cell))`.
  - **Không** kẹp về 0 theo từng segment. Đo trên ngày 01/04, gồm cả ô terminal: kẹp theo segment ra 1,517 bus-h, kẹp theo lượt ra 1,386 bus-h (thổi phồng 9.4%), không kẹp ra 1,228 bus-h. *(REVIEW #4 đính chính: số 1,377 ghi ở REVIEW #3b sai vì lượt không được cắt khi có khoảng hở thời gian.)* Script phải báo cả ba con số này.
- Phạm vi giống RQ1: ô có `v_ff`, NOT terminal, NOT outage. Profile điển hình loại khung cấm đường. Báo % bus-km nằm ngoài phạm vi.
- Tổng hợp theo ô, theo (ô, giờ), theo (ô, day_type): `total_delay_bus_hours`, `delay_per_pass` (delay trung bình mỗi lượt xe đi qua ô), `n_passes`.
- Xếp hạng top-50 theo (i) tổng delay (tác động) và (ii) delay/lượt (cường độ).
- **Độ ổn định:** chia dữ liệu ngày thường theo tuần → Spearman rank giữa các tuần, Jaccard top-20.
- **Độ nhạy:** xếp hạng có/không có lọc dwell (và lọc gần trạm OSM nếu làm S5.3).
- Độ tin cậy (P1): theo (ô, giờ cao điểm): `P90/P50` của `v_sm` → ô "không đoán trước được".
- Output `results/rq3/`.
- Gate: tổng delay toàn mạng có độ lớn hợp lý (đối chiếu: số bus-hours vận hành/ngày ≈ số xe × giờ chạy; delay phải là một phần nhỏ hơn con số đó). Jaccard/Spearman được báo cáo dù cao hay thấp.

**S5.2 RQ4 – Sự kiện** `pipelines/batch/07_rq4_events.py`
- Ngày treatment: các ngày cấm đường **đã xác minh bằng dữ liệu** (18/04 tối, 25/04, 27/04, và 30/04 khung 03–09h). Ngày 22/04 không dùng vì outage; trong report trình bày nó như một hạn chế của dữ liệu. Control: **cùng thứ trong tuần** ở các tuần bình thường trước đó.
- Vùng: (i) vùng cấm đường — polygon định nghĩa thủ công trong config, kèm link nguồn tin; (ii) phần còn lại.
- **Difference-in-differences** trên `v_sm` (và `r`) theo khung giờ cấm.
  - Dùng **3 vùng**: polygon / vành đai ≤ `rq4_ring_km` (= 1 km) quanh polygon / phần còn lại.
  - `v_sm` **trong** polygon lúc cấm là tốc độ của vài xe còn sót lại (REVIEW #3a), nên không dùng làm kết luận chính. Kết luận chính là **lan tỏa ở vành đai** (DiD vành đai so với phần còn lại) và **thay đổi số lượt** (`n_passes`).
  - Báo khoảng tin cậy bằng bootstrap theo ngày đối chứng; có ít ngày treatment thì ghi rõ hạn chế.
  - Khung 30/04 dùng `effective_window` sau mask outage (03:00–07:44).
- **Phát hiện detour bằng dữ liệu:** ô có `n_passes` giảm > X% vs control (xe không đi qua nữa) và ô có lượt tăng bất thường (đường vòng).
- Lễ 30/4–1/5: so với ngày thường → tốc độ tăng bao nhiêu ở các hotspot RQ3.
- Output `results/rq4/`.
- Gate: ô "mất xe" phải nằm trong/sát vùng cấm đường. Nếu không → xem lại ngày/polygon trước khi viết kết luận.
- **Chế độ phân luồng nhiều ngày (REVIEW #4).** Từ 18/04 đến hết 30/04, bus-km trong polygon chỉ còn khoảng 42% mức bình thường, **suốt cả ngày** chứ không chỉ trong khung cấm. Tỷ lệ bus-km trong polygon là 1.7–1.9%, so với 4.2–4.5% ở các ngày khác. Hiện tượng bắt đầu từ 05:00 ngày 18/04 và hết vào 01/05.
  - Nguồn tin mới khớp một phần: từ 17/04 thu hồi dải phân cách đường Lê Duẩn; từ 22–30/04 hạn chế xe theo khung giờ ở hơn 20 tuyến quận 1. Vì vậy đây là **phát hiện từ dữ liệu**.
  - Phải phát hiện bằng script trong repo, bằng chuỗi tỷ lệ bus-km của polygon theo ngày, và ghi vào config: `calendar.polygon_diversion_regime` gồm start, end, nguồn và cách phát hiện.
  - Ngày đối chứng của RQ4 **không được** nằm trong chế độ này. Bản S5.2 đầu dùng 20/04 làm đối chứng cho 27/04, và 23/04 làm đối chứng cho 30/04.
  - Tách hai hiệu ứng: (a) chế độ phân luồng, tức ngày không có khung cấm so với trước chế độ; (b) khung cấm, tức ngày sự kiện so với các ngày trong chế độ không có khung cấm.
  - Thay đổi `n_passes` và số ô detour phải ghi rõ là do (a) hay do (b).
- **Đọc kết quả (REVIEW #4b):** với số đếm (lượt, số ô detour), loại các ngày có outage trong khung xét, hoặc chuẩn hóa theo vùng `rest`. Hiệu ứng (a) phải đo **trong đúng khung giờ của từng sự kiện**, để kiểm được `a + b ≈ tổng`. 8/20 hotspot RQ3 nằm trong polygon hoặc vành đai, nên report RQ3 phải nêu độ nhạy theo chế độ phân luồng.
- **Suy luận:** CI bootstrap chỉ lấy mẫu lại trung bình của 4–5 ngày đối chứng, nên hẹp hơn dao động thật giữa các ngày. Phải kèm **test placebo**: lần lượt coi mỗi ngày đối chứng sạch cùng thứ (cả trước lẫn sau sự kiện) là "sự kiện giả", rồi tính DiD so với các ngày còn lại. Báo phân bố placebo, và thứ hạng của ngày sự kiện trong phân bố đó.

**S5.3 (P1) Lọc gần trạm dừng**: chạy `fetch_osm_roads.py` (bus stops OSM) → cờ `near_stop` (≤ 30 m) + tốc độ thấp → so sánh kết quả RQ3 có/không có lọc.

**🔍 REVIEW #4** — gửi: `results/rq3/*`, `results/rq4/*`.

---

### PHASE 6 — RQ2 Forecasting  (P0)

**S6.1 Feature table trên lưới đầy đủ** `pipelines/batch/08_features.py`
- Chọn ô đủ dữ liệu (≥ K slot có dữ liệu trong train; K trong config).
- Lưới đầy đủ: `ô × ngày × slot (05:00–22:00)`; `global_slot = day_index*96 + slot`.
- **Lag/lead bằng join trên `global_slot ± k`**, KHÔNG dùng `lag()` theo thứ tự dòng. Lag thiếu → điền giá trị historical + cờ `lag_k_missing`.
- Features: `r_t, r_t-1, r_t-2` (+ cờ missing), `n_buses_t`, trung bình `r_t` của 8 ô láng giềng (từ row/col của cell_id), hist profile (train-only), `v_ff`, hour, day_type, is_holiday, is_event.
- Target: `r_{t+1}` (+15 phút), `r_{t+2}` (+30 phút); nhãn `congested = r < 0.6`. Chỉ giữ dòng có target quan sát được và `n_buses ≥ 2`.
- **(REVIEW #5)** Thêm feature `hist_r_target` = hist profile tại **slot đích** `t+h`. Feature này hợp lệ vì lịch đã biết trước.
  - Baseline Historical phải dự báo bằng `hist_r_target`, không bằng `hist_r_t`. REVIEW #5 đo được: MAE +15 phút từ 0.1276 xuống 0.1250; MAE +30 phút từ 0.1305 xuống 0.1249.
  - Với **dòng train**, mọi feature hist phải tính theo kiểu **leave-one-day-out** (median của các ngày train khác, cùng ô, cùng day_type, cùng slot). Lý do: profile in-sample bám sát dữ liệu train hơn. MAE(hist so với `r_t`) là 0.1051 trên train, so với 0.1159 trên val. Dòng val và test dùng profile train như hiện tại.

**S6.2 Split (cố định trong config — đã chốt ở REVIEW #1)**
- Train: 20/03 → 13/04 · Validation: 14/04 → 17/04 · **Test: 18/04 → 10/05**.
- Tập test được **phân tầng theo ngày**, không cắt thành các khoảng liền nhau:
  - `test_event`: các ngày cấm đường (18, 22, 25, 27, 30/04 — sau khi Phase 1 xác minh bằng dữ liệu)
  - `test_holiday`: 30/04 → 04/05 (30/04 thuộc cả hai nhóm, báo cáo riêng)
  - `test_normal`: các ngày test còn lại (19–21, 23, 24, 26, 28, 29/04 và 05 → 10/05)
- Validation (14–17/04) chỉ gồm ngày thường, không có cuối tuần; chấp nhận được vì chỉ dùng để tune tham số. Model cuối train lại trên train + val.
- Script `tests/test_no_leakage.py`: assert profile/free-flow chỉ dùng train; mọi feature có timestamp ≤ t; tập train/test không giao nhau.

**S6.3 Train & evaluate** `pipelines/batch/09_rq2_forecast.py`
- Mô hình: (1) Historical (train profile), (2) Persistence (`r_t`), (3) Linear Regression, (4) GBTRegressor. Tuning nhỏ trên validation; train lại trên train+val rồi chạy test.
- Metric: MAE, RMSE (trên `r` và quy về km/h), Precision/Recall/F1 cho nhãn congested; **tách riêng** test-normal / test-event; tách theo confidence; **tách theo "onset"** (các slot mà `r_t ≥ 0.6` nhưng `r_{t+1} < 0.6`) — đây là nơi model có thể hơn persistence.
- **(REVIEW #5)** Phần phân loại:
  - Chọn ngưỡng quyết định `τ` (dự báo kẹt nếu `pred < τ`) trên **val** để tối đa F1. Báo kết quả cả với `τ = 0.6` lẫn với `τ` tối ưu, cho mọi mô hình.
  - Báo tỷ lệ nền (base rate) của nhãn congested.
  - Với tập "chỉ onset thật", chỉ báo recall và MAE. Precision ở đó luôn bằng 1 nên không có nghĩa.
- **(REVIEW #5)** Lưới tuning: nếu cấu hình tốt nhất nằm ở biên lưới thì mở rộng thêm một bước.
- **(REVIEW #5)** Phân tích theo vùng × chế độ: "trong chế độ" tách ngày cấm khỏi ngày không cấm; "ngoài chế độ" chỉ dùng 05–10/05 (bỏ các ngày lễ 01–04/05).
- Feature importance thật từ GBT.
- Output: `results/rq2/metrics.json`, `feature_importance.json`, `predictions_sample.parquet`; model vào `data/models/`.
- Gate:
  - `test_no_leakage.py` pass.
  - **Kiểm tra tỉnh táo:** nếu GBT tốt hơn persistence > 40% MAE ở +15 phút → nghi leakage, dừng và kiểm tra.
  - Kết quả được báo cáo **trung thực kể cả khi GBT ≈ persistence**. Khi đó phân tích "onset" là câu chuyện chính.

> **Lưu ý (REVIEW #4):** tập test (18/04–10/05) chứa chế độ phân luồng polygon 18–30/04 (xem S5.2). Báo lỗi dự báo riêng cho ô polygon và vành đai, trong và ngoài chế độ.

**🔍 REVIEW #5** — gửi: code S6.1–S6.3 + `results/rq2/*`.

---

### PHASE 7 — Speed layer streaming thật  (P0 bản tối thiểu, P1 bản đầy đủ)
*Đề tài là "Data streaming & Big Data Platform for Transportation" → phải có demo streaming chạy thật.*

**S7.1 Replay producer**: phát lại **1 ngày thật** (chọn 1 ngày thường và 1 ngày cấm đường) từ lake → Kafka topic `bus-gps-raw`, sắp theo thời gian, tốc độ phát lại cấu hình được. Log throughput thật.

- **(REVIEW #5b) Chọn ngày replay:**
  - Ngày thường: **01/04**, ngày tham chiếu đã có số delay và RQ3.
  - Ngày cấm đường: **27/04**, khung 03:00–13:00, đã xác minh, có đối chứng sạch, và không phải ngày aux. Hai ngày 18/04 và 25/04 đều là ngày aux stream: streaming không làm được R1/R2 (cần trạng thái theo xe), nên nếu phát lại dữ liệu thô sẽ bị lẫn bản sao.
  - Phát lại từ `data/lake/pings` (đã qua R1/R2), và ghi rõ trong report rằng làm sạch kiểu stateful nằm ở batch layer.

**S7.2 Spark Structured Streaming** `pipelines/streaming/speed_layer.py`
- Kafka → parse → làm sạch (dùng chung `common/cleaning.py`) → `withWatermark` → `dropDuplicatesWithinWatermark(vehicle, datetime)`.
- Window 15 phút, slide 5 phút; `approx_count_distinct(vehicle)`; tốc độ = trung bình `speed` báo cáo trên ping chạy (lý do: streaming không cần state theo xe; căn cứ là tương quan đã kiểm chứng ở S2.2 — ghi rõ trong report).
- `foreachBatch`: join `v_ff` (broadcast từ batch) → `r`, mức, confidence → upsert vào Postgres `live_cell_state` + append vào `cell_state_history`.
- (P1) Chấm điểm +15/+30 phút trong `foreachBatch` bằng GBT model đã lưu, lag lấy từ `cell_state_history`.
- Ghi `StreamingQueryProgress` (thời lượng micro-batch, số dòng nhập/giây) vào `results/07_streaming_metrics.json`.
- **(REVIEW #6)** Tốc độ stream:
  - Lấy trung bình `speed` trên **mọi ping không dwell** (`ignition` bật, `door_up` đóng, speed ≤ 85), **kể cả ping speed = 0**.
  - Lý do: ping cách đều nhau theo thời gian (khoảng 10 s), nên trung bình cộng theo thời gian xấp xỉ `Σdist/Σdt`. Bỏ ping speed = 0 tức là bỏ lúc xe dừng đèn, làm tốc độ bị đẩy lên.
  - REVIEW #6 giả lập ngày 01/04 07–10h: MAE_r giảm từ 0.109 xuống 0.082; kappa nhị phân tăng từ 0.50 lên 0.71; bias đổi từ +1.06 thành −0.77 km/h. Giữ bản `speed > 0` làm độ nhạy.
- **(REVIEW #6)** Thời gian giữa các hệ thống:
  - Truyền `window_start`/`window_end` dưới dạng **epoch số nguyên** (`unix_timestamp`), hoặc chuyển sang UTC tường minh. Không dùng `.replace(tzinfo=UTC)` lên datetime mà PySpark trả về, vì đó là datetime naive theo giờ máy.
  - Assert giờ ICT nhỏ nhất và lớn nhất của các cửa sổ khớp với khung giờ replay.
- **(REVIEW #6)** Đo lường:
  - Tổng `numInputRows` phải lấy từ `query.recentProgress` hoặc một `StreamingQueryListener`, và phải **bằng** số message producer đã gửi.
  - Latency lấy mốc **sau** khi `commit` vào Postgres, và đặt tên đúng: ingest → serving.

**S7.3 Kiểm chứng tính nhất quán Lambda**
- So sánh output streaming của ngày replay với output batch cùng ngày (cùng ô, cùng cửa sổ): MAE của `r`, % trùng mức. Chênh lệch nhỏ (do khác cách tính tốc độ, dữ liệu trễ) phải được giải thích.
  - **(REVIEW #5b)** Chỉ so các cửa sổ stream **trùng ranh giới slot 15 phút** của batch (bắt đầu ở :00, :15, :30, :45). Dùng cùng tập ô (non-terminal, có `v_ff`) và cùng ngưỡng ≥ 150 m (hoặc báo cả khi không lọc).
  - Stream tính trung bình speed báo cáo, còn batch tính `Σdist/Σdt`. S2.2 đã đo độ lệch +0.85 km/h và r = 0.93 cho ping có speed > 0. Phải dẫn số này (từ JSON) khi giải thích chênh lệch, và báo cả chênh lệch có dấu (bias), không chỉ MAE.
- Đo end-to-end latency: thời điểm ghi vào Postgres − thời điểm kết thúc window theo đồng hồ replay.
- Gate: job chạy **≥ 30 phút đồng hồ thật (wall-clock)** không crash (ví dụ replay 05–22h ở khoảng 34x); `07_streaming_metrics.json` có số thật; báo cáo nhất quán batch–stream.
- **(REVIEW #6)** Mức trùng nhị phân phải báo kèm **tỷ lệ nền** của cả batch lẫn stream, **Cohen's kappa**, và mức trùng của dự đoán tầm thường ("không bao giờ kẹt").

**🔍 REVIEW #6** — gửi: code + metrics + kết quả so sánh batch/stream.

---

### PHASE 8 — Serving & Dashboard trên dữ liệu thật  (P0 tối thiểu)

**S8.1 Backend**: endpoint chỉ đọc từ `results/*.json` (batch) và Postgres (live). Mỗi response trả kèm `_meta.source`. Không có số hằng phân tích trong code.

**S8.2 Frontend** (giữ MapLibre và design hiện tại, đổi nguồn dữ liệu):
- **Live map**: ô lưới tô màu theo `r` từ Postgres (đang replay), badge confidence.
- **Historical explorer**: chọn ngày + slot → bản đồ RQ1 từ batch.
- **Insights**: các tab Data quality (funnel thật) · RQ1 · RQ3 hotspots (top-N + bản đồ) · RQ4 parade (DiD + ô detour) · RQ2 benchmark · System performance (số đo thật).
- (P2) Overlay corridor: tính từ ô dọc polyline, không gõ tay free-flow.

**(REVIEW #6b) Lưu ý cho S8.1/S8.2 từ code hiện tại:**
- Backend đang mặc định `sqlite:///./hcmc_traffic_demo.db`. Live phải đọc Postgres `live_cell_state` (schema ở `pipelines/streaming/schema.sql`); thời gian trả về dạng ISO có offset hoặc epoch.
- Ngưỡng mức kẹt (0.8 / 0.6 / 0.4) đang gõ cứng trong `TrafficLegend.tsx` và `types/traffic.ts`. Đây là tham số phân tích, không phải hằng UI, nên phải lấy từ `config/project.yaml` qua một endpoint `/api/meta/thresholds`.
- Chuỗi "34 GB" trong `App.tsx` chưa có nguồn trong `results/`. Phải lấy từ `01_data_profile.json`; nếu không có thì bỏ.
- Bản đồ hiện vẽ theo corridor (polyline). Live map và RQ1/RQ3 phải vẽ theo **ô lưới** (polygon dựng từ `cell_id` bằng `spatial.lat_min/lng_min/grid_deg_step`). Corridor là P2.
- Insights RQ2 phải hiển thị đúng câu chuyện đã chốt: GBT tốt nhất về MAE, Historical đặt đúng slot thắng ở onset. RQ4 hiển thị chế độ phân luồng 18–30/04 và placebo kèm giới hạn.

**(REVIEW #7) Live map phải "live" thật:**
- `/api/v1/traffic/live` chỉ trả ô có `window_end ≥ max(window_end) − serving.live_staleness_minutes` (config, mặc định 15), **cùng `date_vn`/run với cửa sổ mới nhất**. Trả thêm số ô bị loại vì cũ.
- `make replay` phải xoá `live_cell_state` (hoặc khóa theo `run_id`) trước khi phát lại.
- KPI tốc độ: trung bình có trọng số theo `n_pings` (xấp xỉ trọng số thời gian), chỉ trên ô mới; ghi rõ cách tính trên UI. Không dùng trung bình không trọng số theo ô (bài học 14).

**S8.3 Audit "không bịa số"**
- Script `scripts/audit_results.py`: duyệt mọi file `results/*.json`, kiểm tra có `_meta` hợp lệ, liệt kê file nào được dashboard/report dùng.
- Review thủ công: `grep` các literal số trong `backend/app` và `frontend/src/components` → mỗi số còn lại phải là hằng UI (màu, kích thước), không phải kết quả.
- Gate: audit pass; demo chạy bằng `make up` + `make replay DAY=...` trên máy sạch.

**🔍 REVIEW #7** — gửi: diff backend/frontend + output audit.

---

### PHASE 9 — Report, Slides, Video Mini-project  (P0)
*Bắt đầu viết khung report song song từ Phase 4; Phase 9 là hoàn thiện.*

**S9.1 Bảng/hình tự sinh**: `scripts/build_report_assets.py` đọc `results/` → xuất bảng (markdown/LaTeX) + hình vào `report/assets/`. Không chép số bằng tay.

**S9.2 Final report** (~15–25 trang, PDF). Cấu trúc:
1. Abstract
2. Introduction: bối cảnh, stakeholder (MCPT), goal, RQ1–RQ4, đóng góp
3. Related work (ngắn, trích dẫn thật — bus as probe / floating car data, travel-time estimation, short-term traffic forecasting)
4. Dataset & Data quality (Phase 1–2, funnel thật)
5. System architecture (Lambda: batch + speed layer + serving), lý do chọn công nghệ
6. Methodology: làm sạch, segment & space-mean speed, free-flow, congestion index, delay metric, DiD, forecasting & split
7. Results: RQ1, RQ2, RQ3, RQ4 (mỗi RQ: kết quả → ý nghĩa → quyết định gợi ý)
8. System evaluation: thời gian ETL, throughput Kafka, độ trễ micro-batch, nhất quán batch–stream
9. Discussion & Limitations: không có ground truth, độ thưa, dwell, chỉ 31 tuyến/50 ngày, giả định free-flow
10. Conclusion & Future work
11. Appendix: tái lập (lệnh `make`), **"Thay đổi so với Milestone 1"**, phân công thành viên

**S9.3 Slides Mini-project** (~12–15 slide): Problem & goal → Data → Kiến trúc → Data challenges & cách xử lý → RQ1 → RQ3 → RQ4 → RQ2 → Hiệu năng hệ thống → Demo → Limitations → Kết luận.

**S9.4 Video Mini-project**: theo slides + demo live (replay ngày cấm đường trên bản đồ). Mỗi thành viên trình bày phần mình. Upload YouTube *unlisted* hoặc Drive "anyone with link"; **mở thử link bằng cửa sổ ẩn danh**.

- Gate Phase 9: mỗi số trong report/slides có trong `results/` (kiểm tra chéo bằng S9.1); một thành viên chưa viết phần đó đọc soát toàn bộ report.
- **(REVIEW #7b) Rủi ro riêng của Phase 9:**
  - **Trích dẫn:** chỉ dùng tài liệu có DOI hoặc URL kiểm được. Mỗi mục ghi rõ "đã mở và đọc tóm tắt". Tuyệt đối không bịa tác giả, năm hay tên bài. Không chắc thì để `[CẦN NHÓM BỔ SUNG]`.
  - **Số mô tả dữ liệu** (số ngày, số xe, số tuyến, dung lượng) phải lấy từ `01_data_profile.json` / `02_etl_funnel.json`. Câu "31 tuyến/50 ngày" ở phần Limitations trong PLAN **chưa được kiểm**, phải thay bằng số thật.
  - **Nội dung cần nhóm cung cấp:** phân công thành viên, "Thay đổi so với Milestone 1" (tài liệu Milestone 1 không có trong repo), ngôn ngữ của report. Để placeholder, không tự viết.
  - **Limitations** tổng hợp từ các review: không có ground truth; độ phủ (i') 74.6% và khoảng 70% ô live chỉ có 1 xe; luồng aux và các outage; giả định free-flow (P85 05–06h, ô fallback, loại ô terminal); RQ4 chỉ có 1 ngày treatment mỗi giai đoạn, 22/04 bị outage, chế độ phân luồng phát hiện từ dữ liệu, placebo có p_min = 1/6; Jaccard top-20 theo tuần khoảng 0.44–0.49; GBT chỉ hơn Historical đặt đúng slot khoảng 7–8% và thua ở onset; stream báo kẹt quá tay (giả thuyết layover CHƯA KIỂM); tên phường từ OSM là tên sau sáp nhập.
  - Phase 7 và Phase 8 chưa có PhaseN-Report: sinh từ JSON như Phase 6.

**🔍 REVIEW #8** — gửi: report PDF + slides.

---

### TRACK S — Seminar (chạy song song từ Phase 2, 1 thành viên phụ trách)  (P0)

Yêu cầu: chủ đề **khác 10 bài giảng**, được phép lấy từ mini-project; slides & video **khác** của mini-project.

**SS.0 Đọc tài liệu môn học (bắt buộc trước SS.1)** — thư mục `../Big Data/` (15 file PDF):
- Đọc **toàn bộ** `_Intro_Big data_2026-2027-HK1 (IMP).pdf` (23 trang). Các điểm chính (reviewer đã đọc ngày 03/12):
  - Danh sách 10 bài giảng ở trang 14: Intro · MapReduce & Spark · Finding similar items (LSH) · Dimensionality reduction · Data streaming · PageRank · Recommender systems · Clustering · Graph computing · Visualization & Review.
  - Yêu cầu seminar ở trang 16: chủ đề **khác 10 bài giảng**, được lấy từ mini-project; nộp **slides + tài liệu + link video**; hạn 12/12/2026; chiếm 20%.
  - Danh sách chủ đề gợi ý ở trang 20–23. Giảng viên là Thoai Nam (HPC Lab), khớp với README.
- Đọc 14 file bài giảng còn lại; có bản trùng (LSH ×2, dimred ×2, recsys ×2, clustering ×2). Nhiều file **chủ yếu là hình**, nên phải render từng trang thành ảnh và xem, không chỉ trích chữ.
- Kết quả quét từ khóa của reviewer: `Data Streaming_Lecture.pdf` có Kafka (13 lần), "exactly-once", Bloom và Count-Min, nên **phương án 3 bị trùng → loại**. Không bài nào nhắc H3, Geohash, spatial index, Sedona hay map-matching.
- **(REVIEW SS.0, 03/12) PASS, còn sửa nhỏ SS.0b.**
  - Reviewer tự đếm lại 15/15 file: số trang khớp tuyệt đối. Các trang có từ khóa và phần đối chiếu 4 cặp file trùng cũng khớp.
  - Các điểm cần sửa:
    - (a) Demo A gọi 27/04 là "ngày sạch", nhưng 27/04 là Tổng duyệt (config `parade_closure_events`, cấm xe 03–13h) và nằm trong chế độ phân luồng 18–30/04.
    - (b) Thiếu `exactly-once` ở Data Streaming p.22 (5 lượt khớp, không phải 4).
    - (c) Ghi "Mục 9 Limitations" có nói tới hạn chế gộp hai chiều đường. Thực tế §9 không có ý này; chỉ có ở §10 Future work (dòng 334).
    - (d) Bảng "trích nguyên văn" ở `seminar/README.md` §4 trộn ghi chú suy luận cho mục #14.
  - Các điểm reviewer bổ sung:
    - Trang 20–21 có tiêu đề "Project & seminar topics", còn trang 22–23 chỉ là "Project topics". Vì vậy Trino #5 nằm trong danh sách hợp lệ cho seminar. Phương án A và B dựa vào câu "Topic can be got from mini-project" ở trang 16.
    - Mục #0 "See the attached topic list in LMS" chưa có trong thư mục, nên **nhóm phải mở LMS xem danh sách này**.
    - `Chapter 4_MapReduce.pdf` không có chữ "Spark" nào, nhưng tên bài 2 có "& Spark". Seminar A không được dạy lại Spark cơ bản.
    - LSH p.12–13 có Haversine/GPS và Manhattan "grid-based"; Graph p.34–40 có k-NN graph (NN-Descent). Seminar A cần 1 slide "khác gì bài 3 / bài 9" và không trình bày Geohash/H3 như một dạng LSH.

**SS.1 Chốt chủ đề** — ✅ **ĐÃ CHỐT (03/12/2026): Phương án A** — *"Spatial Indexing cho dữ liệu quỹ đạo lớn: Geohash vs H3 vs S2 và Apache Sedona trên Spark"*. Nhóm vẫn nên xem danh sách chủ đề đính kèm trên LMS (#0) để chắc không có quy định khác. Các phương án đã cân nhắc:
1. **Spatial indexing & distributed geospatial processing cho dữ liệu quỹ đạo lớn** — Geohash vs Uber H3 vs Google S2, Apache Sedona trên Spark. Gắn trực tiếp với lưới ô của project; demo nhỏ: so sánh lưới vuông với H3 trên dữ liệu bus.
2. **Map-matching quỹ đạo GPS** (HMM map-matching, OSRM/Valhalla) — vì sao project dùng lưới ô thay vì map-matching.
3. ~~**Stateful stream processing & exactly-once**~~ — **LOẠI** (trùng `Data Streaming_Lecture.pdf` p.14–15, 22, 31, Kafka p.12–22). Dự phòng thay thế: **Trino/Presto** (gợi ý #5, trang 21, thuộc danh sách "Project & seminar topics").
- Gate: chủ đề không trùng bài giảng (ghi tên 10 bài giảng vào `seminar/README.md` để chứng minh).

**SS.2 Nội dung**: khái niệm → cách hoạt động → so sánh/đánh đổi → demo nhỏ trên dữ liệu project → khi nào nên dùng.

**SS.3** Slides seminar (~15 slide) + video seminar riêng. Gate: link video mở được ở chế độ ẩn danh.

---

### PHASE 11 — Giao diện v2: dễ nhìn hơn và có chế độ hành động (P1, thêm sau góp ý của nhóm ngày 04/12)

Góp ý của nhóm khi xem dashboard:
- Màu đậm, khó nhìn; chỉ nên để đỏ cho kẹt nặng.
- Trục thời gian không chạy.
- Đường xe chạy hiện thành ô vuông; không xem được từng tuyến.
- Insight chỉ hiển thị số liệu, chưa giải quyết vấn đề gì.

Sự thật dữ liệu cần nhớ (**ĐÍNH CHÍNH 04/12**: reviewer từng nói "không có mã tuyến" là SAI):
- `pings` không có cột tuyến, nhưng có file `data/raw/archive/vehicle_route_mapping.csv` (config `paths.vehicle_route_mapping`; cột vehicle, route_id, route_no).
  - Profile: 31 mã tuyến sau khi chuẩn hoá (bỏ số 0 ở đầu, ví dụ "01" → "1"), 100% ping có xe nằm trong file.
  - Reviewer kiểm ngày 01/04: 468/468 xe có tuyến, trong đó 277 xe chỉ 1 tuyến, **191 xe nhiều tuyến**, tổng cộng 26 tuyến có chạy.
- GPS gửi khoảng 10 s một lần (p50 = 10 s, p95 = 31 s), nên nối các ping liên tiếp sẽ ra đường bám sát mặt đường.
- `cell_state_history`: run `s7b_soak_0401` (01/04, 04:50–21:55, 206 cửa sổ) và `live_demo_2025-04-27` (27/04, 06:50–09:55, 38 cửa sổ).
- `predictions_sample.parquet` chỉ có ngày 18/04.

**S11.1 Màu (ĐÃ XONG, 6cc345a):** đúng yêu cầu, nhưng nhóm thấy ô vuông rời rạc vẫn xấu → thêm chế độ đường liền ở S11.2.

**S11.2 Mạng tuyến dạng đường liền + chọn tuyến (P0, ưu tiên 1)**
- Script batch sinh `results/routes/` kèm `_meta`:
  - Gán tuyến theo xe-ngày: xe 1 tuyến thì gán thẳng; xe nhiều tuyến thì so độ trùng (Jaccard) giữa tập ô xe đi qua với "dấu chân" của từng tuyến ứng viên (dấu chân lấy từ các xe 1 tuyến). Ngưỡng tối thiểu để trong config. Ghi độ tin cậy; dưới ngưỡng thì để "chưa gán".
  - Hình tuyến: cặp ping liên tiếp, cùng xe, không dừng, dt ≤ 30 s, dài ≤ 300 m → đoạn thẳng. Bắt 2 đầu mút vào lưới mịn khoảng 50 m, bỏ trùng, chỉ giữ đoạn xuất hiện ≥ N lần (lọc nhiễu) → mạng đường liền theo từng tuyến.
- Bản đồ: chế độ "Mạng tuyến (đường liền)" làm mặc định; chế độ "Ô phân tích 275 m" để bật thêm. Màu mỗi đoạn = mức kẹt của ô chứa trung điểm đoạn ở cửa sổ đang xem. Kẹt nặng thì nét đỏ đậm và dày; không có dữ liệu thì nét xám mảnh.
- Chọn tuyến (tìm theo số tuyến): làm nổi tuyến đó, làm mờ các tuyến khác, zoom vừa tuyến. Hiện xe đang chạy trên tuyến ở cửa sổ đó. Panel tuyến: số xe, tốc độ TB, % chiều dài đang kẹt nặng, 3 đoạn chậm nhất (bấm để bay tới), biểu đồ tốc độ theo giờ (batch, có `_meta`).

**S11.3 Phát lại theo thời gian (P0)**: thanh trượt và nút ▶ trên `cell_state_history`. Áp cho cả hai chế độ. Có nhãn "LIVE" hoặc "PHÁT LẠI"; KPI tính theo cửa sổ đang xem.

**S11.4 Tab "Hành động" (P0: a–c; P1: d)**
- (a) Điểm nóng RQ3, kèm **các tuyến đi qua** → ưu tiên chỗ ảnh hưởng nhiều tuyến nhất.
- (b) Sự kiện 30/04: ô mất/tăng lượt, kèm **tuyến bị phân luồng**.
- (c) Cảnh báo bất thường: r live thấp hơn hẳn r lịch sử cùng slot, kèm tuyến bị ảnh hưởng.
- (d, P1) Dự báo cho run 27/04 (tập test).

Gate: test API cho endpoint mới; ảnh chụp từ trình duyệt thật; cập nhật hình dashboard trong report/slides bằng script.

### PHASE 10 — Đóng gói & nộp bài  (P0)

**S10.1 Repo sạch**: README viết lại (goal, RQ, cách chạy từng phase, cấu trúc, cách lấy dataset); không có `.env`/secret; không có raw data; tag `v1.0-final`.
- **Kiểm provenance:** mọi `results/*.json` phải có `_meta.config_hash` bằng hash của config hiện tại, và script không đổi kể từ `_meta.git_sha`. File nào lệch thì chạy lại. Đã biết: `01_data_profile.json` lệch hash từ S2.1b, vì khóa `near_dup_*` được chuyển sang khối `cleaning`.
- Mọi số runtime đưa vào report phải lấy từ một lần chạy **không bị ngắt** (chạy với `caffeinate -i`).
**(REVIEW #9a) README:** mọi số phải sinh từ JSON/config; có test tự động kiểm mọi đường dẫn và mọi `make <target>` mà README nhắc tới; README và `docs/` cũng phải qua bộ kiểm số.

**S10.2 Kiểm tra trên máy sạch**: clone mới → làm theo README → `make test` + `make up` chạy được (batch có thể chạy trên sample để kiểm tra luồng).
**S10.3 Checklist nộp:**
- [ ] D1 `CO5135_MiniProject_Final_<Nhom>.pdf`
- [ ] D2 Source: link GitHub (tag `v1.0-final`) + file zip
- [ ] D3 Slides Mini-project (PDF)
- [ ] D4 Link video Mini-project (đã test ẩn danh)
- [ ] D5 Slides Seminar (PDF)
- [ ] D6 Link video Seminar (đã test ẩn danh)
- [ ] Nộp trước 22:00 ngày 11/12; chụp màn hình xác nhận nộp

**🔍 REVIEW #9 (final)** — checklist trên + đọc lướt toàn bộ gói nộp.

---

## 3. Thứ tự & song song hóa

```
Phase 0 ─► Phase 1 ─► Phase 2 ─► Phase 3 ─┬─► Phase 4 ─► Phase 5 ─┐
                                          │                       ├─► Phase 8 ─► Phase 9 ─► Phase 10
                                          └─► Phase 6 ────────────┤
                         Phase 7 (sau Phase 3; cần v_ff) ─────────┘
Track S: bắt đầu sau Phase 0, chạy song song đến trước Phase 10
Khung report: bắt đầu từ Phase 4
```
Gợi ý phân vai 3 người: **A** Data engineering (Phase 0–3, 7) · **B** Analytics/ML (Phase 4–6) · **C** Serving/Dashboard (Phase 8) + Seminar + ghép report. Mọi người viết phần report của mình.

## 4. Cut-line (khi trễ, cắt theo thứ tự này — từ trên xuống)

1. P2: overlay corridor, thời tiết, phân tích lịch chạy so với Table 2 (cần suy ra tuyến cho từng xe — khó)
2. P1: reverse-geocode tên đường (S4.3) → dùng tọa độ + ảnh bản đồ
3. P1: lọc gần trạm OSM (S5.3)
4. P1: chấm điểm forecast trong streaming (S7.2) → streaming chỉ làm estimation
5. P1: Historical explorer trên dashboard → chỉ giữ Live map + Insights
6. Chạy toàn bộ trên một phần dữ liệu (vd 4 tuần), **nêu rõ trong report**

**KHÔNG BAO GIỜ cắt:** số liệu thật, kiểm tra leakage, report, video, seminar, phần Limitations trung thực.

## 5. Chuẩn file kết quả (`results/`)

Mọi file JSON có dạng:
```json
{
  "_meta": {
    "script": "pipelines/batch/06_rq3_hotspots.py",
    "git_sha": "abc1234",
    "generated_at": "2026-12-05T14:03:00+07:00",
    "input": "data/lake/segments",
    "date_range": ["2025-03-20", "2025-05-10"],
    "filters": "moving segments, non-dwell, non-layover",
    "rows_in": 98123456,
    "runtime_s": 812.4,
    "config_hash": "…"
  },
  "data": { }
}
```
Viết qua một helper chung `pipelines/common/results.py::write_result(name, data, meta)`.

## 6. Mẫu STEP REPORT (dán cho reviewer)

```
STEP: S2.2 — Tạo segment
STATUS: PASS | FAIL | PARTIAL
COMMIT: <sha>
LỆNH ĐÃ CHẠY:
  <copy nguyên lệnh>
OUTPUT THẬT (trích log, không tóm tắt lại bằng lời):
  <...>
FILE KẾT QUẢ: results/02_speed_validation.json  (dán nội dung nếu < 50 dòng)
GATE:
  - [x] tương quan speed vs v_seg = 0.93 (Milestone 0.95)
  - [ ] ...
SAI KHÁC SO VỚI PLAN / GIẢ ĐỊNH MỚI:
  <...>
VẤN ĐỀ / CÂU HỎI:
  <...>
```

## 7. Change log
| Ngày | Step | Thay đổi | Lý do |
|---|---|---|---|
| 01/12/2026 | — | Tạo plan | Review: prototype dùng số giả lập; chuyển sang phân tích trên dữ liệu thật |
| 01/12/2026 | S1.0, S1.1, S2.1 | Thêm bước staging Parquet; profile thêm độ phủ thời gian, trùng lặp giữa các shard, ngữ nghĩa field, xác minh ngày cấm đường bằng dữ liệu; ETL dedup toàn cục, sửa hướng tọa độ và mặc định ignition | REVIEW #1: shard chồng thời gian và có trùng lặp; field thiếu = mặc định protobuf; tọa độ thật là x=lng |
| 01/12/2026 | S6.2 | Split: train 20/03–13/04, val 14–17/04, test 18/04–10/05 phân tầng event/holiday/normal | REVIEW #1: hợp luyện 18/04 và 22/04 làm hỏng split cũ; phân tầng theo ngày giữ được nhiều ngày test bình thường hơn |
| 02/12/2026 | S1.1, S2.1, S5.2 | Thêm file outage theo quy tắc; tie-break dedup theo số field không-null; RQ4 chỉ dùng các ngày cấm đường đã xác minh | REVIEW #2: có outage toàn TP trùng khung cấm đường; "30% xung đột" chủ yếu là sai số float |
| 02/12/2026 | S1.1 (làm lại) | Review sâu (đọc code + quét lại 517 shard): thêm outage 21/04, near-duplicate, xe ngoài vùng, chỉ số verify theo tỷ trọng; S1.1 phải sửa và chạy lại trước S2.1 | REVIEW #2 (bản đầy đủ) |
| 02/12/2026 | S1.1b, S2.1 | Outage chuyển sang mức slot 15 phút (`01_outage_slots.csv`, kết hợp tỷ lệ ping và tỷ lệ số xe); bỏ tham số riêng `parade_apr30_clean_window_ict`; S2.1 gộp near-duplicate (luồng ping phụ báo lại vị trí cũ); sửa lại facts về xung đột tọa độ | REVIEW #2b: outage không khớp ranh giới giờ (21/04 10:45, 22/04 02–03h bị sót, 30/04 07:49); near-dup là luồng cùng shard, làm méo tốc độ từng đoạn |
| 02/12/2026 | S1.1c | Đệm ±1 slot quanh episode outage (`outage_guard_slots`), CSV có cột `flag_reason`; ghi rõ outage trong tập train | REVIEW #2c: slot biên 21/04 10:45, 30/04 07:45, 26/03 20:15/20:45 bị suy giảm một phần nhưng không bị gắn cờ; 4 episode mới trong train đều là outage thật |
| 02/12/2026 | S2.1 | Thêm bước loại xe-ngày > 50% ping ngoài bbox (tham số `cleaning.vehicle_day_max_outside_bbox_pct`); đổi tên điểm review Phase 2 thành REVIEW #2-P2 | REVIEW #2d: Phase 1 (S1.0–S1.2) đóng; quy tắc xe-ngày đã nằm trong facts nhưng chưa có trong S2.1 |
| 02/12/2026 | S2.1b | Near-dup tách thành R1 (bỏ **cả hai** bản sao fix khi đang chạy, trong cửa sổ 30 s) + R2 (quy tắc cũ cho ping đứng yên); thêm cờ `is_aux_stream_vd`; thay gate ±3% số ping bằng gate tỷ lệ đoạn > 85 km/h ≤ 0.15% | REVIEW #2-P2a: bản sao lệch cả hai chiều, không field nào phân biệt hai luồng, chọn bản theo speed thì vòng vo với gate S2.2; mô phỏng 26/03 giảm từ 0.785% xuống 0.122% |
| 02/12/2026 | S2.1c, S10.1 | Cờ `is_aux_stream_vd` đổi sang tiêu chí "% ping bị R1 bỏ > 10%"; định nghĩa ngày aux; gate không được PASS rỗng; S10.1 thêm bước kiểm provenance và runtime | REVIEW #2-P2b: G3 PASS rỗng (`non_aux_days_count = 0`); cờ cũ không đặc hiệu; giải thích "xe có chu kỳ gửi nhanh" không đúng (median dt vẫn 10 s); runtime bị tính cả thời gian máy sleep |
| 02/12/2026 | S2.3b | Test phải gọi đúng hàm mà batch job chạy; mỗi quy tắc chỉ có một bản Spark trong `common/`; refactor xong phải tái lập đúng các số cũ; thêm facts Phase 2 | REVIEW #2-P2: test R1/R2/cell/slot/dwell đang kiểm các bản sao, không phải code chạy thật; layover chưa có test |
| 02/12/2026 | S3.2 | `v_ff` = P85 của `v_sm` cell-slot (không dùng `v_seg`); thêm `min_cell_slot_dt_sec`, `min_ff_cell_slots`; báo độ nhạy theo ngưỡng dt | REVIEW #2-P2c: hai vế của `r` khác mức tổng hợp, % kẹt 11.5% so với 7.5%; cell-slot < 60 s nhiễu gấp đôi cell-slot ≥ 300 s |
| 02/12/2026 | S3.2b | Ngưỡng độ tin cậy cell-slot đổi từ `min_cell_slot_dt_sec` sang `min_cell_slot_dist_m` = 150 m; báo độ phủ có trọng số theo bus-km | REVIEW #2-P3a: lọc theo dt thiên vị slot chậm (giữ 83% slot chậm, chỉ 45% slot nhanh), `v_ff` giảm 3–9% trên cùng tập ô |
| 02/12/2026 | S3.3b, S4.1 | Facts Phase 3; S4.1: lọc slot ≥ 150 m, loại khung cấm đường khỏi profile điển hình, mọi % có bản theo bus-km, thêm 4 trục độ nhạy | REVIEW #2-P3b: slot mỏng thiên chậm (cặp cùng ô chậm hơn 14%; r < 0.4 là 26.8% so với 6.0%); mẫu số (i) của S3.3 lệch miền |
| 02/12/2026 | S3.4 | Thêm bước tái tạo bằng chứng phương pháp (5 khối) bằng script trong repo; Facts trong PLAN không phải nguồn hợp lệ cho report | REVIEW #2-P3c: Phase3-Report dẫn số 14% / 26.8% "theo PLAN Facts", nhưng các số đó chỉ có trong phân tích riêng của reviewer |
| 02/12/2026 | S4.1b, S4.2, S4.3 | Thêm cờ `is_terminal_cell` (loại khỏi số liệu chính của RQ1); ngưỡng mẫu tối thiểu khi xếp hạng ô; S4.2(b) báo độ vững theo ngày; S4.2(c) không dùng tốc độ xe sót trong vùng cấm; facts RQ1 | REVIEW #3a: top-20 ô kẹt có 10 ô chỉ 1–3 slot; 26 ô có `v_ff` < 12 km/h (18 là ô bãi đỗ); đáy sáng chỉ thắng 0.01 km/h |
| 02/12/2026 | S5.1, S5.2 | RQ3: delay tính theo lượt (kẹp về 0 theo lượt, không theo segment), báo cả 3 cách tính, phạm vi giống RQ1; RQ4: DiD 3 vùng (polygon / vành đai 1 km / còn lại), kết luận chính là lan tỏa ở vành đai và số lượt, có bootstrap | REVIEW #3b: kẹp theo segment thổi phồng delay 10% (ngày 01/04); tốc độ trong polygon lúc cấm chỉ là của xe còn sót |
| 02/12/2026 | S5.1, S5.2, S6 | Đính chính số 01/04 (1,386 bus-h); S5.2 thêm chế độ phân luồng polygon 18–30/04 (cờ trong config, đối chứng không được nằm trong chế độ, tách hiệu ứng chế độ và khung cấm), thêm test placebo; Phase 6 báo lỗi riêng cho polygon và vành đai | REVIEW #4: placebo detour cho thấy 20/04 có 28 ô polygon mất lượt; tỷ lệ bus-km polygon 1.7–1.9% suốt 18–30/04 (bình thường 4.3%); DiD placebo tối thứ Sáu dao động ±3 km/h trong khi CI bootstrap chỉ rộng ±1 km/h |
| 02/12/2026 | S5.2 | Số đếm phải loại ngày outage hoặc chuẩn hóa theo `rest`; (a) đo theo khung của từng sự kiện; ghi giới hạn của placebo | REVIEW #4b: (a) gộp 21/04 và 24/04 (outage) làm `rest` −10.8% và vành đai −8.5%; bỏ hai ngày này thì `rest` +4.6% và vành đai +7.9%; (a) 05–20h không cộng được với (b) theo khung sự kiện |
| 02/12/2026 | S6.1, S6.3 | Thêm `hist_r_target` (hist tại slot đích); hist leave-one-day-out cho dòng train; ngưỡng phân loại chọn trên val; bỏ precision ở tập onset-only; mở rộng lưới tuning khi tối ưu nằm ở biên; vùng × chế độ tách ngày cấm và ngày lễ | REVIEW #5: Historical dùng hist ở slot t nên bị yếu đi (GBT hơn Historical 7.05% → chỉ 2.9% ở +30 phút khi đặt đúng slot); hist in-sample (train 0.1051 so với val 0.1159); Persistence có F1 0.494, cao hơn GBT 0.473 |
| 02/12/2026 | S7.1, S7.3 | Ngày replay: 01/04 (thường) và 27/04 (cấm đường, không phải ngày aux), phát từ `pings` đã làm sạch; so batch và stream chỉ trên cửa sổ trùng ranh giới slot, cùng tập ô, báo cả bias | REVIEW #5b: Phase 6 đóng; 18/04 và 25/04 là ngày aux stream mà streaming không lọc được R1/R2 |
| 02/12/2026 | S7.2, S7.3 | Tốc độ stream lấy trên mọi ping không dwell (kể cả speed = 0); truyền thời gian bằng epoch và assert khung giờ; input đếm bằng `recentProgress` và phải bằng số gửi; latency đo sau commit; gate 30 phút tính theo wall-clock; trùng nhị phân báo kèm kappa và baseline tầm thường | REVIEW #6: `window_start` trong PG lệch +7 h (13:50–16:55 thay vì 06:50–09:55), nên S7.3 so stream 07–10h với batch 14–17h (MAE_r 0.182; sửa giờ thì 0.109); trùng 74.6% thấp hơn baseline tầm thường 76.1% |
| 02/12/2026 | S8.1, S8.2 | Live đọc Postgres (bỏ SQLite demo); ngưỡng mức kẹt lấy từ config qua API; bỏ hoặc dẫn nguồn chuỗi "34 GB"; bản đồ vẽ theo ô lưới | REVIEW #6b: Phase 7 đóng (lệch giờ đã sửa, tái lập khớp tuyệt đối từ PG); quét frontend/backend thấy ngưỡng gõ cứng và số không có nguồn |
| 02/12/2026 | S8.1 | Live lọc theo độ mới (`serving.live_staleness_minutes`) và theo ngày/run; replay xoá state cũ; KPI tốc độ trọng số theo ping, chỉ trên ô mới | REVIEW #7: ảnh live "27/04 09:50" có 207 ô của ngày 01/04 và 212 ô khác cũ hơn 15 phút (chỉ 1,406/1,825 ô mới); KPI 24.9 km/h không trọng số, trong khi trọng số theo ping trên ô mới là 18.9 |
| 02/12/2026 | S9 | Thêm rủi ro riêng của Phase 9: trích dẫn phải kiểm được, số mô tả dữ liệu lấy từ JSON, placeholder cho nội dung nhóm cung cấp, danh sách Limitations tổng hợp từ các review | REVIEW #7b: Phase 8 đóng (live lọc độ mới; PG khớp tuyệt đối 1,413 / 19.56 / 315); không có tài liệu Milestone 1 trong repo |
| 02/12/2026 | S9.2, S9.3 | Report bản nháp: sửa câu chữ sai sự thật (shard, hoán đổi tọa độ, "vị trí cũ", watermark), dùng lại kết luận đã chốt (Spearman delay/lượt; số lượt vành đai đổi dấu), bổ sung nội dung bắt buộc (độ nhạy RQ3 theo chế độ, lưu ý ô fallback, bản đồ RQ1), nâng lên ≥ 15 trang bằng nội dung có sẵn trong results | REVIEW #8: số liệu 100% truy được nguồn và trích dẫn thật; lỗi nằm ở câu chữ gõ tay và cách diễn giải |
| 02/12/2026 | S9.2, S10.1 | Lưu ảnh chụp live (số ô mới/cũ, tốc độ) vào `results/08_live_snapshot.json`; khoảng giá trị trong câu chữ phải do script tính; S10.1 chạy lại provenance (git_sha `-dirty`, config_hash cũ) | REVIEW #8b: Phase 9 bản nháp đạt (17 trang, 0 cụm từ cấm, số truy được nguồn); còn khoảng DiD ghép sai và 2 câu nêu nguyên nhân chưa kiểm; reviewer đính chính nhầm lẫn "94% cùng shard" |
| 03/12/2026 | S10.1 | README: số sinh từ JSON/config, test kiểm đường dẫn và lệnh make, README nằm trong phạm vi bộ kiểm số | REVIEW #9a: README ghi 129,828,539 pings / 55 ngày / lưới 500 m và gọi 4 script không tồn tại; provenance đã đồng bộ sạch (data không đổi) |
| 03/12/2026 | S10.1b, S10.2 | README sinh từ dữ liệu; đã kiểm trên bản clone sạch; v1.0-final chờ nội dung nhóm, video và seminar | REVIEW #9b: 24/24 test, README 0 đường dẫn thiếu và 0 số không có nguồn; còn tag cũ prototype-sim-v0 chờ nhóm quyết |
| 03/12/2026 | S10.3 | Thêm make dist, SUBMISSION.md, finalize_placeholders.py; team.yaml (có MSSV) không được commit; thứ tự chốt: điền team.yaml → finalize → make dist → tag v1.0-final | REVIEW #9c: phần kỹ thuật xong; còn chờ nhóm (thông tin report, video, seminar) |
| 03/12/2026 | Track S | Thêm SS.0: đọc file intro và 10 bài giảng trước khi chọn chủ đề; loại phương án 3 (exactly-once) vì trùng bài Data Streaming | Reviewer đọc intro: seminar phải khác 10 bài giảng, nộp slides + tài liệu + video, chiếm 20% |
| 03/12/2026 | SS.0 | seminar/README.md, lecture_coverage.md, topic_overlap_check.md; xếp hạng A (H3/S2/Sedona) > B (map-matching) > D (Trino); C (exactly-once) loại | REVIEW SS.0: PASS. 15/15 file khớp số trang, khớp các trang có từ khóa và phần đối chiếu file trùng. Sửa nhỏ SS.0b: 27/04 không phải ngày sạch; exactly-once thiếu p.22; dẫn sai mục §9 của report; ghi chú lẫn vào bảng trích nguyên văn. Nhóm phải xem danh sách chủ đề trên LMS (#0) rồi chốt chủ đề |
| 03/12/2026 | SS.0b | Sửa 5 mục: ngày thường 01/04 (thứ Ba) cho demo A; 27/04 thành ví dụ riêng có ghi là ngày sự kiện; exactly-once 5 lượt khớp; dẫn §10; tách phần suy luận khỏi bảng trích; thêm rủi ro trùng bài 2/3/9 | REVIEW SS.0b: PASS. Reviewer tự kiểm 01/04: 1,926,819 ping, 0 slot outage, không lễ, ngoài 18–30/04; 27/04 0 slot outage, 1,888,273 ping. Lỗi rất nhỏ, gộp vào bước sau: chú thích lấy #15 (trang 23 chỉ là "Project topics") làm căn cứ cho A/B, chỉ nên dựa vào p.16; tổng "55 lượt khớp" ở (C) chưa cộng thêm p.22. Track S chờ nhóm chốt chủ đề |
| 03/12/2026 | SS.1 | Nhóm chốt chủ đề seminar A (Geohash/H3/S2 + Sedona) | Dự phòng nếu LMS (#0) có quy định khác: D (Trino, gợi ý #5) |
| 04/12/2026 | SS.1, SS.2a | OUTLINE 15 slide; demo `run_spatial_demo.py` → `results/seminar/ss2a_spatial_benchmark.json` (lưới vuông so với H3 res 8/9 ngày 01/04; spatial join polygon Q1 ngày 27/04 bằng Sedona 1.9.1, STRtree, H3); hình Q1 | REVIEW SS.2a: **số liệu đúng, cách diễn giải chưa đạt → cần SS.2a-fix trước khi làm slides**. Reviewer tính lại khớp tuyệt đối (2,636/1,936 ô; 71.01%/73.85%; 15,836 điểm trong polygon; FP 7,444 / FN 1,968). Các lỗi: (1) bỏ khỏi báo cáo baseline mạnh nhất: quét vector hoá không chỉ mục 0.0176 s, NHANH HƠN mọi cách dùng chỉ mục (Sedona 0.225, STRtree 0.164, H3 0.067); speedup chỉ so với vòng lặp Python; (2) đo thời gian gán ô không cùng điều kiện (numpy so với vòng lặp Python); (3) chênh độ phủ ≥2 xe là do ô to hơn: lưới vuông cùng diện tích (0.003156°) đạt 73.71% so với H3 73.85%; (4) DOI GeoSpark 2015 bịa (đúng là 10.1145/2820783.2820860); (5) OUTLINE nói H3 "biến thiên diện tích thấp", trong khi số đo cho thấy lưới vuông đều hơn ở quy mô thành phố (1.0014 so với 1.0037) |
| 04/12/2026 | SS.2a-fix | Baseline công bằng (quét vector hoá), lưới vuông cùng diện tích (73.71%), gán ô đo cả numpy lẫn vòng lặp Python, bài đo (iv) M ∈ {1, 10, 100, 1000}, DOI đã tra Crossref, `baseline_note` | REVIEW SS.2a-fix: **PASS**, còn sửa nhỏ, gộp vào bước SS.2b. Reviewer tự dựng lại 1000 buffer (seed 42): số cặp khớp tuyệt đối ở cả 4 mức M; định nghĩa (i') khớp `03_coverage.json`. **Đính chính của reviewer:** đề SS.2a-fix chưa yêu cầu baseline lọc bbox rồi quét vector hoá (không cần cây chỉ mục). Reviewer đo được 0.0055 / 0.026 / 0.26 / 2.53 s, nên STRtree chỉ thắng ở M=1000 và Sedona chưa thắng ở mức M nào trên 1 máy. Còn sửa: thời gian dựng STRtree mới đo 1 lần; tên bài báo thiếu phần subtitle của Crossref; slide 2 gọi buffer quanh ping ngẫu nhiên là "vùng trạm" |
| 04/12/2026 | SS.2a-fix2, SS.2b | Thêm baseline lọc bbox, M tối đa 3000, thời gian dựng STRtree lấy TB 3 lần; `build_seminar.py` sinh slides.pdf (15 trang), document.pdf (8 trang), video_script.md và biểu đồ log-log | REVIEW SS.2b: **số liệu PASS, đóng gói/trình bày chưa đạt → SS.2c**. Reviewer dựng lại mẫu 3000 buffer: số cặp khớp tuyệt đối ở cả 6 mức M; thời gian lọc bbox khớp 1–3%; mọi số trên slides khớp JSON. Các lỗi: (1) `finalize_placeholders.py` chỉ điền report/, nên slides/tài liệu seminar sẽ nộp kèm placeholder; D5/D6 trong SUBMISSION chưa trỏ tới file; (2) LaTeX thô (`$M$`, `$\sqrt{2}d$`, `\text{}`) ở document.pdf trang 1–4, và dấu backtick hiện nguyên ở slide 10/13/14/15; (3) 13/15 slide chỉ có chữ; slide 8 "Bảng so sánh" không phải bảng; hình ở slide 12/13 quá nhỏ; (4) slide 14 khuyên "H3 filter + refine" cho M ≥ 300 nhưng chưa đo; "hơn 100 hàm ST_*" không có nguồn |
| 04/12/2026 | SS.2c | Nối seminar vào finalize, SUBMISSION và `make dist`; gate ký tự thô cho PDF; thêm 3 hình minh hoạ (hàng xóm vuông/lục giác, Z-order/Hilbert 8×8, filter-and-refine của Sedona); bảng thật ở slide 8/11; hình lớn ở slide 12/13; slide 14 chỉ giữ khuyến nghị có số đo | REVIEW SS.2c: **PASS**. Reviewer tự chạy dry-run finalize: 0 placeholder trên report/ và seminar/, repo không đổi. Zip f40aba1 có đủ seminar/, không có team.yaml. Trích chữ từ PDF: 0 LaTeX, 0 backtick. Kiểm bằng code: đường Hilbert phủ đủ 64 ô với mọi bước dài 1; Z-order đúng phép trộn bit, có 7 bước nhảy xa (khớp 7 đường đỏ). JSON benchmark không đổi. Còn 2 lỗi rất nhỏ cho SS.2d: bảng so sánh ghi S2 "rất đều toàn cầu" và H3 "toàn cầu rất đều" mà không có số đo; SUBMISSION chưa cảnh báo không chạy lại `build_seminar.py` đầy đủ sau khi finalize (sẽ sinh lại placeholder) |
| 04/12/2026 | SS.2d | Dòng "Độ đều diện tích (đo tại TP.HCM)": S2 ghi "chưa đo", bỏ câu "toàn cầu rất đều"; SUBMISSION cảnh báo chỉ dùng `--export-pdfs-only` sau finalize; thêm test hồi quy `test_finalize_seminar.py` | REVIEW SS.2d: **PASS — Track S xong phần kỹ thuật**. Reviewer chạy `make test`: 25/25, working tree vẫn sạch (test chỉ ghi vào /tmp); grep 0 câu "rất đều"; benchmark JSON không đổi. Còn chờ nhóm: điền team.yaml → finalize → quay 2 video → điền link → make dist → tag v1.0-final → push → nộp LMS |
| 04/12/2026 | Phase 11 | Nhóm góp ý UI: màu khó nhìn, thời gian không chạy, ô vuông, không xem được tuyến, insight chưa ra hành động | Lập S11.1–S11.4; dữ liệu không có mã tuyến nên chỉ xem được từng xe; phát lại dựa trên cell_state_history |
| 04/12/2026 | S11.1 | Màu mới, ẩn ô thông thoáng, đỏ trên cùng, bỏ viền (6cc345a) | REVIEW S11.1: đúng yêu cầu nhưng nhóm thấy ô vuông vẫn xấu. **Đính chính của reviewer:** có `vehicle_route_mapping.csv` (26 tuyến chạy ngày 01/04, 191/468 xe nhiều tuyến) → viết lại Phase 11: S11.2 mạng tuyến dạng đường liền + chọn tuyến, S11.3 phát lại, S11.4 hành động có gắn tuyến |
