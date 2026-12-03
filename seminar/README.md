# Track S — Seminar CO5135 Big Data (SS.0: Tổng hợp Tài liệu Môn học)

> **Nguồn trích dẫn duy nhất:** `../Big Data/_Intro_Big data_2026-2027-HK1 (IMP).pdf` (23 trang, 7,498 ký tự chữ trích xuất; các trang hình ảnh 3–8 đã được render PNG ở 110 DPI và kiểm tra trực quan).  
> **Trạng thái:** SS.0 hoàn tất — đang chờ nhóm chọn chủ đề seminar (chưa làm slides, tài liệu hay demo).

---

## 1. Tổng quan các trang hình ảnh trong `_Intro_Big data_2026-2027-HK1 (IMP).pdf` (trang 3–8)

Các trang 3–8 chỉ có 23–36 ký tự chữ (tiêu đề/số trang) nên đã được render ra PNG và đọc trực tiếp:
- **Trang 3:** Biểu đồ so sánh Top 10 công ty lớn nhất thế giới năm 2009 vs 2019 (nhóm Technology/Energy/Financial) và đồ họa Visual Capitalist *"50 Largest Companies in the World (July 2025)"* (NVIDIA, Microsoft, Apple, Amazon, Alphabet, Meta...).
- **Trang 4:** Sơ đồ *"Industrial Revolutions"*: Industry 1.0 (1800) → 2.0 (1900) → 3.0 (2000) → 4.0 (2010: cyber-physical systems, IoT, networking, ML) → 5.0 (2020: human-robot collaboration, cognitive systems, customization).
- **Trang 5:** *"Smart cities"* — infographic *Libelium Smart World* liệt kê cảm biến đô thị IoT (Traffic Congestion, Smart Roads, Smart Parking, Vehicle Auto-diagnosis, Air Pollution, Noise Urban Maps, Smart Lighting, Water Quality...).
- **Trang 6:** Infographic *"FUTURE FARMS small and smart"* (Survey Drones, Fleet of Agribots, Farming Data, Texting Cows, Smart Tractors có GPS).
- **Trang 7:** *"Figure 4: The Internet of Things and Services — Networking people, objects and systems"* (Bosch Software Innovations 2012): CPS-platforms kết nối Internet of Things ($10^7\text{–}10^9$), Internet of People ($10^6\text{–}10^8$), Internet of Services ($10^4\text{–}10^6$).
- **Trang 8:** Hình minh họa võ sĩ Sumo kèm chữ *"That how Huge Big Data is!"*.

---

## 2. Danh sách 10 Bài giảng Chính thức (Trang 14 — Trích nguyên văn)

> Nguồn: `_Intro_Big data_2026-2027-HK1 (IMP).pdf`, **trang 14** (*Program*):

| Chapter | Contents | Method | Notes |
|---:|---|---|---|
| 1 | Introduction to Big Data | Lecture | |
| 2 | Map-Reduce (Hadoop) & Spark | Lecture | |
| 3 | Finding similar Items | Lecture | TS. LT Vân |
| 4 | Dimensionality reduction | Lecture | TS. LT Vân |
| 5 | Data streaming | Lecture | |
| 6 | PageRank | Lecture | |
| 7 | Recommender systems | Lecture | TS. LT Vân |
| 8 | Clustering | Lecture | TS. LT Vân |
| 9 | Graph computing | Lecture | |
| 10 | Big data visualization & Review | Lecture | |

---

## 3. Yêu cầu Seminar, Mini-project & Cách tính điểm (Trang 15–18 — Trích nguyên văn)

### 3.1 Quy định nhóm (Trang 15)
> **Group: mini-project & seminar**
> - 2-3 persons/group
> - Group registration: deadline 26/9/2026

### 3.2 Yêu cầu Seminar (Trang 16)
> **Seminar**
> - Topics are different from 10 lectures
> - Topic can be got from mini-project
> - Submission: Deadline 12/12/2026
>   - Slides + documents
>   - Link to seminar presentation video
> - Fraction: 20%

### 3.3 Yêu cầu Mini-project (Trang 17)
> **Mini-project**
> - Project introduction: deadline 8/11/2026
>   - 3 slides: Topic · Data source · Problems
> - Final report: deadline 12/12/2026
>   - Slide
>   - Final report
>   - Source code
>   - Link to mini-project presentation video
> - Fraction: 30%

### 3.4 Cách tính điểm (Trang 18)
> **Evaluation**
> - Seminar: 20%
> - Mini-project: 30%
> - Final exam: 50%

---

## 4. Danh sách Chủ đề Gợi ý (Trang 20–23 — Trích nguyên văn)

> Nguồn: `_Intro_Big data_2026-2027-HK1 (IMP).pdf`, **trang 20–23** (*Project & seminar topics* / *Project topics*):

| No. | Trang | Topics (nguyên văn) | Ref (nguyên văn) |
|---:|---:|---|---|
| 0 | 20 | See the attached topic list in LMS | — |
| 1 | 20 | Libraries for Locality Sensitive Hashing | (1) Lecture of LSH |
| 2 | 20 | Library for Bloom Filter algorithms | (1) Lecture of Probabilistic Data Structure |
| 3 | 20 | Quantum computing for Big Data | (1) Internet |
| 4 | 20 | Problems of Data streaming & Big Data Platform for Transportation: Bus Systems | (1) Bus system dataset at HPC Lab |
| 5 | 21 | Fast distributed SQL query engine for big data analytics | (1) `https://trino.io/` · (2) `https://prestodb.io/` |
| 6 | 21 | Big data analytics for IoT-based electricity/water meters (+ tool generating data streaming; Data collection: Kafka; Data analytics: filtering, sampling, integration, analytics goals – Spark; Visualization: Tableau/Kibana; Functions and performance evaluation) | (1) Kafka · (2) Spark · (3) Tableau/Kibana |
| 7 | 21 | Graph analytics (+ Introduce a problem using PageRank/Personalized PageRank; Finding a data set; Solving the problem using Graphx in Spark; Performance evaluation) | (1) Spark & Graphx · (2) PageRank & Personalized PageRank · (3) A Survey on Personalized PageRank Computation Algorithms · (4) Efficient Algorithms for Finding Approximate Heavy Hitters in Personalized PageRanks |
| 8 | 21 | Search Engine (+ Introduce a problem using search engine; Finding a data set; Solving the problem using Elasticsearch/Solr; Functions and performance evaluation) | (1) Elasticsearch · (2) Apache Solr |
| 9 | 22 | Swarm Learning & applications | (1) Nature `s41586-021-03583-3` · (2) `github.com/HewlettPackard/swarm-learning` |
| 10 | 22 | Federated (Reinforcement) Learning | (1) FL TensorFlow · (2) `arxiv.org/pdf/2108.11887.pdf` · (3) `arxiv.org/pdf/2011.11012.pdf` · (4) `arxiv.org/pdf/2110.12415.pdf` |
| 11 | 22 | (Distributed) Edge sampling for Big data | (1–2) Reservoir-Based Distributed Machine Learning for Edge Operation · (3) Basic Scalable Streaming Algorithms |
| 12 | 23 | Distributed/Edge Machine Learning & applications | (1) MDPI Sensors `22/7/2665` · (2) Edge Computing and Distributed Intelligence (Book chapter) |
| 13 | 23 | Finding similar high-dimensional Items for big data sets | (1) LSH (`mmds/ch3a.pdf`) · (2) `PMC7453591` |
| 14 | 23 | Các chủ đề khác trong bài giảng (-Recommender systems, -Finding similar Items (LSH), -Dimensionality reduction, -Clustering, -Visualization) | — |
| 15 | 23 | Nhóm đề xuất chủ đề | — |

### Chú thích phân biệt tiêu đề & phạm vi áp dụng *(suy luận từ trang 16 & 20–23)*
- **Tiêu đề trang 20–21 vs trang 22–23:** Trang 20–21 có tiêu đề gốc là **"Project & seminar topics"** (các mục #0–#8, trong đó có **#5 Trino/Presto** → hợp lệ cho seminar); trong khi trang 22–23 chỉ có tiêu đề **"Project topics"** (các mục #9–#15).
- **Mục #14 *(suy luận)*:** Nằm ở trang 23 (*Project topics*) và liệt kê lại chính các chương bài giảng (RecSys, LSH, DimRed, Clustering, Visualization) → chỉ áp dụng cho Mini-project, **không** dùng làm Seminar vì quy định trang 16 nêu rõ *"Topics are different from 10 lectures"*.
- **Tính hợp lệ của chủ đề (A) Spatial Indexing và (B) Map-Matching *(suy luận)*:** Căn cứ duy nhất là quy định ở **trang 16** (*"Topic can be got from mini-project"* và *"Topics are different from 10 lectures"*). *(Không viện dẫn mục #15 vì trang 23 có tiêu đề "Project topics", không phải "Project & seminar topics".)*
- **Mục #0 ("See the attached topic list in LMS"):** File danh sách chủ đề đính kèm trên LMS **KHÔNG có trong thư mục `../Big Data/`** → nhóm cần tự kiểm tra trực tiếp trên LMS trước khi chốt cuối cùng.

---

## 5. Tài liệu liên quan trong thư mục `seminar/`
- [`seminar/lecture_coverage.md`](lecture_coverage.md): Ánh xạ 14 file bài giảng → 10 chương, thống kê ký tự trích xuất + kiểm tra ảnh, đề mục & kỹ thuật kèm số trang, so sánh 4 cặp file trùng.
- [`seminar/topic_overlap_check.md`](topic_overlap_check.md): Kiểm tra trùng từ khóa + trực quan cho 4 chủ đề ứng viên (A, B, C, D) và đề xuất xếp hạng để nhóm chọn.
