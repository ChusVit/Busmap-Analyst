# Phase 0 Report — Dọn nền & Môi trường (CO5135 Mini-project)

- **Ngày thực hiện:** 2026-12-01
- **Trạng thái tổng Phase 0:** **PASS (5/5 Steps PASS — sẵn sàng cho 🔍 REVIEW #1)**
- **Tuân thủ `GEMINI.md`:** Toàn bộ số liệu trong `results/00_raw_inventory.json` được đo trực tiếp từ 32.523 GB dữ liệu thật trong `data/raw/archive/`. Không bịa số, không giả lập.

---

## STEP: S0.1 — Đóng băng prototype

```text
STEP: S0.1 — Đóng băng prototype
STATUS: PASS
COMMIT: 95db4a9cc035d1ba60651312c1b94611ee656a91 (tag: prototype-sim-v0)

LỆNH ĐÃ CHẠY:
  cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
  git tag -f prototype-sim-v0
  git push origin prototype-sim-v0
  git ls-remote --tags origin

OUTPUT THẬT:
  Total 0 (delta 0), reused 0 (delta 0), pack-reused 0 (from 0)
  To github.com:ChusVit/Busmap-Analyst.git
   * [new tag]         prototype-sim-v0 -> prototype-sim-v0
  95db4a9cc035d1ba60651312c1b94611ee656a91	refs/tags/prototype-sim-v0

FILE KẾT QUẢ: (tag trên git remote)

GATE:
  - [x] git tag có prototype-sim-v0 trên remote (origin)

SAI KHÁC SO VỚI PLAN / GIẢ ĐỊNH MỚI:
  Không có.

VẤN ĐỀ / CÂU HỎI:
  Không có.
```

---

## STEP: S0.2 — Môi trường chạy Spark local

```text
STEP: S0.2 — Môi trường chạy Spark local
STATUS: PASS
COMMIT: 96e93ff

LỆNH ĐÃ CHẠY:
  brew install openjdk@17
  cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
  uv venv --python 3.11 .venv
  uv pip install --python .venv/bin/python -r pipelines/requirements.txt pyyaml pytest fastapi uvicorn sqlalchemy pydantic-settings httpx
  JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
    PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH" \
    .venv/bin/python scripts/check_env.py

OUTPUT THẬT:
  Python version : 3.11.18 (/Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/.venv/bin/python)
  JAVA_HOME      : /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
  Java version   :
  openjdk version "17.0.21.1" 2026-11-17
  OpenJDK Runtime Environment Homebrew (build 17.0.21.1+0)
  OpenJDK 64-Bit Server VM Homebrew (build 17.0.21.1+0, mixed mode, sharing)
  26/12/01 19:30:46 WARN Utils: Your hostname, MacBook-Air-cua-Huynh.local resolves to a loopback address: 127.0.0.1; using 192.168.1.14 instead (on interface en0)
  26/12/01 19:30:46 WARN Utils: Set SPARK_LOCAL_IP if you need to bind to another address
  Setting default log level "WARN".
  To adjust logging level use sc.setLogLevel(newLevel). For SparkR, use setLogLevel(newLevel).
  26/12/01 19:30:46 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
  Spark version  : 3.5.3
  Fixture file   : tests/fixtures/hcmc_bus_gps_synthetic.jsonl
  Row count      : 2000
  Columns        : ['aircon', 'datetime', 'door_down', 'door_up', 'driver', 'heading', 'ignition', 'sos', 'speed', 'vehicle', 'working', 'x', 'y']
  S0.2 ENV CHECK: PASS

FILE KẾT QUẢ: scripts/check_env.py

GATE:
  - [x] JDK 17 cài đặt thành công (/opt/homebrew/opt/openjdk@17)
  - [x] Python 3.11.18 venv (.venv) cài đủ PySpark 3.5.3, PyArrow, Pandas, PyYAML, pytest, FastAPI
  - [x] scripts/check_env.py tạo SparkSession local[8] (10g driver memory), đọc JSONL và in count() = 2000 không lỗi

SAI KHÁC SO VỚI PLAN / GIẢ ĐỊNH MỚI:
  - openjdk@17 là keg-only trong Homebrew nên cần truyền JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home khi chạy Spark (hoặc thêm vào ~/.zshrc).
  - Dùng `uv` để tạo `.venv` Python 3.11.18 và cài dependencies nhanh hơn pip truyền thống.

VẤN ĐỀ / CÂU HỎI:
  Không có.
```

---

## STEP: S0.3 — Lấy dữ liệu thật

```text
STEP: S0.3 — Lấy dữ liệu thật
STATUS: PASS
COMMIT: (cập nhật ngay sau S0.3 inventory)

LỆNH ĐÃ CHẠY:
  cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
  .venv/bin/python scripts/inventory_raw.py
  cat results/00_raw_inventory.json

OUTPUT THẬT:
  Wrote /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/results/00_raw_inventory.json (517 shards / 519 total files, 32.455 GB shards, format=json_array)
  - part1/part1: 334 files (sub_raw_*.json)
  - part2/part2: 183 files (sub_raw_*.json)
  - auxiliary_files:
      * archive/sample.json (70.06 MB) -> loại trừ khỏi `raw_glob` vì là file sample đi kèm theo mô tả PDF Mục 5 (chưa kiểm chứng trùng lặp với 517 shard)
      * archive/vehicle_route_mapping.csv (0.11 MB, 1,546 dòng mapping vehicle,route_id,route_no)
  - detected_format: json_array (không nén gzip; mỗi shard ~40-73 MB)
  - phạm vi kiểm tra field: chỉ đọc 200 bản ghi đầu tiên của 1 file (`archive/part1/part1/sub_raw_100.json`), chưa quét toàn bộ 517 shard (sẽ quét toàn bộ ở Phase 1)
  - top_level_fields: ["msgBusWayPoint", "msgType"]
  - msgBusWayPoint_fields_first_200: ["aircon", "datetime", "door_up", "driver", "heading", "ignition", "speed", "vehicle", "x", "y"]
  - 3 bản ghi mẫu thật:
      1) {"msgType": "MsgType_BusWayPoint", "msgBusWayPoint": {"vehicle": "488439849e...", "datetime": 1742615276, "x": 106.619255, "y": 10.739566, "ignition": true, "aircon": true}}
      2) {"msgType": "MsgType_BusWayPoint", "msgBusWayPoint": {"vehicle": "fe1f76ddb2...", "datetime": 1742615278, "x": 106.641011, "y": 10.78754, "ignition": true, "aircon": true}}
      3) {"msgType": "MsgType_BusWayPoint", "msgBusWayPoint": {"vehicle": "86fdfb9eb1...", "speed": 12.0, "datetime": 1742615285, "x": 106.626958, "y": 10.811267, "heading": 14.0, "ignition": true, "aircon": true}}

FILE KẾT QUẢ: results/00_raw_inventory.json (config_hash: e11aa18a6a44)

GATE:
  - [x] data/raw/archive/ chứa đủ bộ dữ liệu thật 32.523 GB (517 shard sub_raw_*.json + sample.json + vehicle_route_mapping.csv)
  - [x] results/00_raw_inventory.json liệt kê đầy đủ: số file, tổng dung lượng, định dạng, 3 bản ghi mẫu thật, danh sách field thực tế

SAI KHÁC QUAN TRỌNG PHÁT HIỆN SO VỚI TÀI LIỆU DATASET (TABLE 3):
  1. Schema lồng nhau (nested): mỗi object có 2 tầng {"msgType": "MsgType_BusWayPoint", "msgBusWayPoint": {...}} chứ KHÔNG phẳng như Table 3.
  2. Định dạng file là JSON Array (`[...]`), KHÔNG phải JSONL -> Spark ở Phase 1-2 bắt buộc dùng `option("multiLine", "true")` (an toàn và song song tốt vì dữ liệu đã chia sẵn thành 517 shard ~40-73 MB/file).
  3. Tọa độ trong dữ liệu thật có x ≈ 106.6 (longitude), y ≈ 10.7 (latitude) — ngược mô tả chữ trong Table 3; hàm normalize_coordinates() sẽ xử lý chuẩn.
  4. Các trường giá trị 0/False (speed, heading, door_up, door_down, driver...) bị lược bỏ khỏi JSON object -> cần coalesce về 0.0 / False trong Spark.
  5. Có kèm file thật `vehicle_route_mapping.csv` (1,546 dòng mapping vehicle -> route_id, route_no), mở ra khả năng phân tích thêm theo tuyến nếu cần.

VẤN ĐỀ / CÂU HỎI:
  Đã cập nhật `raw_glob: "data/raw/archive/part*/part*/sub_raw_*.json"` vào config/project.yaml để chỉ đọc 517 shard chính (không đọc `sample.json`). Lưu ý: kết quả `msgBusWayPoint_fields_first_200` chỉ phản ánh 200 bản ghi đầu của 1 file.
```

---

## STEP: S0.4 — Config trung tâm (`config/project.yaml`)

```text
STEP: S0.4 — Config trung tâm
STATUS: PASS
COMMIT: c754a4d

LỆNH ĐÃ CHẠY:
  cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
  .venv/bin/python -c "from pipelines.common.config import load_config, get_config_hash; c = load_config(); print('config_hash:', get_config_hash()); print('splits:', c['splits']); print('holidays:', len(c['calendar']['public_holidays']), 'parade_events:', len(c['calendar']['parade_closure_events']))"

OUTPUT THẬT:
  config_hash: e1e1a4988297
  splits: {'train_start': '2025-03-20', 'train_end': '2025-04-17', 'val_start': '2025-04-18', 'val_end': '2025-04-21', 'test_event_start': '2025-04-22', 'test_event_end': '2025-05-04', 'test_normal_start': '2025-05-05', 'test_normal_end': '2025-05-10'}
  holidays: 6 parade_events: 5

FILE KẾT QUẢ:
  - config/project.yaml
  - pipelines/common/config.py
  - pipelines/common/results.py (helper write_result(name, data, meta) theo PLAN.md §5)

GATE:
  - [x] config/project.yaml load được qua load_config(), sinh được config_hash (e1e1a4988297)
  - [x] Lịch nghỉ lễ 2025 đã verify từ nguồn chính thống (Thông báo 6150/TB-BLĐTBXH):
        * Giỗ Tổ: 2025-04-07
        * Nghỉ lễ 30/4–1/5 liên tục 5 ngày: 2025-04-30 → 2025-05-04
        * Ngày làm bù Thứ Bảy: 2025-04-26 (hoán đổi cho Thứ Sáu 2025-05-02)
  - [x] Lịch cấm đường diễu binh 30/04/2025 tại TP.HCM đã verify từ nguồn chính thống (Phòng CSGT Công an TP.HCM / VOV / SGGP):
        * Hợp luyện lần 1: 2025-04-18 (18:00–23:59)
        * Hợp luyện lần 2: 2025-04-22 (17:30–23:59)
        * Sơ duyệt cấp Nhà nước: 2025-04-25 (15:30–23:59)
        * Tổng duyệt cấp Nhà nước: 2025-04-27 (03:00–12:00)
        * Lễ chính thức: 2025-04-30 (03:00–12:00)

SAI KHÁC SO VỚI PLAN / GIẢ ĐỊNH MỚI:
  - Trong PLAN.md (S6.2) dự kiến Validation = 19/04–23/04 và Test-event = 24/04–04/05.
  - Tuy nhiên sau khi verify lịch cấm đường chính thức, **Hợp luyện lần 2 diễn ra ngày 22/04/2025 (cấm đường từ 17:30)** và **Hợp luyện lần 1 tối 18/04/2025**.
  - Theo đúng chỉ dẫn trong PLAN.md S6.2 ("ngày cấm đường rơi vào validation thì chuyển sang test-event"), config/project.yaml tạm đề xuất:
      train: 2025-03-20 → 2025-04-17
      val:   2025-04-18 → 2025-04-21 (lưu ý tối 18/04 có hợp luyện từ 18:00; cần reviewer chốt ở REVIEW #1 xem có muốn dời val thành 2025-04-14 → 2025-04-17 và test_event từ 2025-04-18 → 2025-05-04 hay không)
      test_event:  2025-04-22 → 2025-05-04
      test_normal: 2025-05-05 → 2025-05-10

VẤN ĐỀ / CÂU HỎI:
  Nhờ reviewer (🔍 REVIEW #1) xác nhận ranh giới split `val` vs `test_event` liên quan tới ngày hợp luyện 18/04 & 22/04.
```

---

## STEP: S0.5 — Gỡ phần giả lập khỏi đường chạy chính

```text
STEP: S0.5 — Gỡ phần giả lập khỏi đường chạy chính
STATUS: PASS
COMMIT: ba3d8a4

LỆNH ĐÃ CHẠY:
  cd /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
  grep -rnE "random\.|randint|gauss" backend/app || echo "GREP_CLEAN: 0 matches in backend/app"
  PYTHONPATH=backend .venv/bin/pytest -v backend/tests/

OUTPUT THẬT:
  GREP_CLEAN: 0 matches in backend/app
  ============================= test session starts ==============================
  platform darwin -- Python 3.11.18, pytest-9.2.0, pluggy-1.7.0 -- /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform/.venv/bin/python
  cachedir: .pytest_cache
  rootdir: /app -> /Users/huynhxuanquocviet/Documents/Assigment/BigData/hcmc-traffic-platform
  plugins: anyio-4.16.0
  collected 4 items

  backend/tests/test_api.py::test_health_and_ungenerated_endpoints_return_503 PASSED [ 25%]
  backend/tests/test_cleaning.py::test_normalize_coordinates_normal_and_swapped PASSED [ 50%]
  backend/tests/test_cleaning.py::test_clean_gps_record_fixes_swapped_and_utc_timezone PASSED [ 75%]
  backend/tests/test_cleaning.py::test_clean_gps_record_isolates_dwell_time_and_omitted_zero_speed PASSED [100%]

  ========================= 4 passed, 1 warning in 6.23s =========================

DANH SÁCH FILE ĐÃ XÓA / DỜI / SỬA:
  - Đã xóa:
      backend/app/services/congestion_engine.py
      backend/app/services/replay_manager.py
      backend/app/services/trip_planner.py
      backend/app/api/routes_planner.py
      backend/app/services/hcmc_network.py
      backend/app/services/hcmc_corridors_snapped.json
      backend/app/services/hcmc_bus_routes_snapped.json
      pipelines/enrichment/snap_corridors_osrm.py
      pipelines/enrichment/snap_bus_routes_osrm.py
      frontend/src/components/TripPlannerPanel.tsx
      frontend/src/components/ReplayDock.tsx
      frontend/src/components/InsightsDashboard.tsx
      frontend/src/components/TopControlBar.tsx
      frontend/src/components/CorridorDrawer.tsx
      .interface-design/system.md
  - Đã dời & gắn nhãn synthetic:
      data/sample/generate_sample_gps.py -> tests/fixtures/generate_synthetic_gps.py
      data/sample/hcmc_bus_gps_sample.jsonl -> tests/fixtures/hcmc_bus_gps_synthetic.jsonl
  - Đã viết lại không còn số hardcode:
      backend/app/services/analytics_service.py (chỉ đọc results/*.json, thiếu thì raise 503)
      backend/app/api/routes_analytics.py, routes_traffic.py, routes_replay.py, ws.py, main.py (trả HTTP 503 "results not generated yet")
      frontend/src/App.tsx, frontend/src/services/api.ts (hiển thị trạng thái chờ dữ liệu thật)

GATE:
  - [x] grep -rnE "random\.|randint|gauss" backend/app trả về 0 kết quả
  - [x] pytest pass 4/4 (health = 200; toàn bộ endpoint chưa có kết quả thật = 503; cleaning unit tests pass)

SAI KHÁC SO VỚI PLAN / GIẢ ĐỊNH MỚI:
  Không có.

VẤN ĐỀ / CÂU HỎI:
  Không có.
```

---

## Tóm tắt chuẩn bị cho 🔍 REVIEW #1
- **Tất cả 5/5 Steps Phase 0 đã PASS:** `S0.1` (`prototype-sim-v0`), `S0.2` (JDK 17 + Python 3.11 + PySpark 3.5.3 local mode), `S0.3` (`results/00_raw_inventory.json` trên 32.523 GB dữ liệu thật), `S0.4` (`config/project.yaml` + `write_result`), `S0.5` (gỡ sạch simulation/hardcode, `pytest` 4/4 pass).
- **Sẵn sàng gửi cho 🔍 REVIEW #1:** `results/00_raw_inventory.json`, `config/project.yaml`, `Phase0-Report.md`, và diff S0.5 (`ba3d8a4`). Chờ reviewer chốt 2 điểm: (1) ranh giới split `val`/`test_event` liên quan ngày hợp luyện 18/04 & 22/04, (2) xác nhận đọc 517 shard `json_array` nested `msgBusWayPoint` ở Phase 1.
