### Bảng 1: Tổng quan tập dữ liệu & Phễu làm sạch ETL (Phase 1–3)

> **Nguồn:** `results/00_raw_inventory.json` (`git_sha=83881eb`), `results/01_data_profile.json` (`git_sha=83fa881`), `results/02_etl_funnel.json` (`git_sha=bb00948`), `results/03_coverage.json` (`git_sha=a453432`)

- **Tổng quan dữ liệu thật:** `517` file shard, staging Parquet `1.357` GB (`103,022,631` pings); `528` xe buýt duy nhất (trung bình `455.9` xe/ngày đủ); `53` ngày lịch VN (`51` ngày đủ, từ `2025-03-20 07:00:00` đến `2025-05-11 06:59:59`).
- **Trùng lặp chính xác `(vehicle, datetime)`:** tổng `4,683,352` bản ghi (`4.5459%`), gồm `1,712,559` trùng trong cùng shard (`1.6623%`) và `2,970,793` trùng khác shard (`2.8836%`). Quy ước tọa độ nguồn là `x = lng, y = lat` (`swapped_coords_fixed = 0`).
- **Ping sạch giữ lại sau ETL:** `93,047,506` pings (`90.32%`), dung lượng Parquet sạch `1.25` GB (`53` files).
- **Độ phủ cửa sổ 15 phút (cùng miền ô `v_ff`, giờ phục vụ 05–22h, 51 ngày đủ, non-outage):** tỷ lệ `(i')` có ≥2 xe / ≥1 xe = `74.6405%`; tỷ trọng bus-km có ≥2 xe = `90.2511%`.

| Bước | Tên bước | Rows in | Rows dropped | % Dropped | Rows out |
|---:|---|---:|---:|---:|---:|
| 1 | `exact_dedup` | 103,022,631 | 4,683,352 | 4.5459% | 98,339,279 |
| 2 | `drop_absurd_coords` | 98,339,279 | 9 | 0.0000% | 98,339,270 |
| 3 | `drop_vehicle_days_outside_bbox` | 98,339,270 | 208,050 | 0.2019% | 98,131,220 |
| 4 | `filter_bbox` | 98,131,220 | 2,831 | 0.0027% | 98,128,389 |
| 5a | `drop_r1_moving_dup_fix` | 98,128,389 | 2,911,079 | 2.8257% | 95,217,310 |
| 5b | `drop_r2_near_dup` | 95,217,310 | 2,169,747 | 2.1061% | 93,047,563 |
| 6 | `filter_speed` | 93,047,563 | 57 | 0.0001% | 93,047,506 |
