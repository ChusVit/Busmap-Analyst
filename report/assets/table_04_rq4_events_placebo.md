### Bảng 4: Chế độ phân luồng 18–30/04, Phân tách DiD tổng/(a)/(b) & Kiểm định Placebo (RQ4)

> **Nguồn:** `results/rq4/rq4_summary.json` (`git_sha=d39509e`), `results/rq4/polygon_diversion_regime.csv`

- **Chế độ phân luồng tự phát hiện:** `2025-04-18` đến `2025-04-30` (`13` ngày liên tiếp); tỷ trọng bus-km trong polygon tụt từ median toàn kỳ `4.3002%` xuống `0.8966%–1.9418%` (hồi phục vào 01/05).
- **Hiệu ứng (a) mô tả (05–20h, ngày không outage):** số lượt chuẩn hóa theo `rest` thay đổi `-57.18%` (polygon), `+3.14%` (vành đai 1 km); DiD vành đai vs rest = `-1.1566` km/h.

| Ngày sự kiện | Giai đoạn | DiD tốc độ tổng (km/h) | Hiệu ứng (a) | Hiệu ứng (b) | Δ lượt vành đai (%) | Ô mất lượt | Placebo rank | p_min |
|---|---|---:|---:|---:|---:|---:|:---:|---:|
| 2025-04-18 | Hợp luyện lần 1 | -6.5514 | +1.1646 | -7.7160 | +14.85% | 56 | 1/6 | 0.1667 |
| 2025-04-25 | Sơ duyệt cấp Nhà nước | -5.2927 | +0.6279 | -5.9206 | -11.41% | 68 | 1/6 | 0.1667 |
| 2025-04-27 | Tổng duyệt cấp Nhà nước | -4.6513 | -1.5202 | -3.1311 | +19.13% | 59 | 1/5 | 0.2000 |
| 2025-04-30 | Lễ kỷ niệm & Diễu binh chính thức | -6.2975 | -0.9837 | -5.3139 | +6.55% | 82 | 1/6 | 0.1667 |

> **Lưu ý diễn giải:** Điều chắc chắn nhất quán ở cả 4 sự kiện là **tốc độ vành đai 1 km giảm mạnh** (DiD âm và đứng hạng cực trị nhất `1/6` hoặc `1/5`); ngược lại, biến động số lượt ở vành đai đổi dấu giữa các sự kiện (`+14.85% / -11.41% / +19.13% / +6.55%`). 2025-04-18 and 2025-04-25 share the exact same Friday placebo pool and are NOT independent.
