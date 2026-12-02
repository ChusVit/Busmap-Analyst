### Bảng 2: Ước lượng ùn tắc ban ngày 07–18h (RQ1, phi-terminal, lọc ≥ 150 m)

> **Nguồn:** `results/rq1/time_of_day_profile.json` (`git_sha=ab7dd0c`), `results/rq1/sensitivity_threshold.json` (`git_sha=ab7dd0c`), `results/rq1/top20_congested_cells.csv`

- **So sánh cao điểm sáng vs chiều (ngày thường):** lúc `07h` đạt `v_sm = 18.01` km/h (`25.34%` slots kẹt), trong khi lúc `17h` giảm xuống `16.15` km/h (`32.98%` slots kẹt).
- **Lưu ý độ nhạy `v_ff` trong Top-20:** hạng 1 (`hcmc_169_148`) và hạng 3 (`hcmc_168_146`) dùng `ff_source = fallback_hours`; khi giới hạn chỉ lấy ô `free_flow_hours`, độ trùng Jaccard giữa hai danh sách Top-20 là `0.8182` (`18/20` ô trùng).

| Nhóm ngày | n cell-slots | Bus-km | v_sm toàn mạng (km/h) | Median r | % Kẹt r<0.6 (slots) | % Kẹt r<0.6 (bus-km) | % Nặng r<0.4 (slots) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ngày thường | 1,999,750 | 1,565,608.9 | 18.2017 | 0.7665 | 22.4590% | 20.3319% | 5.8457% |
| Cuối tuần | 720,233 | 562,035.5 | 19.4546 | 0.7975 | 16.5942% | 13.8599% | 3.7663% |
| Ngày lễ | 313,880 | 232,916.9 | 21.1053 | 0.8431 | 10.3403% | 7.6236% | 1.6854% |

**Top-10 ô ùn tắc giờ cao điểm (`rank_eligible`, phi-terminal):**

| Hạng | Cell ID | Địa điểm (OSM hiện tại) | ff_source | n_peak_slots | v_ff (km/h) | v_sm cao điểm | % Kẹt (slots) |
|---:|---|---|---|---:|---:|---:|---:|
| 1 | `hcmc_169_148` | Mai Chí Thọ, Phường An Khánh, Thành phố Hồ Chí Minh | `fallback_hours` | 112 | 50.89 | 8.61 | 97.32% |
| 2 | `hcmc_175_139` | Phường Tân Định, Thành phố Hồ Chí Minh | `free_flow_hours` | 384 | 23.64 | 6.51 | 96.35% |
| 3 | `hcmc_168_146` | Mai Chí Thọ, Phường An Khánh, Thành phố Hồ Chí Minh | `fallback_hours` | 124 | 42.54 | 13.05 | 94.35% |
| 4 | `hcmc_171_140` | Đường Nguyễn Du, Phường Sài Gòn, Thành phố Hồ Chí Minh | `free_flow_hours` | 361 | 21.12 | 6.52 | 93.35% |
| 5 | `hcmc_189_168` | Hẻm 16/3 Đường Đỗ Xuân Hợp, Phường Phước Long, Thành phố Hồ Chí Minh | `free_flow_hours` | 179 | 24.99 | 8.32 | 94.41% |
| 6 | `hcmc_183_138` | Hồ Xuân Hương, Phường Bình Thạnh, Thành phố Hồ Chí Minh | `free_flow_hours` | 442 | 24.43 | 8.66 | 92.08% |
| 7 | `hcmc_166_139` | Hẻm 319 Nguyễn Công Trứ, Phường Bến Thành, Thành phố Hồ Chí Minh | `free_flow_hours` | 222 | 28.48 | 10.00 | 91.89% |
| 8 | `hcmc_176_139` | Hẻm 12 Phan Kế Bính, Phường Tân Định, Thành phố Hồ Chí Minh | `free_flow_hours` | 491 | 28.89 | 12.23 | 93.69% |
| 9 | `hcmc_176_160` | Đường Mai Chí Thọ, Phường Bình Trưng, Thành phố Hồ Chí Minh | `free_flow_hours` | 495 | 23.05 | 7.02 | 93.74% |
| 10 | `hcmc_172_140` | Đường Lê Duẩn, Phường Sài Gòn, Thành phố Hồ Chí Minh | `free_flow_hours` | 392 | 28.14 | 7.55 | 91.33% |
