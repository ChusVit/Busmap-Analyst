### Bảng 3: Tổng hợp độ trễ xe buýt & Top-15 điểm nóng (RQ3, mức lượt, phi-terminal)

> **Nguồn:** `results/rq3/rq3_summary.json` (`git_sha=8bf22c3`), `results/rq3/top50_by_total_delay.csv`

- **Phạm vi điển hình (`53` ngày):** `13,309,209` lượt, `3,265,142.1` bus-km, `167,945.32` bus-h vận hành.
- **Tổng delay 3 cách tính:** Không kẹp = `47,218.09` bus-h · **Kẹp theo lượt (chính) = `52,664.94` bus-h** (`31.36%` giờ vận hành) · Kẹp theo segment = `57,230.98` bus-h (`+8.67%` so với kẹp theo lượt).
- **Ổn định theo tuần (trung bình 15 cặp tuần):** `Spearman(total_delay) = 0.9526`, `Spearman(n_passes) = 0.9596`, `Spearman(delay_per_pass) = 0.9245`, `Jaccard_top20(total_delay) = 0.4919`, `Jaccard_top20(delay_per_pass) = 0.4364`.

| Hạng | Cell ID | Địa điểm (OSM) | ff_source | Số lượt (n_passes) | Tổng trễ (bus-h) | Trễ / lượt (s) |
|---:|---|---|---|---:|---:|---:|
| 1 | `hcmc_167_137` | — | `free_flow_hours` | 64,499 | 491.60 | 27.44 |
| 2 | `hcmc_198_105` | — | `free_flow_hours` | 41,322 | 456.76 | 39.79 |
| 3 | `hcmc_180_114` | — | `free_flow_hours` | 15,516 | 360.69 | 83.69 |
| 4 | `hcmc_180_144` | — | `free_flow_hours` | 31,994 | 351.91 | 39.60 |
| 5 | `hcmc_156_107` | — | `free_flow_hours` | 40,397 | 307.05 | 27.36 |
| 6 | `hcmc_169_135` | — | `free_flow_hours` | 27,475 | 280.24 | 36.72 |
| 7 | `hcmc_168_139` | — | `free_flow_hours` | 47,150 | 252.46 | 19.28 |
| 8 | `hcmc_181_143` | Hẻm 76 Bạch Đằng | `free_flow_hours` | 15,624 | 245.93 | 56.66 |
| 9 | `hcmc_167_133` | — | `free_flow_hours` | 29,560 | 234.76 | 28.59 |
| 10 | `hcmc_172_138` | — | `free_flow_hours` | 27,953 | 232.74 | 29.97 |
| 11 | `hcmc_193_166` | — | `free_flow_hours` | 38,871 | 228.76 | 21.19 |
| 12 | `hcmc_188_112` | — | `free_flow_hours` | 29,672 | 225.43 | 27.35 |
| 13 | `hcmc_168_137` | — | `free_flow_hours` | 31,072 | 218.02 | 25.26 |
| 14 | `hcmc_194_166` | — | `free_flow_hours` | 37,746 | 217.34 | 20.73 |
| 15 | `hcmc_184_144` | — | `free_flow_hours` | 18,790 | 213.82 | 40.97 |
