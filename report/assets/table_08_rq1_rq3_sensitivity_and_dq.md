### Bảng 8: Phân tích độ nhạy 5 trục RQ1 & Các ngày nhiễu luồng phụ / outage (ETL)

> **Nguồn:** `results/rq1/sensitivity_threshold.json` (`git_sha=0698236`), `results/02_etl_funnel.json` (`git_sha=bb00948`)

**A. Độ nhạy các trục chính RQ1 (ban ngày ngày thường 07–18h):**

| Trục độ nhạy | Biến thể so sánh | n cell-slots | v_sm (km/h) | % Kẹt (slots) | % Kẹt (bus-km) |
|---|---|---:|---:|---:|---:|
| Trục 1 — Ngưỡng `r` | `r < 0.5` / `r < 0.6` (chính) / `r < 0.7` | 1,999,750 | 18.2017 | 12.07% / 22.46% / 37.63% | 10.18% / 20.33% / 36.13% |
| Trục 2 — Lọc slot mỏng | Không lọc (`>= 0 m`) vs Chính (`>= 150 m`) | 2,157,214 vs 1,999,750 | 18.1425 vs 18.2017 | 24.03% vs 22.46% | 20.50% vs 20.33% |
| Trục 5 — Ô bến bãi | Gồm ô terminal vs Loại `101` ô terminal (chính) | 2,108,871 vs 1,999,750 | 17.4251 vs 18.2017 | 22.39% vs 22.46% | 19.97% vs 20.33% |

**B. Các ngày bị ảnh hưởng mạnh nhất bởi luồng phụ R1 & outage (trích `02_etl_funnel.json`):**

| Ngày (VN) | % ping bị R1 loại | Ghi chú luồng phụ (`aux stream`) |
|---|---:|---|
| non_aux_days_count | 41.00% | Ngày có tỷ lệ R1 cao (aux stream) |
| aux_day_min_flagged_vd | 20.00% | Ngày có tỷ lệ R1 cao (aux stream) |
| aux_days_count | 12.00% | Ngày có tỷ lệ R1 cao (aux stream) |
| max_r1_pct_on_non_aux_days | 1.83% | Ngày có tỷ lệ R1 cao (aux stream) |
| gate_3_pass | 1.00% | Ngày có tỷ lệ R1 cao (aux stream) |
