# Phase 6 Report — RQ2 Short-Term Traffic Congestion Forecasting

**Phạm vi:** S6.1b (`pipelines/batch/08_features.py`), S6.2 (`tests/test_no_leakage.py`), S6.3b (`pipelines/batch/09_rq2_forecast.py`).  
**Nguồn số liệu duy nhất:** `results/rq2/features_summary.json` (`git_sha = 3bb993f`), `results/rq2/metrics.json` (`git_sha = f6a8ff1`), `results/rq2/feature_importance.json` (`config_hash = 0cbf5948ed8c`).  
*Báo cáo này được sinh tự động bằng `scripts/generate_phase6_report.py` đọc trực tiếp từ JSON.*

---

## 1. Bảng feature, chống leakage & Leave-One-Day-Out (S6.1b + S6.2)

- **Tập ô dự báo:** `1,785` ô non-terminal có `v_ff` và `>= 100` slot quan sát trong tập train.
- **Lưới đầy đủ & chống leakage:** mọi lag (`t-1`, `t-2`) và lead (`t+1`, `t+2`) được join theo `global_slot ± k`, không dùng `lag()`/`lead()` theo thứ tự dòng. Target hợp lệ yêu cầu `target_n_buses >= 2`.
- **Historical profile đúng slot đích (`hist_r_h1`, `hist_r_h2`) & Leave-One-Day-Out (LODO):** trên dòng train, mọi feature hist (`hist_r_t`, `hist_r_h1`, `hist_r_h2` và fallback trung bình ô) tính theo LODO từ các ngày train khác (`n_other_days >= 3`). Dòng val/test dùng profile train-only (`data/lake/baselines/hist_profile/`).
- **`is_event` bị loại khỏi `FEATURE_COLS`** vì tập `train + val` (`2025-03-20` → `2025-04-17`) không có ngày cấm đường nào (`0` tín hiệu).
- **Kiểm tra chống leakage (`tests/test_no_leakage.py`):** **5/5 PASSED** (baselines train-only, split rời nhau theo thời gian, khớp `global_slot ± k`, không có cột target/lead/`is_event` trong features, xác minh LODO trên mẫu train).

| Split | Khoảng ngày | Tổng dòng | `n_valid_h1` (+15m) | `n_valid_h2` (+30m) | `MAE(hist_r_t vs r_t)` | `hist_h1_fallback` |
|---|---|---:|---:|---:|---:|---:|
| `train` | `2025-03-20` → `2025-04-13` | `1,949,631` | `1,644,419` | `1,620,856` | `0.1233` | `6.03%` |
| `val` | `2025-04-14` → `2025-04-17` | `318,697` | `269,731` | `265,855` | `0.1176` | `0.68%` |
| `test` | `2025-04-18` → `2025-05-10` | `1,602,691` | `1,359,062` | `1,337,025` | `0.1297` | `3.7%` |

---

## 2. Kết quả tổng thể trên tập TEST (`2025-04-18` → `2025-05-10`)

- **Sanity gate (GBT cải thiện MAE +15 phút so với Persistence ≤ 40%):** **`24.14%`** → **`PASS`**.

### +15 phút (`h1_15m`) — `n = 1,359,062`, base rate congested (`r < 0.6`) = `17.07%`
- Lưới tuning VAL (`MAE_r`): LR `{'0.001': 0.11, '0.01': 0.1102, '0.1': 0.1126}` (chọn `regParam=0.001`); GBT `{'d4_i30': 0.1103, 'd6_i40': 0.1093, 'd6_i80': 0.109, 'd8_i60': 0.1091}` (chọn `maxDepth=6, maxIter=80`).
- So sánh GBT (`MAE_r`): chênh `-0.0366` (`+24.14%`) so với Persistence; chênh `-0.0099` (`+7.93%`) so với **Historical đặt đúng slot đích**.
- Độ vững theo từng ngày test (`per_day_robustness`): trên `23` ngày test, GBT có `MAE_r` thấp hơn `Historical (slot đích)` ở **`23/23` ngày** và thấp hơn `Persistence` ở **`23/23` ngày**.

| Mô hình | `MAE_r` | `RMSE_r` | `MAE_kmh` | `F1 (τ = 0.6)` | `P / R (τ = 0.6)` | `τ_opt (val)` | `F1 (τ_opt)` | `P / R (τ_opt)` |
|---|---:|---:|---:|---:|---|---:|---:|---|
| Historical (slot đích) | `0.1249` | `0.1718` | `3.6223` | `0.4855` | `0.5959` / `0.4096` | `0.66` | `0.5292` | `0.4997` / `0.5625` |
| Historical (slot `t`, tham khảo) | `0.1276` | `0.1748` | `3.7007` | `0.471` | `0.5816` / `0.3958` | `0.66` | `0.5178` | `0.491` / `0.5476` |
| Persistence (`r_t`) | `0.1516` | `0.2065` | `4.385` | `0.4942` | `0.5031` / `0.4857` | `0.64` | `0.5021` | `0.4545` / `0.561` |
| Linear Regression | `0.1163` | `0.1579` | `3.3724` | `0.4769` | `0.6883` / `0.3649` | `0.66` | `0.5614` | `0.5711` / `0.552` |
| GBTRegressor | `0.115` | `0.1558` | `3.3284` | `0.4981` | `0.6945` / `0.3883` | `0.66` | `0.5708` | `0.5772` / `0.5646` |

### +30 phút (`h2_30m`) — `n = 1,337,025`, base rate congested (`r < 0.6`) = `17.26%`
- Lưới tuning VAL (`MAE_r`): LR `{'0.001': 0.111, '0.01': 0.1114, '0.1': 0.1146}` (chọn `regParam=0.001`); GBT `{'d4_i30': 0.1112, 'd6_i40': 0.1102, 'd6_i80': 0.1099, 'd8_i60': 0.1101}` (chọn `maxDepth=6, maxIter=80`).
- So sánh GBT (`MAE_r`): chênh `-0.0387` (`+24.94%`) so với Persistence; chênh `-0.0083` (`+6.65%`) so với **Historical đặt đúng slot đích**.
- Độ vững theo từng ngày test (`per_day_robustness`): trên `23` ngày test, GBT có `MAE_r` thấp hơn `Historical (slot đích)` ở **`23/23` ngày** và thấp hơn `Persistence` ở **`23/23` ngày**.

| Mô hình | `MAE_r` | `RMSE_r` | `MAE_kmh` | `F1 (τ = 0.6)` | `P / R (τ = 0.6)` | `τ_opt (val)` | `F1 (τ_opt)` | `P / R (τ_opt)` |
|---|---:|---:|---:|---:|---|---:|---:|---|
| Historical (slot đích) | `0.1248` | `0.1716` | `3.6188` | `0.4867` | `0.5963` / `0.4112` | `0.66` | `0.5303` | `0.5001` / `0.5645` |
| Historical (slot `t`, tham khảo) | `0.1305` | `0.1781` | `3.7827` | `0.4571` | `0.5661` / `0.3834` | `0.66` | `0.5061` | `0.4814` / `0.5334` |
| Persistence (`r_t`) | `0.1552` | `0.2112` | `4.4918` | `0.4722` | `0.4837` / `0.4613` | `0.66` | `0.4842` | `0.4186` / `0.5741` |
| Linear Regression | `0.1176` | `0.1599` | `3.4111` | `0.4659` | `0.6795` / `0.3544` | `0.66` | `0.5523` | `0.5636` / `0.5416` |
| GBTRegressor | `0.1165` | `0.1581` | `3.3753` | `0.4839` | `0.68` / `0.3756` | `0.66` | `0.5598` | `0.5655` / `0.5542` |

**Đánh giá trung thực về MAE vs phân loại:**
- Ở bài toán hồi quy (`MAE_r`, `RMSE_r`, `MAE_kmh`), `GBTRegressor` đạt sai số thấp nhất ở cả hai horizon, nhưng khoảng cách so với `Linear Regression` rất nhỏ và mức cải thiện so với `Historical (slot đích)` chỉ ở mức vừa phải.
- Ở bài toán phân loại (`r < 0.6`) với ngưỡng mặc định `τ = 0.6`, các mô hình hồi quy bị co về trung bình nên có recall thấp hơn `Persistence`; khi chọn ngưỡng `τ_opt` trên tập validation để tối đa F1, cả `GBT`, `Linear Regression` và `Historical` đều cải thiện F1 rõ rệt.

---

## 3. Phân tích Onset (`r_t >= 0.6` và quan sát được → `target_r < 0.6`)

Ở tập ứng viên `r_t >= 0.6`, `Persistence` luôn dự báo `>= 0.6` nên `recall = 0.0` (tại `τ = 0.6`). Trên tập **chỉ onset thật**, chỉ báo `recall` và `MAE` (không báo precision vì mọi mẫu đều dương tính).

### Onset +15 phút (`h1_15m`) — ứng viên `n = 1,037,598` (base rate onset = `10.09%`), onset thật `n = 104,653`

| Mô hình | Ứng viên `F1 (τ = 0.6)` | Ứng viên `F1 (τ_opt)` | Ứng viên `P / R (τ_opt)` | Onset thật `MAE_r` | Onset thật `MAE_kmh` | Onset thật `Recall (τ = 0.6 / τ_opt)` |
|---|---:|---:|---|---:|---:|---|
| Historical (slot đích) | `0.3371` | `0.3973` | `0.3677` / `0.432` | `0.1988` | `5.675` | `0.268` / `0.432` |
| Persistence | `0.0` | `0.1904` | `0.2693` / `0.1473` | `0.2891` | `7.9726` | `0.0` / `0.1473` |
| Linear Regression | `0.2361` | `0.3814` | `0.4505` / `0.3307` | `0.2126` | `6.0051` | `0.149` / `0.3307` |
| GBTRegressor | `0.2462` | `0.3845` | `0.4499` / `0.3357` | `0.2127` | `6.007` | `0.1568` / `0.3357` |

### Onset +30 phút (`h2_30m`) — ứng viên `n = 1,029,229` (base rate onset = `10.8%`), onset thật `n = 111,171`

| Mô hình | Ứng viên `F1 (τ = 0.6)` | Ứng viên `F1 (τ_opt)` | Ứng viên `P / R (τ_opt)` | Onset thật `MAE_r` | Onset thật `MAE_kmh` | Onset thật `Recall (τ = 0.6 / τ_opt)` |
|---|---:|---:|---|---:|---:|---|
| Historical (slot đích) | `0.3569` | `0.413` | `0.3855` / `0.4447` | `0.1995` | `5.7265` | `0.2843` / `0.4447` |
| Persistence | `0.0` | `0.2322` | `0.2613` / `0.209` | `0.297` | `8.2318` | `0.0` / `0.209` |
| Linear Regression | `0.2564` | `0.3968` | `0.4657` / `0.3457` | `0.2144` | `6.095` | `0.1638` / `0.3457` |
| GBTRegressor | `0.2772` | `0.4013` | `0.4618` / `0.3548` | `0.2126` | `6.0426` | `0.1813` / `0.3548` |

**Nhận xét trung thực về Onset:** trên cả `+15 phút` và `+30 phút`, baseline đơn giản **`Historical (slot đích)` vượt cả `GBTRegressor` lẫn `Linear Regression` về `F1`, `Recall`, và `MAE` trên tập onset thật** (trong khi `GBT`/`LR` có `Precision` cao hơn ở tập ứng viên và `Persistence` có `Recall = 0` tại `τ = 0.6`).

---

## 4. Phân tầng theo ngày test, độ tin cậy & Vùng × Chế độ phân luồng (`18–30/04`)

### 4.1 Theo nhóm ngày test & độ tin cậy (`GBTRegressor`, `+15 phút` và `+30 phút`)

| Nhóm đánh giá | `+15m n` | `+15m MAE_r` | `+15m MAE_kmh` | `+15m F1 (τ_opt)` | `+30m n` | `+30m MAE_r` | `+30m F1 (τ_opt)` |
|---|---:|---:|---:|---:|---:|---:|---:|
| `test_normal` | `856,648` | `0.1143` | `3.3325` | `0.5882` | `842,530` | `0.116` | `0.5773` |
| `test_event` | `224,255` | `0.1168` | `3.3892` | `0.6028` | `221,343` | `0.1189` | `0.5909` |
| `test_holiday` | `255,035` | `0.1146` | `3.2351` | `0.3464` | `250,995` | `0.1149` | `0.3398` |
| `test_event_and_holiday` | `23,124` | `0.1266` | `3.6142` | `0.3922` | `22,157` | `0.1286` | `0.3755` |
| `high_n_buses_ge_3` | `773,486` | `0.1126` | `3.1635` | `0.5881` | `777,557` | `0.114` | `0.5739` |
| `medium_n_buses_eq_2` | `333,488` | `0.1139` | `3.3403` | `0.5508` | `328,476` | `0.1158` | `0.5427` |
| `low_or_missing_n_buses_le_1` | `252,088` | `0.1235` | `3.8185` | `0.5403` | `230,992` | `0.1258` | `0.5328` |

### 4.2 Vùng × Chế độ phân luồng `18–30/04` (so với ngoài chế độ `05–10/05`, bỏ lễ `01–04/05`)

| Horizon | Vùng | Trong chế độ — ngày cấm (`MAE_r` / `n`) | Trong chế độ — ngày không cấm (`MAE_r` / `n`) | Ngoài chế độ `05–10/05` (`MAE_r` / `n`) | `Δ MAE_r` (cấm − ngoài) | `Δ MAE_r` (không cấm − ngoài) |
|---|---|---:|---:|---:|---:|---:|
| +15m | `polygon` | `0.1339` (`3,035`) | `0.1336` (`6,768`) | `0.1053` (`12,572`) | `0.0286` | `0.0283` |
| +15m | `ring_1km` | `0.1398` (`13,321`) | `0.126` (`24,149`) | `0.1053` (`24,507`) | `0.0345` | `0.0207` |
| +15m | `rest` | `0.1162` (`231,023`) | `0.1137` (`423,850`) | `0.1148` (`364,802`) | `0.0014` | `-0.0011` |
| +30m | `polygon` | `0.141` (`3,014`) | `0.1399` (`6,658`) | `0.1069` (`12,384`) | `0.0341` | `0.033` |
| +30m | `ring_1km` | `0.1514` (`13,119`) | `0.1303` (`23,709`) | `0.1064` (`24,138`) | `0.045` | `0.0239` |
| +30m | `rest` | `0.1177` (`227,367`) | `0.1151` (`416,378`) | `0.1167` (`359,263`) | `0.001` | `-0.0016` |

- Ở vùng `rest`, sai số `MAE_r` gần như không đổi giữa trong chế độ và `05–10/05`. Ngược lại ở **`polygon` và `ring_1km`**, sai số tăng rõ rệt trong chế độ `18–30/04` so với `05–10/05`; riêng ở **`ring_1km`**, sai số tăng thêm rõ rệt trên các ngày cấm đường so với ngày không cấm (`+15m`: `0.1398` vs `0.126`; `+30m`: `0.1514` vs `0.1303`), trong khi ở **`polygon`**, ngày cấm và ngày không cấm gần như ngang nhau (`+15m`: `0.1339` vs `0.1336`; `+30m`: `0.141` vs `0.1399`).

---

## 5. Feature Importance của GBTRegressor (`results/rq2/feature_importance.json`)

| Hạng | `+15 phút` Feature | Importance | `+30 phút` Feature | Importance |
|---:|---|---:|---|---:|
| 1 | `hist_r_h1` | `0.540281` | `hist_r_h2` | `0.576104` |
| 2 | `hist_r_t` | `0.107003` | `hist_r_t` | `0.089808` |
| 3 | `r_t` | `0.068843` | `hour_vn` | `0.061112` |
| 4 | `nbr8_mean_r_t` | `0.052971` | `r_t` | `0.056478` |
| 5 | `r_lag1` | `0.047432` | `nbr8_mean_r_t` | `0.042909` |
| 6 | `hour_vn` | `0.046238` | `r_lag1` | `0.041564` |
| 7 | `r_lag2` | `0.039965` | `r_lag2` | `0.033936` |
| 8 | `day_type_idx` | `0.028164` | `day_type_idx` | `0.033074` |
| 9 | `v_ff_kmh` | `0.024703` | `v_ff_kmh` | `0.025879` |
| 10 | `n_buses_t` | `0.018865` | `hist_h2_fallback` | `0.0153` |
