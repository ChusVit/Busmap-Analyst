# Phase 5 Report — RQ3 Bus Delay Hotspots & RQ4 Event Impact

**Phạm vi:** S5.1b (`pipelines/batch/06_rq3_hotspots.py`) và S5.2c (`pipelines/batch/07_rq4_events.py`).  
**Nguồn số liệu duy nhất:** `results/rq3/rq3_summary.json` (`git_sha = 8bf22c3`), `results/rq3/top50_by_total_delay.csv`, `results/rq3/top50_by_delay_per_pass.csv`, `results/rq4/rq4_summary.json` (`git_sha = 1e7c8ab`), `results/rq4/polygon_diversion_regime.csv`, `results/rq4/detour_lost_cells.csv`, `results/rq4/detour_surge_cells.csv`. Mọi hiệu số `delta_*` được chép trực tiếp từ JSON.

---

## Phần 1 — RQ3: Điểm nóng trễ xe buýt (`06_rq3_hotspots.py`)

### 1.1 Đơn vị đo, phạm vi & đối chứng 3 cách tính delay

- **Đơn vị phân tích là lượt (`pass`):** các segment đang chạy (`NOT is_dwell_seg AND NOT is_layover`) liên tiếp của cùng một xe trong cùng một ô (`start_ts == lag(end_ts)`). `delay_pass = max(0, Σdt − Σdist / v_ff(cell))`.
- **Phạm vi:** giống RQ1 (`NOT is_outage_slot`, ô có `v_ff`, `NOT is_terminal_cell` — `1,833` ô; profile điển hình loại khung cấm đường).
- **Tỷ trọng `bus-km` nằm ngoài phạm vi (`results/rq3/rq3_summary.json`):** trên tổng `3,644,486.23` bus-km moving không outage, **`8.132%`** nằm ngoài phạm vi ô (`0.8943%` ô không có `v_ff` + `7.2377%` ô terminal) và **`10.4071%`** nằm ngoài phạm vi điển hình (khi loại thêm khung cấm đường).

**So sánh 3 cách tính tổng delay (`results/rq3/rq3_summary.json`):**

| Phạm vi | `n_passes` | `operating_bus_hours` | Không kẹp (bus-h) | Kẹp theo lượt (bus-h) | Kẹp theo segment (bus-h) | Thổi phồng seg vs pass |
|---|---:|---:|---:|---:|---:|---:|
| Toàn bộ 53 ngày điển hình (non-terminal) | `13,309,209` | `167,945.32` | `47,218.09` | `52,664.94` | `57,230.98` | `+8.67%` |
| Ngày `2025-04-01` (non-terminal) | `287,022` | `3,667.86` | `1,084.06` | `1,190.03` | `1,287.31` | `+8.1749%` |
| Ngày `2025-04-01` (gồm cả ô terminal) | `322,300` | `4,234.67` | `1,227.50` | `1,386.17` | `1,517.08` | `+9.4441%` |

- **Gate độ lớn hợp lý — PASS:** tổng delay kẹp theo lượt (`52,664.94` bus-h, trung bình `993.68` bus-h/ngày) chiếm **`31.3584%`** tổng thời gian vận hành moving (`167,945.32` bus-h, trung bình `3,168.78` bus-h/ngày).
- **Theo loại ngày điển hình:** ngày thường `33.0736%` (`1,103.92` bus-h/ngày), cuối tuần `29.2611%` (`883.13` bus-h/ngày), ngày lễ `23.9789%` (`608.51` bus-h/ngày).

### 1.2 Độ ổn định theo tuần & Các kiểm tra độ nhạy

**Độ ổn định theo tuần (6 tuần ngày thường có ≥ 3 ngày: `W13–W17, W19`, `15` cặp tuần):**

| Chỉ số (`results/rq3/rq3_summary.json`) | Mean | Min | Max |
|---|---:|---:|---:|
| Spearman `n_passes` (mốc ổn định lưu lượng xe buýt) | `0.9596` | `0.8901` | `0.9962` |
| Spearman `total_delay` (pha trộn lưu lượng và mức kẹt) | `0.9526` | `0.8876` | `0.9882` |
| **Spearman `delay_per_pass` (bằng chứng chính về ổn định mức kẹt)** | **`0.9245`** | **`0.8719`** | **`0.9689`** |
| Jaccard top-20 `total_delay` | `0.4919` | `0.2500` | `0.8182` |
| Jaccard top-20 `delay_per_pass` | `0.4364` | `0.3333` | `0.6000` |

- Vì Spearman của riêng `n_passes` đã là `0.9596`, Spearman `total_delay` (`0.9526`) phản ánh phần lớn cấu trúc tuyến cố định; **Spearman `delay_per_pass` (`0.9245`) mới là bằng chứng chính cho thấy mức độ kẹt tương đối giữa các ô ổn định qua các tuần**.
- Tuy nhiên, **Jaccard top-20 giữa các tuần thấp** (`0.4919` cho tổng delay và `0.4364` cho delay/lượt), cho thấy ranh giới top-20 có dao động theo tuần.

**Độ tin cậy tốc độ giờ cao điểm:** dùng `peak_p50_p10_v_sm = P50(v_sm)/P10(v_sm)` (tương đương `P90/P50` thời gian đi qua ô, phản ánh đuôi chậm bất định; biên cực trị trên `1,805` ô `rank_eligible` là `[1.0, 4.8303]`). Cột `peak_p90_p50_v_sm_upper_tail` được giữ riêng để tham khảo.

**Ba kiểm tra độ nhạy của RQ3 (`results/rq3/rq3_summary.json`):**
1. **Lọc dwell (`with_dwell` vs `moving_only`):** giữ lại segment dwell làm tổng delay tăng từ `52,664.94` lên `56,964.02` bus-h (`delta = +4,299.08` bus-h, `+8.16%`); Jaccard top-20 là `0.7391` (`total_delay`) và `0.6667` (`delay_per_pass`).
2. **Nguồn `v_ff` (`all_eligible` vs `primary_ff` chỉ dùng `free_flow_hours`):**
   - `total_delay`: `0/20` ô fallback trong top-20; Jaccard top-20 = **`1.0`**, top-50 = **`1.0`**.
   - `delay_per_pass`: `3/20` ô fallback trong top-20; Jaccard top-20 = **`0.7391`**, top-50 = **`0.8182`**.
3. **Chế độ phân luồng polygon `18–30/04`:** có **`8/20` hotspot top-20 `total_delay` nằm trong polygon hoặc vành đai ≤ 1 km** (`results/rq4/rq4_summary.json`: `rq3_top20_in_polygon_or_ring_1km`). Khi loại các ngày `18–30/04` khỏi `135` ô polygon + vành đai:
   - Tổng delay giảm `52,664.94` → `50,906.58` bus-h (`delta = -1,758.36` bus-h, `-3.3388%`; tỷ trọng delay giảm `-0.3071` điểm %).
   - Jaccard top-20: **`0.7391`** (`total_delay`) và **`0.9048`** (`delay_per_pass`).

### 1.3 Top-10 điểm nóng theo Tổng delay & theo Delay/lượt

Tiêu chí xếp hạng (`config/project.yaml`): `n_passes >= 200`, `NOT is_terminal_cell` (`1,805` ô `rank_eligible`; biên cực trị: `n_passes = [202, 64,499]`, `total_delay = [0.181, 491.6]` bus-h, `delay_per_pass = [1.03, 83.686]` s). Đầy đủ 50 ô nằm ở `results/rq3/top50_by_total_delay.csv` và `results/rq3/top50_by_delay_per_pass.csv`.

| Hạng | Top-10 Tổng delay (`cell_id`, `ff_source`) | `n` (lượt) | Tổng delay (bus-h) | Delay/lượt (s) | Top-10 Delay/lượt (`cell_id`, `ff_source`) | `n` (lượt) | Delay/lượt (s) |
|---:|---|---:|---:|---:|---|---:|---:|
| 1 | `hcmc_167_137` (`free_flow_hours`) | `64,499` | `491.600` | `27.439` | `hcmc_180_114` (`free_flow_hours`) | `15,516` | `83.686` |
| 2 | `hcmc_198_105` (`free_flow_hours`) | `41,322` | `456.763` | `39.793` | `hcmc_169_108` (`fallback_hours`) | `210` | `78.822` |
| 3 | `hcmc_180_114` (`free_flow_hours`) | `15,516` | `360.686` | `83.686` | `hcmc_174_142` (`free_flow_hours`) | `2,377` | `76.737` |
| 4 | `hcmc_180_144` (`free_flow_hours`) | `31,994` | `351.906` | `39.597` | `hcmc_169_148` (`fallback_hours`) | `3,108` | `73.422` |
| 5 | `hcmc_156_107` (`free_flow_hours`) | `40,397` | `307.054` | `27.363` | `hcmc_187_111` (`free_flow_hours`) | `10,101` | `72.978` |
| 6 | `hcmc_169_135` (`free_flow_hours`) | `27,475` | `280.242` | `36.720` | `hcmc_174_159` (`fallback_hours`) | `389` | `69.614` |
| 7 | `hcmc_168_139` (`free_flow_hours`) | `47,150` | `252.459` | `19.276` | `hcmc_157_120` (`free_flow_hours`) | `1,045` | `61.268` |
| 8 | `hcmc_181_143` (`free_flow_hours`) | `15,624` | `245.927` | `56.665` | `hcmc_178_105` (`free_flow_hours`) | `5,930` | `60.830` |
| 9 | `hcmc_167_133` (`free_flow_hours`) | `29,560` | `234.762` | `28.591` | `hcmc_151_140` (`free_flow_hours`) | `12,381` | `59.362` |
| 10 | `hcmc_172_138` (`free_flow_hours`) | `27,953` | `232.743` | `29.974` | `hcmc_141_113` (`free_flow_hours`) | `3,659` | `58.691` |

---

## Phần 2 — RQ4: Tác động sự kiện cấm đường & nghỉ lễ (`07_rq4_events.py`)

### 2.1 Chế độ phân luồng nhiều ngày ở polygon (`18–30/04`, phát hiện từ dữ liệu)

Chuỗi tỷ trọng `bus-km` nằm trong polygon trên toàn mạng (`05–20h`, `NOT outage`, `results/rq4/polygon_diversion_regime.csv`) cho thấy một chế độ phân luồng kéo dài liên tục suốt ngày:
- Trung vị toàn kỳ (bỏ 2 ngày đầu/cuối bị cắt, không dựa vào config): **`4.3002%`** (ngưỡng phát hiện `< 50%` trung vị = **`2.1501%`**).
- Script tự động phát hiện đúng **`13` ngày liên tiếp `2025-04-18` → `2025-04-30`** (tỷ trọng polygon tụt còn `0.8966%–1.9418%`), trước chế độ trung vị `4.3215%`, sau chế độ (`01/05` trở đi) hồi phục về `4.3360%`.
- **Nguồn tin chỉ khớp một phần:** báo chí ghi nhận thu hồi dải phân cách đường Lê Duẩn từ `17/04` và hạn chế xe theo khung giờ tại hơn 20 tuyến Quận 1 từ `22–30/04`; vì vậy chế độ `18–30/04` là **phát hiện từ dữ liệu** và được ghi vào `config/project.yaml` (`calendar.polygon_diversion_regime`).
- **Tác động mô tả của chế độ `(a)` trên khung `05–20h` (loại các ngày có outage trong `05–20h`: `n = 6` ngày chế độ không có khung cấm vs `25` ngày sạch trước chế độ):**
  - `polygon` passes: `-55.53%` (tỷ số so với `rest`: **`-57.18%`**);
  - `ring_1km` passes: `+7.11%` (tỷ số so với `rest`: **`+3.14%`**);
  - `rest` passes: `+3.85%`;
  - `DiD_ring_vs_rest`: **`-1.1566 km/h`** (`median_r`: `-0.0312`); số ô mất lượt (`> 50%`, `ctrl >= 20`): `88` ô (`polygon = 28`, `ring_1km = 20`, `rest = 40`).
- **Độ nhạy RQ1 theo chế độ phân luồng:** loại `18–30/04` khỏi `polygon` và `ring_1km` làm tốc độ ngày thường 7–18h tăng `+0.1789 km/h` (`18.2017` → `18.3806`), `% r < 0.6` giảm `-0.3620` điểm % (slots) / `-0.6119` điểm % (bus-km), Jaccard top-20 = **`0.8182`**.

### 2.2 Phân tách hiệu ứng Tổng = `(a)` Chế độ + `(b)` Khung cấm & Test Placebo

Tất cả ngày đối chứng sạch của từng sự kiện đều nằm **trước sự kiện và ngoài chế độ `18–30/04`** (`n = 4` ngày sạch cho mỗi sự kiện; đã loại `20/04` khỏi đối chứng `27/04` và `23/04` khỏi đối chứng `30/04`). Quy ước khung cấm là **tính bao gồm mốc kết thúc** (`parade_window_end_inclusive = true`, nên `27/04` `03:00–13:00` gồm slot `13:00–13:14`; `30/04` sau mask outage có `effective_window = 03:00–07:44`).

**Phân tách `DiD_ring_vs_rest` (`v_sm`, km/h) trong đúng khung giờ từng sự kiện (`results/rq4/rq4_summary.json`):**

| Sự kiện (khung hiệu lực ICT) | `(a)` Chế độ trong khung | `(b)` Khung cấm tăng thêm | Tổng `(a+b)` vs đối chứng sạch | Kiểm tra `(a+b) − tổng` | Placebo DiD `[min, max]` | Hạng sự kiện (`p_min`) |
|---|---:|---:|---:|---:|---:|---:|
| `2025-04-18` (`18:00–23:59`, 4 ctrl) | `+1.1646` | `-7.7160` | **`-6.5514`** | `0.0000` | `[-3.01, +2.20]` | **`1/6`** (`0.1667`) |
| `2025-04-25` (`15:30–23:59`, 4 ctrl) | `+0.6279` | `-5.9206` | **`-5.2927`** | `0.0000` | `[-2.53, +2.00]` | **`1/6`** (`0.1667`) |
| `2025-04-27` (`03:00–13:14`, 4 ctrl) | `-1.5202` | `-3.1311`* | **`-4.6513`** | `0.0000` | `[-1.16, +0.78]` | **`1/5`** (`0.2000`) |
| `2025-04-30` (`03:00–07:44`, 4 ctrl) | `-0.9837` | `-5.3139` | **`-6.2975`** | `-0.0001` | `[-0.37, +0.25]` | **`1/6`** (`0.1667`) |

*\*Ghi chú suy luận:*
- CI bootstrap trên 4 ngày đối chứng sạch **chỉ phản ánh sai số lấy mẫu của trung bình nhóm đối chứng**, không phản ánh toàn bộ dao động tự nhiên giữa các ngày (được thể hiện qua phân bố placebo). Với `27/04` hiệu ứng `(b)`, chỉ có `n = 2` ngày đối chứng cuối tuần trong chế độ (`19/04`, `20/04`) nên CI bootstrap được bỏ qua (`omitted_n_controls_lt_4`).
- Cả 4/4 sự kiện đều đạt **hạng 1** cho cả DiD âm nhất lẫn số ô `polygon + ring_1km` mất lượt cao nhất (`54`–`60` ô vs placebo `0`–`3` ô), nhưng do số ngày placebo ít nên **`p` nhỏ nhất có thể đạt chỉ là `1/6 ≈ 0.1667` (`18/04`, `25/04`, `30/04`) và `1/5 = 0.2000` (`27/04`)**, đồng thời **`18/04` và `25/04` dùng chung một tập placebo thứ Sáu nên không độc lập**.
- **Gate detour — PASS:** trên 3 ngày cấm không lễ (`18/04`, `25/04`, `27/04`), **`95.08%`** (`174/183`) ô mất lượt (`> 50%`) nằm trong `polygon` hoặc `ring_1km`; `polygon` giảm lượt `-79.69%` đến `-97.93%` ở cả 4 sự kiện.

### 2.3 So sánh ngày lễ (chủ yếu `01/05`) vs ngày thường tại hotspot RQ3

Trong nhóm 2 ngày lễ `30/04–01/05` (`7–18h`, `NOT outage`, `NOT parade`), số cell-slot từng ngày trên `1,833` ô là: **`2025-04-30`: `7,599`** (`11.04%` của nhóm 2 ngày, do khung cấm + outage), **`2025-05-01`: `61,244`**, `02/05`: `61,671`, `03/05`: `60,075`, `04/05`: `61,560`. Do đó nhóm 2 ngày thực chất là **chủ yếu `01/05`** (`holiday_apr30_may01_mostly_may01_7_18h`); bảng dưới báo riêng cả `01/05` đơn lẻ lẫn nhóm 2 ngày trên đủ 3 thước đo (`km/h`, `%`, `phút/km`):

| Tập ô (`7–18h`, `NOT outage`, `NOT parade`) | Ngày thường (`km/h` / `min/km`) | Lễ `01/05` đơn lẻ (`km/h` / `min/km`) | Chênh `01/05 − thường` (`km/h` / `%` / `min/km`) | Chênh `chủ yếu 01/05 (30/04–01/05) − thường` |
|---|---|---|---|---|
| Toàn mạng (`1,833` ô) | `18.2017` / `3.2964` | `21.6113` / `2.7763` | `+3.4096` / `+18.73%` / `-0.5201` | `+3.3422` / `+18.36%` / `-0.5114` |
| RQ3 Top-50 hotspots | `10.9787` / `5.4651` | `14.0908` / `4.2581` | `+3.1121` / `+28.35%` / `-1.2070` | `+3.0608` / `+27.88%` / `-1.1915` |
| RQ3 Top-20 hotspots | `10.1007` / `5.9402` | `13.0099` / `4.6119` | `+2.9092` / `+28.80%` / `-1.3283` | `+2.7272` / `+27.00%` / `-1.2629` |

*(Lưu ý: theo `%` và `phút/km`, mức cải thiện ở hotspot lớn hơn toàn mạng, nhưng theo `km/h` tuyệt đối thì toàn mạng tăng cao hơn — không kết luận một chiều rằng "hotspot tăng nhiều hơn".)*

### 2.4 Hạn chế của Phase 5
1. Mỗi giai đoạn cấm đường chỉ có **1 ngày treatment** (tổng cộng 4 ngày đã xác minh), nên sức mạnh thống kê placebo bị giới hạn (`p_min = 1/6` hoặc `1/5`).
2. Ngày **`2025-04-22`** (Hợp luyện lần 2) bị loại khỏi RQ4 do mất tín hiệu GPS toàn TP trùng khung cấm đường.
3. Tốc độ `v_sm` đo **trong polygon** lúc cấm chỉ phản ánh vài xe buýt còn sót lại (không phải tốc độ giao thông chung), nên mọi kết luận chính dựa trên **DiD vành đai ≤ 1 km vs phần còn lại** và **thay đổi số lượt (`n_passes`)**.
