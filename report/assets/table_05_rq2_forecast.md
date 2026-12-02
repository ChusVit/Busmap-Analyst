### Bảng 5: Đánh giá mô hình dự báo ngắn hạn +15 / +30 phút, Onset & Độ vững theo ngày (RQ2)

> **Nguồn:** `results/rq2/metrics.json` (`git_sha=f6a8ff1`)

| Mô hình | MAE_r (+15m) | F1@τ_opt (+15m) | MAE_r (+30m) | F1@τ_opt (+30m) | Onset F1 (+15m) | Onset Recall (+15m) | True-Onset MAE_r (+15m) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Persistence | 0.1516 | 0.5021 | 0.1552 | 0.4842 | 0.1904 | 0.1473 | 0.2891 |
| Historical (slot đích) | 0.1249 | 0.5292 | 0.1248 | 0.5303 | 0.3973 | 0.4320 | 0.1988 |
| Linear Regression | 0.1163 | 0.5614 | 0.1176 | 0.5523 | 0.3814 | 0.3307 | 0.2126 |
| GBT (LODO) | 0.1150 | 0.5708 | 0.1165 | 0.5598 | 0.3845 | 0.3357 | 0.2127 |

- **Độ vững theo ngày test (`23` ngày):** GBT thắng Historical trên `23/23` ngày (+15m) và `23/23` ngày (+30m); thắng Persistence trên `23/23` ngày ở cả hai tầm.
- **Mức cải thiện toàn cục (+15m):** GBT giảm MAE_r `24.14%` so với Persistence và `7.93%` so với Historical (slot đích).
- **Kết luận trung thực về Onset:** Dù GBT tốt nhất về MAE toàn cục, baseline **Historical đặt đúng slot đích** đạt F1, Recall và MAE cao hơn ở tập khởi phát kẹt (onset).
