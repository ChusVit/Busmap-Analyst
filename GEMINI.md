# GEMINI.md — Luật bắt buộc cho agent viết code trong repo này

Đây là đồ án học thuật (CO5135 Big Data, HCMUT). Kế hoạch tổng nằm ở `PLAN.md`. Đọc `PLAN.md` trước khi làm bất cứ việc gì.

## Luật không được vi phạm

1. **Không bịa số.** Không viết số liệu phân tích (tốc độ, %, MAE, F1, số bản ghi, throughput, thời gian chạy, số cụm…) trực tiếp vào code backend, frontend, report hay slides. Mọi con số phải được một script trong repo tính ra, ghi vào `results/` kèm block `_meta` (xem `PLAN.md` §5).
2. **Không giả lập để lấp chỗ trống.** Step nào không chạy được (thiếu dữ liệu, lỗi Java/Spark, hết RAM…) thì **dừng và báo FAIL kèm log thật**. Không thay bằng dữ liệu random, công thức tay hay "simulation mode".
3. **Dữ liệu tổng hợp (synthetic) chỉ được đặt trong `tests/fixtures/`**, chỉ dùng cho unit test, và phải ghi rõ là synthetic.
4. **Chỉ làm Step đang được giao.** Không thêm tính năng ngoài plan, không refactor phần không liên quan, không "làm luôn" Step sau.
5. **Tham số lấy từ `config/project.yaml`** (ngày train/test, ngày sự kiện, ngưỡng, đường dẫn). Không hardcode trong script.
6. **Chống leakage:** free-flow, historical profile và mọi thống kê dùng làm feature/baseline chỉ được tính trên tập train. Không dùng `lag()`/`lead()` theo thứ tự dòng cho chuỗi thời gian có khoảng trống. Join theo `global_slot ± k`.
7. **Không tuyên bố đã dùng kỹ thuật chưa có code** (K-Means, PageRank, GraphX, thời tiết…) ở bất kỳ đâu: UI, README, report.
8. **Kết thúc mỗi Step bằng STEP REPORT** theo mẫu `PLAN.md` §6: dán lệnh đã chạy và output thật (trích log), không diễn giải lại bằng lời. Nếu gate fail, ghi rõ FAIL.
9. Không commit `data/raw`, `data/lake`, `.env`, model lớn.

## Môi trường
- Spark chạy **local mode** (`local[8]`, driver memory 10g), JDK 17, Python 3.11 venv.
- Raw data: `data/raw/` · Lake: `data/lake/` · Kết quả nhỏ: `results/` (được commit).
- Commit message: `S<phase>.<step>: <mô tả>`.
