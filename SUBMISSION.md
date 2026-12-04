# CO5135 Big Data — Submission Checklist (S10.3)

> *(Sinh tự động bởi `scripts/build_submission.py` tại commit `8e46aa8`. Tag `v1.0-final` **CHƯA** được tạo cho tới khi nhóm hoàn tất các mục bên dưới.)*

---

## 1. Checklist Gói Nộp (D1–D6 theo PLAN.md S10.3)

| Mã | Hạng mục | Trạng thái | Đường dẫn file | Thông tin nhóm cần điền |
|---|---|---|---|---|
| **D1** | Báo cáo Mini-project (`CO5135_MiniProject_Final_<Nhom>.pdf`) | [ ] Bản nháp sẵn sàng (chờ điền placeholder & đổi tên nộp) | `report/final_report.pdf` (17 pages, 3.41 MB) | Tên nhóm `<Nhom>`, GVHD, ngôn ngữ, phân công, thay đổi so với Milestone 1 |
| **D2** | Source code (GitHub tag `v1.0-final` + file `.zip`) | [ ] Chờ tạo tag sau khi chốt D1/D3 | `dist/hcmc-traffic-platform-<sha>.zip` (sinh bằng `make dist`) | Link GitHub: `<NHÓM ĐIỀN LINK GITHUB>` |
| **D3** | Slides Mini-project (PDF) | [ ] Bản nháp sẵn sàng (chờ điền placeholder) | `report/slides.pdf` (13 pages, 2.43 MB) | GVHD, tên & MSSV thành viên, ngôn ngữ |
| **D4** | Video Mini-project (YouTube unlisted / Drive anyone-with-link) | [ ] Chờ nhóm quay & kiểm ẩn danh | Kịch bản: `report/video_script.md` | Link video: `<NHÓM ĐIỀN LINK>` · Người trình bày: `<NHÓM ĐIỀN TÊN>` · Đã test ẩn danh: `[ ]` |
| **D5** | Slides & Tài liệu Seminar (Track S — Spatial Indexing: Geohash/S2/H3 + Sedona) | [ ] Bản nháp sẵn sàng (chờ điền placeholder) | `seminar/slides.pdf` (15 pages, 1.55 MB) · `seminar/document.pdf` (9 pages, 1.81 MB) | GVHD, tên & MSSV thành viên, ngôn ngữ (điền qua `team.yaml`) |
| **D6** | Video Seminar (Track S — riêng với D4) | [ ] Chờ nhóm quay & kiểm ẩn danh | Kịch bản: `seminar/video_script.md` | Link video: `<NHÓM ĐIỀN LINK>` · Người trình bày: `<NHÓM ĐIỀN TÊN>` · Đã test ẩn danh: `[ ]` |

### Kiểm tra trước giờ nộp
- [ ] Điền đầy đủ `team.yaml` (từ `team.example.yaml`) và chạy `.venv/bin/python scripts/finalize_placeholders.py --team team.yaml`
- [ ] Chạy `make test` (PASS), `make audit` (PASS, 0 `-dirty`), và `.venv/bin/python scripts/independent_number_check.py` (0 unmatched)
- [ ] Đổi tên `report/final_report.pdf` → `CO5135_MiniProject_Final_<Nhom>.pdf`
- [ ] Kiểm tra mở link D4 và D6 trong cửa sổ ẩn danh (incognito)
- [ ] Tạo tag `v1.0-final` trên commit sạch cuối cùng và chạy `make dist` để xuất file `.zip` D2
- [ ] **Hạn chính thức: 12/12/2026 00:00 (LMS); mốc nộp dự phòng của nhóm: 22:00 11/12** — chụp màn hình xác nhận nộp

---

## 2. Thứ tự chốt (Quy trình trước khi nộp)

1. **Điền `team.yaml`** (`cp team.example.yaml team.yaml` — file `team.yaml` đã được thêm vào `.gitignore`, tuyệt đối không commit vì chứa MSSV).
2. **Chạy `scripts/finalize_placeholders.py`** (`.venv/bin/python scripts/finalize_placeholders.py --team team.yaml`) để điền placeholder vào `report/`, `seminar/`, `README.md`, xuất lại toàn bộ PDF và chạy các bộ kiểm số.
   - **Cảnh báo:** Sau `finalize_placeholders.py` **KHÔNG** chạy `seminar/build_seminar.py` (không có cờ) vì sẽ sinh lại `seminar/*.md` kèm placeholder; chỉ dùng `seminar/build_seminar.py --export-pdfs-only` nếu cần xuất lại PDF seminar.
3. **Đọc soát toàn bộ** `report/final_report.pdf`, `report/slides.pdf`, `seminar/slides.pdf`, `seminar/document.pdf`, `README.md`, và test mở link video D4/D6 trong cửa sổ ẩn danh.
4. **Chạy `make dist`** để tạo file `dist/hcmc-traffic-platform-<sha>.zip` sạch (assert 0 file cấm).
5. **Tạo tag `v1.0-final`** trên commit sạch cuối cùng (`git tag -a v1.0-final -m "CO5135 final submission"`).
6. **Push** nhánh `main` và chỉ tag `v1.0-final` lên GitHub (`git push origin main v1.0-final`; KHÔNG dùng `--tags` để tránh đẩy tag cũ `prototype-sim-v0`).
7. **Nộp LMS** đủ D1–D6 (hạn chính thức: **12/12/2026 00:00**; mốc dự phòng của nhóm: **22:00 11/12**) và lưu ảnh chụp xác nhận nộp.

---

## 3. Danh sách Placeholder Còn Sót (Quét Tự Động)

Tổng cộng còn **36** placeholder cần nhóm điền trước khi xuất bản nộp cuối:

| File | Dòng | Placeholder |
|---|---|---|
| `report/final_report.md` | 4 | `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]` |
| `report/final_report.md` | 5 | `[NGÔN NGỮ — CẦN NHÓM CHỐT: Tiếng Việt hoặc Tiếng Anh]` |
| `report/final_report.md` | 6 | `[PHÂN CÔNG — CẦN NHÓM BỔ SUNG]` |
| `report/final_report.md` | 46 | `[CẦN NHÓM BỔ SUNG — nếu nhóm muốn thêm tài liệu nghiên cứu giao thông/xe buýt cụ thể tại TP.HCM hoặc Việt Nam có DOI/URL xác thực]` |
| `report/final_report.md` | 350 | `[MILESTONE 1 — CẦN NHÓM BỔ SUNG DỰA TRÊN BÁO CÁO MILESTONE 1 CỦA NHÓM]` |
| `report/final_report.md` | 353 | `[PHÂN CÔNG — CẦN NHÓM BỔ SUNG TÊN, MSSV, VAI TRÒ VÀ TỶ LỆ ĐÓNG GÓP]` |
| `report/slides.md` | 6 | `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]` |
| `report/slides.md` | 7 | `[PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]` |
| `report/slides.md` | 8 | `[NGÔN NGỮ]` |
| `report/video_script.md` | 9 | `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]` |
| `report/video_script.md` | 10 | `[PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]` |
| `report/video_script.md` | 11 | `[NGÔN NGỮ]` |
| `seminar/slides.md` | 6 | `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]` |
| `seminar/slides.md` | 7 | `[PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]` |
| `seminar/document.md` | 4 | `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]` |
| `seminar/document.md` | 5 | `[NGÔN NGỮ — CẦN NHÓM CHỐT: Tiếng Việt hoặc Tiếng Anh]` |
| `seminar/document.md` | 6 | `[PHÂN CÔNG — CẦN NHÓM BỔ SUNG]` |
| `seminar/video_script.md` | 4 | `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]` |
| `seminar/video_script.md` | 5 | `[PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]` |
| `seminar/video_script.md` | 9 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 12 | `[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]` |
| `seminar/video_script.md` | 13 | `[PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]` |
| `seminar/video_script.md` | 19 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 29 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 39 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 49 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 59 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 69 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 79 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 85 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 96 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 106 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 114 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 123 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 132 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |
| `seminar/video_script.md` | 142 | `[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]` |

---

## 4. Hướng dẫn Hoàn tất Placeholder Tự Động

```bash
# 1. Sao chép file mẫu và điền thông tin thật của nhóm
cp team.example.yaml team.yaml

# 2. (Tùy chọn) Chạy thử dry-run không ghi đè file trong repo
.venv/bin/python scripts/finalize_placeholders.py --team team.yaml --dry-run

# 3. Áp dụng vào report/slides/video_script/README, xuất lại PDF và chạy bộ kiểm số
.venv/bin/python scripts/finalize_placeholders.py --team team.yaml

# 4. Cập nhật lại SUBMISSION.md và đóng gói file zip sạch
.venv/bin/python scripts/build_submission.py
make dist
```
