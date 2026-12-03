"""
S10.3 — Submission Checklist & Placeholder Scanner (`scripts/build_submission.py`).

Generates `SUBMISSION.md` with:
  - Deliverables checklist D1-D6 matching PLAN.md S10.3 (status, file paths,
    and team fields for video links, GitHub URL, presenter names)
  - Automated scan of all remaining placeholders across report/, README.md, docs/
  - Exact instructions for running `scripts/finalize_placeholders.py` and `make dist`.

Usage:
    .venv/bin/python scripts/build_submission.py
"""
from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import List, Tuple

REPO_ROOT = Path(__file__).resolve().parents[1]

PLACEHOLDER_REGEX = re.compile(
    r"\[[^]]*(?:CẦN NHÓM|NGÔN NGỮ|PHÂN CÔNG|MILESTONE|XÁC NHẬN)[^]]*\]"
)

SCAN_TARGETS = [
    "report/final_report.md",
    "report/slides.md",
    "report/video_script.md",
    "seminar/slides.md",
    "seminar/document.md",
    "seminar/video_script.md",
    "README.md",
    "docs/ARCHITECTURE.md",
]


def _pdf_pages(path: Path) -> str:
    if not path.exists():
        return "missing"
    raw = path.read_bytes()
    n = len(re.findall(rb"/Type\s*/Page\b", raw))
    mb = path.stat().st_size / (1024 * 1024)
    return f"{n} pages, {mb:.2f} MB"


def scan_placeholders() -> List[Tuple[str, int, str]]:
    hits: List[Tuple[str, int, str]] = []
    for rel in SCAN_TARGETS:
        p = REPO_ROOT / rel
        if not p.exists():
            continue
        for idx, line in enumerate(p.read_text(encoding="utf-8").splitlines(), start=1):
            for m in PLACEHOLDER_REGEX.finditer(line):
                hits.append((rel, idx, m.group(0)))
    return hits


def main() -> None:
    sha = subprocess.check_output(
        ["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"],
        text=True,
    ).strip()

    report_pdf = REPO_ROOT / "report" / "final_report.pdf"
    slides_pdf = REPO_ROOT / "report" / "slides.pdf"
    sem_slides_pdf = REPO_ROOT / "seminar" / "slides.pdf"
    sem_doc_pdf = REPO_ROOT / "seminar" / "document.pdf"
    hits = scan_placeholders()

    if hits:
        ph_rows = "\n".join(
            f"| `{rel}` | {lineno} | `{tok}` |" for rel, lineno, tok in hits
        )
        ph_section = (
            f"Tổng cộng còn **{len(hits)}** placeholder cần nhóm điền trước khi xuất bản nộp cuối:\n\n"
            "| File | Dòng | Placeholder |\n"
            "|---|---|---|\n"
            f"{ph_rows}\n"
        )
    else:
        ph_section = "**0 placeholder còn sót** — toàn bộ thông tin nhóm đã được điền đầy đủ.\n"

    d1_status = "Bản nháp sẵn sàng (chờ điền placeholder & đổi tên nộp)" if hits else "Sẵn sàng nộp"
    d3_status = "Bản nháp sẵn sàng (chờ điền placeholder)" if hits else "Sẵn sàng nộp"

    content = f"""# CO5135 Big Data — Submission Checklist (S10.3)

> *(Sinh tự động bởi `scripts/build_submission.py` tại commit `{sha}`. Tag `v1.0-final` **CHƯA** được tạo cho tới khi nhóm hoàn tất các mục bên dưới.)*

---

## 1. Checklist Gói Nộp (D1–D6 theo PLAN.md S10.3)

| Mã | Hạng mục | Trạng thái | Đường dẫn file | Thông tin nhóm cần điền |
|---|---|---|---|---|
| **D1** | Báo cáo Mini-project (`CO5135_MiniProject_Final_<Nhom>.pdf`) | [ ] {d1_status} | `report/final_report.pdf` ({_pdf_pages(report_pdf)}) | Tên nhóm `<Nhom>`, GVHD, ngôn ngữ, phân công, thay đổi so với Milestone 1 |
| **D2** | Source code (GitHub tag `v1.0-final` + file `.zip`) | [ ] Chờ tạo tag sau khi chốt D1/D3 | `dist/hcmc-traffic-platform-<sha>.zip` (sinh bằng `make dist`) | Link GitHub: `<NHÓM ĐIỀN LINK GITHUB>` |
| **D3** | Slides Mini-project (PDF) | [ ] {d3_status} | `report/slides.pdf` ({_pdf_pages(slides_pdf)}) | GVHD, tên & MSSV thành viên, ngôn ngữ |
| **D4** | Video Mini-project (YouTube unlisted / Drive anyone-with-link) | [ ] Chờ nhóm quay & kiểm ẩn danh | Kịch bản: `report/video_script.md` | Link video: `<NHÓM ĐIỀN LINK>` · Người trình bày: `<NHÓM ĐIỀN TÊN>` · Đã test ẩn danh: `[ ]` |
| **D5** | Slides & Tài liệu Seminar (Track S — Spatial Indexing: Geohash/S2/H3 + Sedona) | [ ] {d3_status} | `seminar/slides.pdf` ({_pdf_pages(sem_slides_pdf)}) · `seminar/document.pdf` ({_pdf_pages(sem_doc_pdf)}) | GVHD, tên & MSSV thành viên, ngôn ngữ (điền qua `team.yaml`) |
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

{ph_section}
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
"""

    out_path = REPO_ROOT / "SUBMISSION.md"
    out_path.write_text(content, encoding="utf-8")
    print(f"[S10.3] Wrote {out_path} ({len(content):,} bytes, placeholders_found={len(hits)})")


if __name__ == "__main__":
    main()
