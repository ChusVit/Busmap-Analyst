"""
S10.3 — Team Placeholder Finalizer (`scripts/finalize_placeholders.py`).

Reads a team-provided YAML file (see `team.example.yaml`), fills all remaining
group placeholders across:
  - `report/final_report.md`
  - `report/slides.md`
  - `report/video_script.md`
  - `README.md` (Supervisor & Team lines)
then re-exports `report/final_report.pdf` and `report/slides.pdf` via headless Chrome
and re-runs `independent_number_check.py`, `verify_report_numbers.py`, and `audit_results.py`.

Usage:
    .venv/bin/python scripts/finalize_placeholders.py --team team.yaml [--dry-run] [--allow-example]
"""
from __future__ import annotations

import argparse
import base64
import html
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.build_final_report import _md_to_html
from scripts.build_submission import PLACEHOLDER_REGEX

CHROME_BIN = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"


def _validate_team(data: Dict[str, Any], allow_example: bool) -> None:
    required = ("advisor", "language", "members", "milestone1_changes")
    for k in required:
        if not data.get(k):
            raise ValueError(f"Missing required key `{k}` in team YAML.")

    if not isinstance(data["members"], list) or len(data["members"]) == 0:
        raise ValueError("`members` must be a non-empty list.")

    if not allow_example:
        raw_dump = yaml.safe_dump(data, allow_unicode=True)
        if re.search(r"<[^>\n]+>", raw_dump):
            raise ValueError(
                "Detected unedited `<...>` placeholder values in team YAML. "
                "Fill in real team details first (or pass `--allow-example` for dry-run testing)."
            )


def _format_members_inline(members: List[Dict[str, Any]]) -> str:
    parts = []
    for m in members:
        name = str(m.get("name", "")).strip()
        sid = str(m.get("student_id", "")).strip()
        parts.append(f"{name} ({sid})" if sid else name)
    return " · ".join(parts)


def _format_members_table(members: List[Dict[str, Any]]) -> str:
    lines = [
        "| Họ và tên | MSSV | Vai trò phụ trách | Đóng góp (%) |",
        "|---|---|---|---:|",
    ]
    for m in members:
        lines.append(
            f"| {m.get('name', '')} | {m.get('student_id', '')} | {m.get('role', '')} | {m.get('contribution_pct', '')}% |"
        )
    return "\n".join(lines)


def _format_milestone1_section(data: Dict[str, Any]) -> str:
    lines: List[str] = []
    doc_path = str(data.get("milestone1_doc_path") or "").strip()
    if doc_path:
        lines.append(f"- **Tài liệu Milestone 1 tham chiếu:** `{doc_path}`")
    for item in data.get("milestone1_changes") or []:
        lines.append(f"- {str(item).strip()}")
    return "\n".join(lines)


def _apply_replacements(
    text: str,
    advisor: str,
    language: str,
    members_inline: str,
    members_table: str,
    milestone1_block: str,
    extra_refs: List[str],
) -> str:
    replacements = [
        ("`[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]`", advisor),
        ("[GIẢNG VIÊN HƯỚNG DẪN — CHỜ NHÓM XÁC NHẬN]", advisor),
        ("`[NGÔN NGỮ — CẦN NHÓM CHỐT: Tiếng Việt hoặc Tiếng Anh]`", language),
        ("[NGÔN NGỮ]", language),
        ("`[PHÂN CÔNG — CẦN NHÓM BỔ SUNG]`", members_inline),
        ("`[PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]`", members_inline),
        ("[PHÂN CÔNG — TÊN & MSSV THÀNH VIÊN]", members_inline),
        ("`[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]`", members_inline),
        ("[PHÂN CÔNG — NGƯỜI TRÌNH BÀY]", members_inline),
        ("`[PHÂN CÔNG — CẦN NHÓM BỔ SUNG TÊN, MSSV, VAI TRÒ VÀ TỶ LỆ ĐÓNG GÓP]`", members_table),
        ("`[MILESTONE 1 — CẦN NHÓM BỔ SUNG DỰA TRÊN BÁO CÁO MILESTONE 1 CỦA NHÓM]`", milestone1_block),
    ]
    out = text
    for old, new in replacements:
        out = out.replace(old, new)

    ref_placeholder = (
        "5. `[CẦN NHÓM BỔ SUNG — nếu nhóm muốn thêm tài liệu nghiên cứu giao thông/xe buýt cụ thể tại TP.HCM hoặc Việt Nam có DOI/URL xác thực]`."
    )
    if ref_placeholder in out:
        if extra_refs:
            ref_lines = "\n".join(f"{5 + i}. {r}" for i, r in enumerate(extra_refs))
            out = out.replace(ref_placeholder, ref_lines)
        else:
            out = out.replace("\n" + ref_placeholder, "").replace(ref_placeholder, "")

    return out


def _update_readme_team(text: str, advisor: str, members_inline: str) -> str:
    out = re.sub(
        r"^(> \*\*Supervisor:\*\* ).*$",
        rf"\g<1>{advisor}  ",
        text,
        flags=re.MULTILINE,
    )
    out = re.sub(
        r"^(> \*\*Team:\*\* ).*$",
        rf"\g<1>{members_inline}  ",
        out,
        flags=re.MULTILINE,
    )
    return out


def _slides_md_to_html(md_text: str, assets_dir: Path) -> str:
    blocks = [b.strip() for b in md_text.split("\n---\n") if b.strip()]
    slide_divs: List[str] = []
    for idx, block in enumerate(blocks, start=1):
        lines = [ln for ln in block.splitlines() if ln.strip()]
        if lines and lines[0].startswith("# "):
            lines = lines[1:]
        title = ""
        subtitle = ""
        bullets: List[str] = []
        img_rel = None
        source = ""
        for ln in lines:
            if ln.startswith("## "):
                title = ln[3:].strip()
            elif ln.startswith("*") and ln.endswith("*") and not subtitle:
                subtitle = ln.strip("*")
            elif ln.startswith("- "):
                bullets.append(ln[2:].strip())
            elif ln.startswith("!["):
                m = re.search(r"\(([^)]+)\)", ln)
                if m:
                    img_rel = m.group(1)
            elif ln.startswith("> Nguồn:"):
                source = ln.replace("> Nguồn:", "").strip()

        bullets_html = "".join(f"<li>{html.escape(b)}</li>" for b in bullets)
        if img_rel:
            img_path = (assets_dir.parent / img_rel).resolve()
            b64 = base64.b64encode(img_path.read_bytes()).decode("ascii") if img_path.exists() else ""
            body = (
                f'<div class="two-col"><ul class="bullets">{bullets_html}</ul>'
                f'<div class="img-box"><img src="data:image/png;base64,{b64}" /></div></div>'
            )
        else:
            body = f'<ul class="bullets full">{bullets_html}</ul>'

        slide_divs.append(
            f'<section class="slide"><div class="hdr"><div class="title">{html.escape(title)}</div>'
            f'<div class="sub">{html.escape(subtitle)}</div></div>'
            f'<div class="body">{body}</div>'
            f'<div class="ftr"><span>Nguồn: {html.escape(source)}</span>'
            f'<span>CO5135 Big Data · Slide {idx}/{len(blocks)}</span></div></section>'
        )

    css = """
    @page { size: 1280px 720px; margin: 0; }
    * { box-sizing: border-box; }
    body { margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; color: #0f172a; }
    .slide { width: 1280px; height: 720px; padding: 36px 48px 28px 48px; display: flex; flex-direction: column; justify-content: space-between; page-break-after: always; background: #ffffff; }
    .hdr { border-bottom: 3px solid #0d9488; padding-bottom: 10px; }
    .title { font-size: 28px; font-weight: 800; color: #0f766e; }
    .sub { font-size: 16px; color: #475569; margin-top: 4px; }
    .body { flex: 1; display: flex; align-items: center; padding: 18px 0; }
    .two-col { display: flex; gap: 28px; width: 100%; align-items: center; }
    .bullets { flex: 1; font-size: 18px; line-height: 1.55; margin: 0; padding-left: 22px; }
    .bullets.full { font-size: 21px; line-height: 1.65; max-width: 1120px; }
    .bullets li { margin-bottom: 12px; }
    .img-box { flex: 1.15; text-align: center; }
    .img-box img { max-width: 100%; max-height: 490px; border: 1px solid #cbd5e1; border-radius: 8px; }
    .ftr { border-top: 1px solid #cbd5e1; padding-top: 8px; font-size: 12.5px; color: #64748b; display: flex; justify-content: space-between; }
    """
    return f"<!doctype html><html lang='vi'><head><meta charset='utf-8'><style>{css}</style></head><body>{''.join(slide_divs)}</body></html>"


def _export_pdf(html_text: str, html_path: Path, pdf_path: Path) -> None:
    html_path.write_text(html_text, encoding="utf-8")
    if not Path(CHROME_BIN).exists():
        print(f"[WARN] Chrome not found at {CHROME_BIN}; skipping PDF export for {pdf_path.name}")
        return
    subprocess.run(
        [
            CHROME_BIN,
            "--headless=new",
            "--disable-gpu",
            "--no-pdf-header-footer",
            f"--print-to-pdf={pdf_path}",
            f"file://{html_path}",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    print(f"[S10.3] Exported {pdf_path} ({pdf_path.stat().st_size:,} bytes)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Fill team placeholders, re-export PDFs, and verify numbers (S10.3).")
    parser.add_argument("--team", required=True, help="Path to team.yaml (see team.example.yaml)")
    parser.add_argument("--dry-run", action="store_true", help="Write outputs to /tmp/s103_finalize_dryrun without modifying repo")
    parser.add_argument("--allow-example", action="store_true", help="Allow <...> example values (for dry-run testing)")
    args = parser.parse_args()

    team_path = Path(args.team).resolve()
    if not team_path.exists():
        raise FileNotFoundError(f"Team YAML not found: {team_path}")

    team = yaml.safe_load(team_path.read_text(encoding="utf-8"))
    _validate_team(team, allow_example=args.allow_example)

    advisor = str(team["advisor"]).strip()
    language = str(team["language"]).strip()
    members = list(team["members"])
    members_inline = _format_members_inline(members)
    members_table = _format_members_table(members)
    milestone1_block = _format_milestone1_section(team)
    extra_refs = [str(r).strip() for r in (team.get("extra_references") or []) if str(r).strip()]

    target_root = Path("/tmp/s103_finalize_dryrun") if args.dry_run else REPO_ROOT
    if args.dry_run:
        if target_root.exists():
            shutil.rmtree(target_root)
        (target_root / "report").mkdir(parents=True, exist_ok=True)
        shutil.copytree(REPO_ROOT / "report" / "assets", target_root / "report" / "assets")
        if (REPO_ROOT / "seminar" / "figures").exists():
            shutil.copytree(REPO_ROOT / "seminar" / "figures", target_root / "seminar" / "figures")

    md_targets = [
        "report/final_report.md",
        "report/slides.md",
        "report/video_script.md",
        "seminar/slides.md",
        "seminar/document.md",
        "seminar/video_script.md",
    ]
    remaining: List[str] = []

    for rel in md_targets:
        src = REPO_ROOT / rel
        dst = target_root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        updated = _apply_replacements(
            src.read_text(encoding="utf-8"),
            advisor=advisor,
            language=language,
            members_inline=members_inline,
            members_table=members_table,
            milestone1_block=milestone1_block,
            extra_refs=extra_refs,
        )
        dst.write_text(updated, encoding="utf-8")
        for idx, line in enumerate(updated.splitlines(), start=1):
            for m in PLACEHOLDER_REGEX.finditer(line):
                remaining.append(f"{rel}:{idx}: {m.group(0)}")
        print(f"[S10.3] Updated {dst} ({len(updated):,} bytes)")

    readme_dst = target_root / "README.md"
    readme_updated = _update_readme_team(
        (REPO_ROOT / "README.md").read_text(encoding="utf-8"),
        advisor=advisor,
        members_inline=members_inline,
    )
    readme_dst.write_text(readme_updated, encoding="utf-8")
    print(f"[S10.3] Updated {readme_dst} ({len(readme_updated):,} bytes)")

    if remaining:
        print(f"[FAIL] Remaining placeholders after replacement: {remaining}")
        sys.exit(1)
    print("[S10.3/SS.2c] Placeholder check: 0 remaining placeholders across report/ and seminar/.")

    if not args.dry_run:
        # Re-export Mini-project final_report.pdf and slides.pdf
        report_html = _md_to_html(
            (REPO_ROOT / "report" / "final_report.md").read_text(encoding="utf-8"),
            REPO_ROOT / "report",
        )
        _export_pdf(report_html, Path("/tmp/co5135_final_report.html"), REPO_ROOT / "report" / "final_report.pdf")

        slides_html = _slides_md_to_html(
            (REPO_ROOT / "report" / "slides.md").read_text(encoding="utf-8"),
            REPO_ROOT / "report" / "assets",
        )
        _export_pdf(slides_html, Path("/tmp/co5135_slides.html"), REPO_ROOT / "report" / "slides.pdf")

        # Re-export Seminar slides.pdf and document.pdf + PDF raw-char gate
        py = sys.executable
        subprocess.run([py, str(REPO_ROOT / "seminar" / "build_seminar.py"), "--export-pdfs-only"], check=True)

        # Re-run verification scripts
        for script_rel in (
            "scripts/independent_number_check.py",
            "scripts/verify_report_numbers.py",
            "scripts/audit_results.py",
            "scripts/build_submission.py",
        ):
            subprocess.run([py, str(REPO_ROOT / script_rel)], check=True)
        print("[S10.3/SS.2c] DONE: Report & Seminar PDFs regenerated and all verification checks PASSED.")
    else:
        print(f"[S10.3] DRY-RUN PASS: outputs verified in {target_root} (repo untouched).")


if __name__ == "__main__":
    main()
