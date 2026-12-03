"""
SS.2d regression test: verify that after running `scripts/finalize_placeholders.py --dry-run`,
running `seminar/build_seminar.py --export-pdfs-only` on the finalized seminar directory
preserves 0 remaining placeholders in both Markdown files and exported PDFs.
"""
from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

from pypdf import PdfReader

from scripts.build_submission import PLACEHOLDER_REGEX

REPO_ROOT = Path(__file__).resolve().parents[1]
DRYRUN_ROOT = Path("/tmp/s103_finalize_dryrun")


def test_finalize_dryrun_then_export_pdfs_only_keeps_zero_placeholders() -> None:
    try:
        # 1. Run finalize_placeholders.py in --dry-run mode with team.example.yaml
        res_fin = subprocess.run(
            [
                sys.executable,
                str(REPO_ROOT / "scripts" / "finalize_placeholders.py"),
                "--team",
                str(REPO_ROOT / "team.example.yaml"),
                "--dry-run",
                "--allow-example",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res_fin.returncode == 0, f"finalize_placeholders failed:\n{res_fin.stdout}\n{res_fin.stderr}"

        dry_sem = DRYRUN_ROOT / "seminar"
        assert (dry_sem / "slides.md").exists()
        assert (dry_sem / "document.md").exists()
        assert (dry_sem / "video_script.md").exists()

        # 2. Run seminar/build_seminar.py --export-pdfs-only against the dry-run seminar dir
        res_exp = subprocess.run(
            [
                sys.executable,
                str(REPO_ROOT / "seminar" / "build_seminar.py"),
                "--export-pdfs-only",
                "--seminar-dir",
                str(dry_sem),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res_exp.returncode == 0, f"build_seminar --export-pdfs-only failed:\n{res_exp.stdout}\n{res_exp.stderr}"

        # 3. Verify 0 placeholders remain in dry-run seminar Markdown files
        for name in ("slides.md", "document.md", "video_script.md"):
            text = (dry_sem / name).read_text(encoding="utf-8")
            hits = PLACEHOLDER_REGEX.findall(text)
            assert not hits, f"Placeholders reappeared in {name}: {hits}"

        # 4. Verify exported PDFs exist and contain 0 placeholders in extracted text
        for pdf_name in ("slides.pdf", "document.pdf"):
            pdf_path = dry_sem / pdf_name
            assert pdf_path.exists() and pdf_path.stat().st_size > 10_000, f"Missing/tiny {pdf_name}"
            reader = PdfReader(str(pdf_path))
            full_text = "\n".join((p.extract_text() or "") for p in reader.pages)
            hits = PLACEHOLDER_REGEX.findall(full_text)
            assert not hits, f"Placeholders found in exported {pdf_name}: {hits}"
    finally:
        if DRYRUN_ROOT.exists():
            shutil.rmtree(DRYRUN_ROOT)
