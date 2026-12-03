"""
S10.3 — Clean Submission Archive Builder (`scripts/build_dist.py`).

Uses `git archive` from HEAD to build `dist/hcmc-traffic-platform-<sha>.zip`
containing ONLY tracked files (no data/, .env, .venv, node_modules, or .db).
Prints file count, archive size, and asserts zero forbidden paths inside the zip.

Usage:
    .venv/bin/python scripts/build_dist.py
"""
from __future__ import annotations

import re
import subprocess
import sys
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DIST_DIR = REPO_ROOT / "dist"

FORBIDDEN_PATTERNS = [
    re.compile(r"(^|/)data/raw(/|$)"),
    re.compile(r"(^|/)data/lake(/|$)"),
    re.compile(r"(^|/)\.env(\.local)?$"),
    re.compile(r"(^|/)team\.yaml$"),
    re.compile(r"(^|/)\.venv(/|$)"),
    re.compile(r"(^|/)node_modules(/|$)"),
    re.compile(r"\.(db|sqlite|sqlite3)$", re.IGNORECASE),
    re.compile(r"(^|/)dist(/|$)"),
]


def main() -> None:
    sha = subprocess.check_output(
        ["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"],
        text=True,
    ).strip()

    DIST_DIR.mkdir(parents=True, exist_ok=True)
    zip_path = DIST_DIR / f"hcmc-traffic-platform-{sha}.zip"

    subprocess.run(
        [
            "git",
            "-C",
            str(REPO_ROOT),
            "archive",
            "--format=zip",
            "--prefix=hcmc-traffic-platform/",
            "-o",
            str(zip_path),
            "HEAD",
        ],
        check=True,
    )

    with zipfile.ZipFile(zip_path, "r") as zf:
        infos = [i for i in zf.infolist() if not i.is_dir()]
        violations = []
        for info in infos:
            for pat in FORBIDDEN_PATTERNS:
                if pat.search(info.filename):
                    violations.append(info.filename)
                    break

        total_uncompressed = sum(i.file_size for i in infos)
        zip_size = zip_path.stat().st_size

        print(f"=== S10.3 DIST ARCHIVE: {zip_path.relative_to(REPO_ROOT)} ===")
        print(f"HEAD commit        : {sha}")
        print(f"Tracked files      : {len(infos)}")
        print(f"Uncompressed size  : {total_uncompressed / (1024 * 1024):.2f} MB ({total_uncompressed:,} bytes)")
        print(f"Archive size (.zip): {zip_size / (1024 * 1024):.2f} MB ({zip_size:,} bytes)")
        print("\nTop-level / file listing:")
        for info in sorted(infos, key=lambda x: x.filename):
            print(f"  {info.file_size:>10,}  {info.filename}")

        if violations:
            print(f"\n[FAIL] Forbidden paths found in archive: {violations}")
            sys.exit(1)

    print("\n[PASS] Zero forbidden paths (data/raw, data/lake, .env, .venv, node_modules, .db, dist).")


if __name__ == "__main__":
    main()
