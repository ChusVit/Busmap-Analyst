"""
S10.1b — Automated README Path & Makefile Target Verification (`tests/test_readme_paths.py`).

Verifies that:
1. Every `*.py`, `*.sql`, `*.yaml` (and `results/**/*.json`) file path referenced in `README.md`
   actually exists in the repository (catches hallucinated or renamed script names).
2. Every `make <target>` command referenced in `README.md` corresponds to a real target
   defined in `Makefile`.
"""
from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
README_PATH = REPO_ROOT / "README.md"
MAKEFILE_PATH = REPO_ROOT / "Makefile"


def _extract_make_targets_from_makefile() -> set[str]:
    text = MAKEFILE_PATH.read_text(encoding="utf-8")
    targets: set[str] = set()
    for line in text.splitlines():
        m = re.match(r"^([A-Za-z0-9_.-]+)\s*:", line)
        if m and not m.group(1).startswith("."):
            targets.add(m.group(1))
    return targets


def _resolve_repo_path(tok: str) -> Path | None:
    """Resolve either an explicit repo-relative path or a bare script filename in pipelines/."""
    p = REPO_ROOT / tok
    if p.exists():
        return p
    # If README mentions a bare filename inside an architecture diagram (e.g., 00_stage_raw.py),
    # verify it exists in pipelines/batch/, pipelines/streaming/, or scripts/.
    if "/" not in tok:
        for sub in ("pipelines/batch", "pipelines/streaming", "scripts", "config"):
            cand = REPO_ROOT / sub / tok
            if cand.exists():
                return cand
    return None


def test_readme_referenced_files_exist() -> None:
    text = README_PATH.read_text(encoding="utf-8")
    # Match explicit paths or filenames ending in .py, .sql, .yaml, or results/...json
    pattern = re.compile(
        r"(?<![A-Za-z0-9_./-])([A-Za-z0-9_./-]+\.(?:py|sql|yaml)|results/[A-Za-z0-9_./-]+\.json)(?![A-Za-z0-9_./-])"
    )
    found = sorted(set(pattern.findall(text)))
    assert found, "Expected README.md to reference at least one .py/.sql/.yaml file"

    missing = []
    for tok in found:
        if "*" in tok:
            continue
        if _resolve_repo_path(tok) is None:
            missing.append(tok)

    assert not missing, f"README.md references non-existent file(s): {missing}"


def test_readme_make_targets_exist() -> None:
    text = README_PATH.read_text(encoding="utf-8")
    valid_targets = _extract_make_targets_from_makefile()
    assert valid_targets, "No targets parsed from Makefile"

    # Match `make <target>` (excluding flags like `make -C ...`)
    mentioned = sorted(set(re.findall(r"\bmake\s+([a-z][a-z0-9_-]*)\b", text)))
    assert mentioned, "Expected README.md to mention at least one `make <target>` command"

    unknown = [t for t in mentioned if t not in valid_targets]
    assert not unknown, f"README.md references unknown Makefile target(s): {unknown} (valid: {sorted(valid_targets)})"
