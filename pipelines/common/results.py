"""
Provenance-enforced result writer (`PLAN.md` §5).
Every JSON artifact written to `results/` MUST pass through `write_result()`
so it carries a verifiable `_meta` provenance block.
"""
from __future__ import annotations

import json
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from .config import REPO_ROOT, get_config_hash

VN_TZ = timezone(timedelta(hours=7))


def _git_sha() -> str:
    try:
        sha = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(REPO_ROOT),
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        dirty = subprocess.check_output(
            ["git", "status", "--porcelain"],
            cwd=str(REPO_ROOT),
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        return f"{sha}-dirty" if dirty else sha
    except Exception:
        return "unknown"


def write_result(
    name: str,
    data: Any,
    *,
    script: str,
    input_ref: str,
    date_range: Optional[List[str]] = None,
    filters: str = "",
    rows_in: Optional[int] = None,
    runtime_s: Optional[float] = None,
    subdir: Optional[str] = None,
    git_sha: Optional[str] = None,
) -> Path:
    results_root = REPO_ROOT / "results"
    if subdir:
        results_root = results_root / subdir
    results_root.mkdir(parents=True, exist_ok=True)

    filename = name if name.endswith(".json") else f"{name}.json"
    out_path = results_root / filename

    payload: Dict[str, Any] = {
        "_meta": {
            "script": script,
            "git_sha": git_sha if git_sha is not None else _git_sha(),
            "generated_at": datetime.now(VN_TZ).isoformat(timespec="seconds"),
            "input": input_ref,
            "date_range": date_range,
            "filters": filters,
            "rows_in": rows_in,
            "runtime_s": runtime_s,
            "config_hash": get_config_hash(),
        },
        "data": data,
    }
    out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return out_path
