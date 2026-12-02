"""
Real Analytical Results & Config Loader (Zero Hardcoded Analytical Numbers).
Reads verified artifacts from `results/` and parameters from `config/project.yaml`.
Every returned payload includes `_meta.source` with file, git_sha, and config_hash.
"""
from __future__ import annotations

import csv
import hashlib
import json
import subprocess
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from app.core.config import CONFIG_YAML_PATH, REPO_ROOT, RESULTS_DIR


class ResultNotGeneratedError(FileNotFoundError):
    """Raised when a requested analytical result has not been produced yet."""


@lru_cache(maxsize=1)
def get_project_config() -> Dict[str, Any]:
    with CONFIG_YAML_PATH.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


@lru_cache(maxsize=1)
def get_config_hash() -> str:
    raw = CONFIG_YAML_PATH.read_bytes()
    return hashlib.sha256(raw).hexdigest()[:12]


@lru_cache(maxsize=1)
def get_git_sha() -> str:
    try:
        out = subprocess.check_output(
            ["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        return out or "unknown"
    except Exception:
        return "unknown"


def make_source_meta(
    file_ref: str,
    git_sha: Optional[str] = None,
    config_hash: Optional[str] = None,
) -> Dict[str, str]:
    return {
        "file": file_ref,
        "git_sha": git_sha or get_git_sha(),
        "config_hash": config_hash or get_config_hash(),
    }


def _coerce_cell(val: str) -> Any:
    if val is None or val == "":
        return None
    low = val.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    try:
        if "." in val or "e" in low:
            return float(val)
        return int(val)
    except ValueError:
        return val


@lru_cache(maxsize=1)
def get_cell_names_map() -> Dict[str, Dict[str, Any]]:
    path = RESULTS_DIR / "cell_names.csv"
    if not path.exists():
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    with path.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            cid = str(row.get("cell_id") or "").strip()
            if cid:
                out[cid] = {
                    "road": row.get("road") or "",
                    "ward": row.get("ward") or "",
                    "district": row.get("district") or "",
                    "display_name": row.get("display_name") or "",
                }
    return out


@lru_cache(maxsize=1)
def get_cell_ff_source_map() -> Dict[str, str]:
    path = RESULTS_DIR / "rq1" / "congestion_by_cell.csv"
    if not path.exists():
        return {}
    out: Dict[str, str] = {}
    with path.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            cid = str(row.get("cell_id") or "").strip()
            if cid and row.get("ff_source"):
                out[cid] = str(row["ff_source"])
    return out


def load_result_json(relative_path: str) -> Dict[str, Any]:
    target = RESULTS_DIR / relative_path
    if not target.exists():
        raise ResultNotGeneratedError(
            f"results not generated yet: missing results/{relative_path}"
        )
    payload = json.loads(target.read_text(encoding="utf-8"))
    meta = payload.setdefault("_meta", {})
    meta["source"] = make_source_meta(
        file_ref=f"results/{relative_path}",
        git_sha=meta.get("git_sha"),
        config_hash=meta.get("config_hash"),
    )
    return payload


def load_result_csv(
    relative_path: str,
    limit: Optional[int] = None,
    enrich_names: bool = True,
    enrich_ff_source: bool = False,
) -> Dict[str, Any]:
    target = RESULTS_DIR / relative_path
    if not target.exists():
        raise ResultNotGeneratedError(
            f"results not generated yet: missing results/{relative_path}"
        )
    names = get_cell_names_map() if enrich_names else {}
    ff_src = get_cell_ff_source_map() if enrich_ff_source else {}
    rows: List[Dict[str, Any]] = []
    with target.open("r", encoding="utf-8") as fh:
        for idx, raw in enumerate(csv.DictReader(fh)):
            if limit is not None and idx >= limit:
                break
            parsed = {k: _coerce_cell(v) for k, v in raw.items()}
            cid = str(parsed.get("cell_id") or "")
            if cid and enrich_names and cid in names:
                info = names[cid]
                parsed.setdefault("road", info["road"])
                parsed.setdefault("ward", info["ward"])
                parsed.setdefault("district", info["district"])
                parsed.setdefault("cell_label", _format_label(info))
            if cid and enrich_ff_source and "ff_source" not in parsed:
                parsed["ff_source"] = ff_src.get(cid)
            rows.append(parsed)
    return {
        "_meta": {
            "source": make_source_meta(file_ref=f"results/{relative_path}"),
            "row_count": len(rows),
        },
        "rows": rows,
    }


def _format_label(info: Dict[str, Any]) -> str:
    parts = [p for p in (info.get("road"), info.get("ward"), info.get("district")) if p]
    return ", ".join(parts) if parts else str(info.get("display_name") or "")
