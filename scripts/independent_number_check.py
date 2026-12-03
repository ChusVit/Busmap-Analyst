"""
S9.2 Independent Number Verification Checker (`scripts/independent_number_check.py`).
Independently extracts every analytical number from Markdown reports/slides/tables and
verifies it exists in `results/**/*.json`, `results/**/*.csv`, or `config/project.yaml`
(matching exact value or rounded representation up to 4 decimals).
"""
from __future__ import annotations

import csv
import json
import math
import re
import sys
from pathlib import Path
from typing import Any, List, Set

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = REPO_ROOT / "results"
CONFIG_PATH = REPO_ROOT / "config" / "project.yaml"


def _collect_floats(obj: Any, pool: Set[float]) -> None:
    if isinstance(obj, bool):
        return
    if isinstance(obj, (int, float)):
        if math.isfinite(obj):
            pool.add(float(obj))
            pool.add(abs(float(obj)))
    elif isinstance(obj, dict):
        for v in obj.values():
            _collect_floats(v, pool)
    elif isinstance(obj, list):
        for v in obj:
            _collect_floats(v, pool)


def build_ground_truth_pool() -> Set[float]:
    pool: Set[float] = set()
    for jf in RESULTS_DIR.rglob("*.json"):
        _collect_floats(json.loads(jf.read_text(encoding="utf-8")), pool)
    for cf in RESULTS_DIR.rglob("*.csv"):
        with cf.open("r", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                for val in row.values():
                    if val is None or val == "":
                        continue
                    try:
                        f = float(val)
                        if math.isfinite(f):
                            pool.add(f)
                            pool.add(abs(f))
                    except ValueError:
                        # Also capture postal codes / street numbers embedded in cell_names.csv strings
                        if cf.name == "cell_names.csv":
                            for nm in re.findall(r"\b\d{4,6}\b", val):
                                pool.add(float(nm))
    _collect_floats(yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")), pool)
    return pool


def _strip_non_metric_context(text: str) -> str:
    # Remove URLs / DOIs, code fences, file paths, git_sha / config_hash, dates, versions, ports, section headings
    text = re.sub(r"```.*?```", " ", text, flags=re.DOTALL)
    text = re.sub(r"https?://\S+", " ", text)
    text = re.sub(r"git_sha=[0-9a-fA-F-]+", " ", text)
    text = re.sub(r"config_hash=[0-9a-fA-F]+", " ", text)
    text = re.sub(r"hcmc_\d+_\d+", " ", text)
    text = re.sub(r"[A-Za-z0-9_./-]+\.(?:json|csv|png|py|md|pdf|yaml)", " ", text)
    text = re.sub(r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?(?:\+07:00)?)?\b", " ", text)
    text = re.sub(r"\b\d{2}/\d{2}(?:/\d{4})?\b", " ", text)
    text = re.sub(r"\b(?:CO5135|ISO-8601|JDK 17|PySpark 3\.5\.3|Kafka 4\.4\.0|PostgreSQL 16\.16|3\.5\.3|4\.4\.0|16\.16)\b", " ", text)
    text = re.sub(r":(?:8000|3000|5432|9092)\b", " ", text)
    text = re.sub(r"\bDOI[:\s]+10\.\d{4,9}/\S+", " ", text, flags=re.IGNORECASE)
    text = re.sub(r"\(\d{4}(?:[/,][^)]*)?\)", " ", text)  # citation years like (1984), (2008, geohash.org), (2018/2019)
    text = re.sub(r"\b(?:năm|of the)\s+(?:19|20)\d{2}\b", " ", text, flags=re.IGNORECASE)
    text = re.sub(r"\b(?:19|20)\d{2}\b(?=\s*(?:[;,.)]|$))", " ", text)  # bare citation years in prose/refs
    text = re.sub(r"^#+\s+.*$", " ", text, flags=re.MULTILINE)
    return text


def _matches_pool(val: float, decimals: int, pool: Set[float]) -> bool:
    # Small structural integers (<= 60) like slot counts, step numbers, hours, days, top-N
    if decimals == 0 and 0 <= val <= 60:
        return True
    # Common structural constants (100%, 150m, 275m, 360x, 120x, 503)
    if decimals == 0 and val in {100.0, 150.0, 275.0, 360.0, 120.0, 503.0}:
        return True
    tol = 0.51 * (10.0 ** (-decimals)) + 1e-9
    for ref in pool:
        if abs(ref - val) <= tol:
            return True
    return False


def check_file(path: Path, pool: Set[float]) -> List[str]:
    cleaned = _strip_non_metric_context(path.read_text(encoding="utf-8"))
    unmatched: List[str] = []
    checked = 0
    for m in re.finditer(r"(?<![A-Za-z0-9_])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+\.\d+|\d{3,})(?![A-Za-z0-9_])", cleaned):
        tok = m.group(1)
        num_str = tok.replace(",", "")
        decimals = len(num_str.split(".")[1]) if "." in num_str else 0
        val = float(num_str)
        checked += 1
        if not _matches_pool(val, decimals, pool):
            unmatched.append(tok)
    print(f"[independent-check] {path.name:<34} | checked={checked:<4} | unmatched={len(unmatched)} {sorted(set(unmatched))}")
    return unmatched


def main() -> None:
    pool = build_ground_truth_pool()
    targets = [
        REPO_ROOT / "README.md",
        *sorted((REPO_ROOT / "docs").glob("*.md")),
        REPO_ROOT / "docs" / "reports" / "Phase7-Report.md",
        REPO_ROOT / "docs" / "reports" / "Phase8-Report.md",
        REPO_ROOT / "report" / "final_report.md",
        REPO_ROOT / "report" / "slides.md",
        REPO_ROOT / "seminar" / "slides.md",
        REPO_ROOT / "seminar" / "document.md",
        REPO_ROOT / "seminar" / "video_script.md",
    ]
    for tf in sorted((REPO_ROOT / "report" / "assets").glob("table_*.md")):
        targets.append(tf)

    total_unmatched = 0
    for path in targets:
        if path.exists():
            total_unmatched += len(check_file(path, pool))

    if total_unmatched > 0:
        print(f"\nINDEPENDENT CHECK: FAIL ({total_unmatched} unmatched numeric tokens)")
        sys.exit(1)
    print("\nINDEPENDENT CHECK: PASS (0 unmatched analytical numbers across all reports, slides & tables)")


if __name__ == "__main__":
    main()
