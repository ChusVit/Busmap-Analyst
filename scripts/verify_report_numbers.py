"""
Automated cross-check: extracts numeric tokens from Markdown reports and verifies
every analytical number appears in `results/**/*.json` or `results/**/*.csv` (Lessons 1 & 38).
"""
from __future__ import annotations

import csv
import json
import re
import sys
from pathlib import Path
from typing import Set

REPO_ROOT = Path(__file__).resolve().parents[1]


def collect_result_numbers(results_dir: Path) -> Set[str]:
    nums: Set[str] = set()

    def _add_val(v):
        if isinstance(v, bool) or v is None:
            return
        if isinstance(v, int):
            nums.add(str(v))
            nums.add(f"{v:,}")
            nums.add(f"{v:.1f}")
            nums.add(f"{v:.2f}")
        elif isinstance(v, float):
            nums.add(str(v))
            for d in (1, 2, 3, 4, 6):
                nums.add(f"{v:.{d}f}")
                nums.add(f"{v:,.{d}f}")
        elif isinstance(v, str):
            for tok in re.findall(r"-?\d+(?:,\d{3})*(?:\.\d+)?", v):
                nums.add(tok)
                nums.add(tok.replace(",", ""))
        elif isinstance(v, list):
            for x in v:
                _add_val(x)
        elif isinstance(v, dict):
            for x in v.values():
                _add_val(x)

    for jf in results_dir.rglob("*.json"):
        _add_val(json.loads(jf.read_text(encoding="utf-8")))
    for cf in results_dir.rglob("*.csv"):
        with cf.open("r", encoding="utf-8") as fh:
            for row in csv.reader(fh):
                for cell in row:
                    cell = cell.strip()
                    if re.fullmatch(r"-?\d+(?:\.\d+)?", cell):
                        nums.add(cell)
                        try:
                            fv = float(cell)
                            _add_val(int(fv) if fv.is_integer() and "." not in cell else fv)
                        except ValueError:
                            pass
    return nums


def verify_report(md_path: Path, valid_nums: Set[str]) -> int:
    text = md_path.read_text(encoding="utf-8")
    # Strip markdown code hashes, dates (YYYY-MM-DD, DD/MM/YYYY, DD/MM), cell_ids, file paths, section headers, and config/method constants
    cleaned = re.sub(r"2025-\d{2}-\d{2}", " ", text)
    cleaned = re.sub(r"\b\d{2}/\d{2}(?:/\d{4})?\b", " ", cleaned)
    cleaned = re.sub(r"hcmc_\d+_\d+", " ", cleaned)
    cleaned = re.sub(r"`[0-9a-f]{7,12}`", " ", cleaned)
    cleaned = re.sub(r"git_sha = [0-9a-f]+|config_hash = [0-9a-f]+", " ", cleaned)
    cleaned = re.sub(r"0[0-9]_[a-z0-9_]+\.(?:py|json|csv)", " ", cleaned)
    cleaned = re.sub(r"S\d+\.\d+[a-z]?", " ", cleaned)
    cleaned = re.sub(r"RQ\d|Phase\s*\d|W1\d", " ", cleaned)
    cleaned = re.sub(r"##+\s*\d+(?:\.\d+)?", " ", cleaned)
    cleaned = re.sub(r"\b(?:05|03|07|15|18|20|22|23|30|44|59):\d{2}\b", " ", cleaned)
    cleaned = re.sub(r"ring_1km|tau_0_6|h1_15m|h2_30m|r_lag[12]|hist_r_h[12]|hist_h[12]|n_valid_h[12]|P90/P50|P50/P10|d\d+_i\d+", " ", cleaned)

    tokens = re.findall(r"(?<![A-Za-z_])-?\d+(?:,\d{3})*(?:\.\d+)?", cleaned)
    # Small structural/prose numbers (list indices, horizons, thresholds in config/PLAN)
    allowed_structural = {
        "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "13", "15", "16", "17", "18", "19", "20", "22", "25", "30", "40", "50", "53", "60", "80", "100", "135", "150", "200",
        "0.5", "0.6", "0.4", "0.1", "0.01", "0.001", "1.0", "0.0", "11", "12", "14", "21", "27", "28", "29", "31",
    }
    missing = []
    for tok in tokens:
        raw = tok.replace(",", "")
        if tok in valid_nums or raw in valid_nums or raw.lstrip("-") in valid_nums or raw in allowed_structural:
            continue
        missing.append(tok)

    print(f"[verify] {md_path.name}: checked {len(tokens)} numeric tokens -> {len(missing)} unmatched: {sorted(set(missing))}")
    return len(missing)


def main() -> None:
    valid_nums = collect_result_numbers(REPO_ROOT / "results")
    targets = [Path(p) for p in sys.argv[1:]] if len(sys.argv) > 1 else [
        REPO_ROOT / "docs" / "reports" / "Phase5-Report.md",
        REPO_ROOT / "docs" / "reports" / "Phase6-Report.md",
    ]
    total_missing = 0
    for p in targets:
        if p.exists():
            total_missing += verify_report(p, valid_nums)
    sys.exit(0 if total_missing == 0 else 1)


if __name__ == "__main__":
    main()
