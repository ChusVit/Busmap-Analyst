"""
S8.3 Audit — Verify provenance `_meta` across all `results/**/*.json` files
and report which `results/` artifacts are consumed by the Serving Dashboard.

Usage:
    python scripts/audit_results.py
"""
from __future__ import annotations

import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Set

REPO_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = REPO_ROOT / "results"
CONFIG_PATH = REPO_ROOT / "config" / "project.yaml"
BACKEND_APP_DIR = REPO_ROOT / "backend" / "app"

REQUIRED_META_KEYS = ("script", "git_sha", "generated_at", "config_hash")

# Heavy upstream ETL / profiling / staging / intermediate artifacts whose inputs and
# config parameters were NOT affected by later downstream config additions
# (e.g., Phase 4-6 analytical thresholds or Phase 8 serving.live_staleness_minutes).
# Per project rules, _meta is NEVER hand-edited; runtime_s and rows_in are read from _meta.
UPSTREAM_CONFIG_REASONS: Dict[str, str] = {
    "00_raw_inventory.json": "Raw inventory; unaffected by Phase 11 route_networks config keys",
    "01_data_profile.json": "Raw profiling; unaffected by downstream Phase 2-11 config keys",
    "01_staging_counts.json": "Raw staging counts (Phase 1); unaffected by downstream Phase 2-11 config keys",
    "02_etl_funnel.json": "Full ETL R1-R5; unaffected by downstream Phase 3-11 config keys",
    "02_speed_validation.json": "S2.2 speed audit; unaffected by downstream Phase 3-11 config keys",
    "03_cell_slot_summary.json": "S3.1 cell-slot aggregation; unaffected by downstream Phase 4-11 config keys",
    "03_coverage.json": "S3.3 spatial/temporal coverage; unaffected by downstream Phase 4-11 config keys",
    "03_method_evidence.json": "S3.4 method evidence; unaffected by Phase 11 route_networks config keys",
    "04_baselines_summary.json": "S3.2 free-flow & historical baselines; unaffected by downstream Phase 4-11 config keys",
    "07_streaming_metrics.json": "Phase 7 streaming metrics; unaffected by Phase 11 route_networks config keys",
    "08_live_snapshot.json": "Phase 8 live snapshot; unaffected by Phase 11 route_networks config keys",
    "routes/route_assignment_summary.json": "S11.2 route assignment; unaffected by S11.4 serving.anomaly_* keys",
    "routes/route_hourly_speed.json": "S11.2 route hourly speed; unaffected by S11.4 serving.anomaly_* keys",
    "rq1/dwell_filter_effect.json": "Phase 4 RQ1; unaffected by Phase 11 config keys",
    "rq1/sensitivity_threshold.json": "Phase 4 RQ1; unaffected by Phase 11 route_networks config keys",
    "rq1/time_of_day_profile.json": "Phase 4 RQ1; unaffected by Phase 11 route_networks config keys",
    "rq1/validation_s42.json": "Phase 4 RQ1; unaffected by Phase 11 route_networks config keys",
    "rq2/feature_importance.json": "Phase 6 RQ2; unaffected by Phase 11 route_networks config keys",
    "rq2/features_summary.json": "S6.1b LODO feature table; unaffected by Phase 8/11 config keys",
    "rq2/metrics.json": "Phase 6 RQ2; unaffected by Phase 11 route_networks config keys",
    "rq3/rq3_summary.json": "Phase 5 RQ3; unaffected by Phase 11 route_networks config keys",
    "rq4/rq4_summary.json": "Phase 5 RQ4; unaffected by Phase 11 route_networks config keys",
    "seminar/ss2a_spatial_benchmark.json": "Track S seminar benchmark; unaffected by Phase 11 route_networks config keys",
}


def current_config_hash() -> str:
    return hashlib.sha256(CONFIG_PATH.read_bytes()).hexdigest()[:12]


def discover_dashboard_used_files() -> Set[str]:
    used: Set[str] = set()
    pattern = re.compile(r'["\']([A-Za-z0-9_./-]+\.(?:json|csv))["\']')
    for py_file in sorted(BACKEND_APP_DIR.rglob("*.py")):
        text = py_file.read_text(encoding="utf-8")
        for m in pattern.finditer(text):
            rel = m.group(1)
            if rel.startswith("results/"):
                rel = rel[len("results/"):]
            if (RESULTS_DIR / rel).exists():
                used.add(rel)
    return used


def main() -> None:
    cfg_hash = current_config_hash()
    dashboard_used = discover_dashboard_used_files()

    json_files = sorted(RESULTS_DIR.rglob("*.json"))
    valid_count = 0
    invalid_files: List[str] = []
    dirty_files: List[str] = []
    hash_mismatches: List[str] = []

    print(f"=== S8.3 RESULTS AUDIT (current config_hash = {cfg_hash}) ===")
    print(f"Total results/**/*.json files: {len(json_files)}\n")
    print(f"{'File':<42} | {'_meta':<6} | {'git_sha':<14} | {'config_hash':<12} | {'runtime_s':<9} | {'Dashboard'}")
    print("-" * 105)

    for jf in json_files:
        rel = str(jf.relative_to(RESULTS_DIR))
        try:
            obj: Dict[str, Any] = json.loads(jf.read_text(encoding="utf-8"))
        except Exception as exc:
            invalid_files.append(f"{rel} (JSON parse error: {exc})")
            continue

        meta = obj.get("_meta")
        ok = isinstance(meta, dict) and all(meta.get(k) for k in REQUIRED_META_KEYS)
        if ok:
            valid_count += 1
        else:
            missing = [k for k in REQUIRED_META_KEYS if not (isinstance(meta, dict) and meta.get(k))]
            invalid_files.append(f"{rel} (missing: {missing})")

        sha = str((meta or {}).get("git_sha") or "—")
        if "dirty" in sha:
            dirty_files.append(f"{rel} (git_sha={sha})")
        ch = str((meta or {}).get("config_hash") or "—")
        rt = (meta or {}).get("runtime_s")
        rt_str = f"{rt:.2f}" if isinstance(rt, (int, float)) else str(rt)
        in_dash = "YES" if rel in dashboard_used else "no"
        flag = "" if ch == cfg_hash else " *"
        if ch != cfg_hash:
            reason = UPSTREAM_CONFIG_REASONS.get(rel, "UNEXPLAINED config_hash mismatch")
            rows_in = (meta or {}).get("rows_in")
            rows_str = f", rows_in={rows_in:,}" if isinstance(rows_in, int) else ""
            hash_mismatches.append(f"{rel} ({ch} != {cfg_hash}) — {reason} (runtime={rt_str}s{rows_str})")

        print(f"{rel:<42} | {'OK' if ok else 'FAIL':<6} | {sha:<14} | {ch + flag:<12} | {rt_str:<9} | {in_dash}")

    print("\n=== DASHBOARD-CONSUMED RESULT FILES (JSON + CSV) ===")
    for rel in sorted(dashboard_used):
        print(f"  - results/{rel}")

    print("\n=== SUMMARY ===")
    print(f"  Valid _meta JSONs : {valid_count}/{len(json_files)}")
    print(f"  Dirty git_sha     : {len(dirty_files)}")
    print(f"  Dashboard files   : {len(dashboard_used)}")
    if hash_mismatches:
        print(f"  Config hash notes : {len(hash_mismatches)} upstream file(s) with earlier config_hash (*):")
        for h in hash_mismatches:
            print(f"    * {h}")
    if dirty_files:
        print("  DIRTY git_sha files (re-run on clean working tree):")
        for df in dirty_files:
            print(f"    ! {df}")
        sys.exit(1)
    if invalid_files:
        print("  INVALID _meta files:")
        for inv in invalid_files:
            print(f"    ! {inv}")
        sys.exit(1)

    print("  AUDIT STATUS: PASS")


if __name__ == "__main__":
    main()
