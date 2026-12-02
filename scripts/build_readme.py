"""
S10.1b — Data-Driven README.md & docs/ARCHITECTURE.md Generator
(`scripts/build_readme.py`).

Generates `README.md` and `docs/ARCHITECTURE.md` directly from `config/project.yaml`
and `results/**/*.json` (including `_meta.runtime_s` and `_meta.rows_in`), ensuring
zero hand-typed analytical numbers and verified script paths.

Usage:
    .venv/bin/python scripts/build_readme.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Dict

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config

RESULTS_DIR = REPO_ROOT / "results"


def _load(rel: str) -> Dict[str, Any]:
    return json.loads((RESULTS_DIR / rel).read_text(encoding="utf-8"))


def _fmt_rt(meta: Dict[str, Any]) -> str:
    rt = meta.get("runtime_s")
    if isinstance(rt, (int, float)):
        return f"{rt:.2f} s"
    return "—"


def _fmt_rows(meta: Dict[str, Any]) -> str:
    r = meta.get("rows_in")
    if isinstance(r, int):
        return f"{r:,}"
    return "—"


def build_readme(cfg: Dict[str, Any]) -> str:
    inv = _load("00_raw_inventory.json")
    prof = _load("01_data_profile.json")
    stg = _load("01_staging_counts.json")
    etl = _load("02_etl_funnel.json")
    seg = _load("02_speed_validation.json")
    cs = _load("03_cell_slot_summary.json")
    cov = _load("03_coverage.json")
    ev = _load("03_method_evidence.json")
    base = _load("04_baselines_summary.json")
    rq1 = _load("rq1/validation_s42.json")
    rq3 = _load("rq3/rq3_summary.json")
    rq4 = _load("rq4/rq4_summary.json")
    feat = _load("rq2/features_summary.json")
    rq2 = _load("rq2/metrics.json")
    st = _load("07_streaming_metrics.json")
    snap = _load("08_live_snapshot.json")

    inv_d = inv["data"]
    ov = prof["data"]["overview"]
    grid_deg = float(cfg["spatial"]["grid_deg_step"])
    grid_m = round(grid_deg * 111_000 / 5) * 5  # 0.0025 deg -> ~275 m
    win_m = int(cfg["temporal"]["window_minutes"])
    slide_m = int(cfg["temporal"]["slide_minutes"])
    wm_m = int(cfg["temporal"]["watermark_minutes"])
    stale_m = int(cfg["serving"]["live_staleness_minutes"])
    r_free = float(cfg["thresholds"]["free_flow_min"])
    r_mod = float(cfg["thresholds"]["moderate_min"])
    r_cong = float(cfg["thresholds"]["congested_min"])
    min_dist = int(cfg["thresholds"]["min_cell_slot_dist_m"])
    ff_pct = int(round(float(cfg["temporal"]["free_flow_percentile"]) * 100))
    ff_hrs = cfg["temporal"]["free_flow_hours"]
    ff_hr_range = f"{ff_hrs[0]:02d}:00–{ff_hrs[-1]:02d}:59"

    # Build verified pipeline reproduction table directly from _meta
    pipeline_steps = [
        ("00", "scripts/inventory_raw.py", "results/00_raw_inventory.json", inv["_meta"]),
        ("01a", "pipelines/batch/00_stage_raw.py", "results/01_staging_counts.json", stg["_meta"]),
        ("01b", "pipelines/batch/01_profile_raw.py", "results/01_data_profile.json", prof["_meta"]),
        ("02a", "pipelines/batch/02_etl.py", "results/02_etl_funnel.json", etl["_meta"]),
        ("02b", "pipelines/batch/02_segments.py", "results/02_speed_validation.json", seg["_meta"]),
        ("03a", "pipelines/batch/03_cell_slot.py", "results/03_cell_slot_summary.json", cs["_meta"]),
        ("03b", "pipelines/batch/04_baselines.py", "results/04_baselines_summary.json", base["_meta"]),
        ("03c", "pipelines/batch/03_coverage.py", "results/03_coverage.json", cov["_meta"]),
        ("03d", "pipelines/batch/03_method_evidence.py", "results/03_method_evidence.json", ev["_meta"]),
        ("04", "pipelines/batch/05_rq1_estimation.py", "results/rq1/validation_s42.json", rq1["_meta"]),
        ("05a", "pipelines/batch/06_rq3_hotspots.py", "results/rq3/rq3_summary.json", rq3["_meta"]),
        ("05b", "pipelines/batch/07_rq4_events.py", "results/rq4/rq4_summary.json", rq4["_meta"]),
        ("06a", "pipelines/batch/08_features.py", "results/rq2/features_summary.json", feat["_meta"]),
        ("06b", "pipelines/batch/09_rq2_forecast.py", "results/rq2/metrics.json", rq2["_meta"]),
        ("07", "pipelines/streaming/verify_lambda_consistency.py", "results/07_streaming_metrics.json", st["_meta"]),
        ("08", "scripts/snapshot_live_state.py", "results/08_live_snapshot.json", snap["_meta"]),
    ]

    step_rows = []
    for step_id, script_path, out_json, meta in pipeline_steps:
        assert (REPO_ROOT / script_path).exists(), f"Missing script: {script_path}"
        assert (REPO_ROOT / out_json).exists(), f"Missing output: {out_json}"
        step_rows.append(
            f"| {step_id} | `{script_path}` | `{out_json}` | {_fmt_rows(meta)} | {_fmt_rt(meta)} |"
        )
    steps_table = "\n".join(step_rows)

    snap_fresh = snap["data"]["fresh_summary"]
    soak_wall = st["data"]["gates"]["max_wall_runtime_s"]

    return f"""# HCMC Traffic Congestion Estimation & Forecasting Platform (CO5135 Big Data)

> **Short-Term Traffic Congestion Estimation and Forecasting in Ho Chi Minh City Using Bus GPS Trajectories**  
> **Course:** {cfg["project"]["course"]}  
> **Supervisor:** Assoc. Prof. Thoại Nam (HPC Lab – CSE – HCMUT)  
> **Team:** Võ Văn Dũng · Mai Quang Vinh · Huỳnh Xuân Quốc Việt  
> *(File generated by `scripts/build_readme.py` directly from `config/project.yaml` and `results/**/*.json`.)*

---

## 1. Objective & Research Questions

This repository implements a **Lambda Architecture** analytics, forecasting, and live-monitoring platform built on Ho Chi Minh City public bus GPS telemetry: **{inv_d["shard_size_gb"]:.3f} GB** across **{inv_d["shard_file_count"]}** raw JSON shards, **{ov["total_rows_raw"]:,}** raw pings (**{ov["total_rows_dedup"]:,}** after global exact deduplication), **{ov["distinct_vehicles"]}** distinct vehicles, spanning **{ov["distinct_dates_vn"]}** Vietnam calendar days (**{ov["full_days_vn_count"]}** full days, `{ov["min_ts_vn"]}` to `{ov["max_ts_vn"]}` ICT).

- **RQ1 (Estimation):** Estimate city-wide spatio-temporal congestion on a regular WGS84 grid (`{grid_deg}°` ≈ `{grid_m}` m) and `{win_m}`-minute slots using space-mean speed $v_{{\\text{{sm}}}} = \\sum \\Delta d / \\sum \\Delta t$ and normalized speed ratio $r = v_{{\\text{{sm}}}} / v_{{\\text{{ff}}}}$ (free-flow P{ff_pct} on `{ff_hr_range}` ICT, cell-slots with distance $\\ge {min_dist}$ m, excluding terminal cells).
- **RQ2 (Short-Term Forecasting):** Predict cell-level congestion ratio $r$ at horizons **+15 min** (`h1`) and **+30 min** (`h2`) using Spark MLlib GBT with chronological train/val/test splits (`{cfg["splits"]["train_start"]}`..`{cfg["splits"]["train_end"]}` / `{cfg["splits"]["val_start"]}`..`{cfg["splits"]["val_end"]}` / `{cfg["splits"]["test_start"]}`..`{cfg["splits"]["test_end"]}`) and leave-one-day-out (LODO) historical features.
- **RQ3 (Hotspot Ranking):** Rank recurring bottlenecks by total delay (bus-hours) and delay per pass (seconds/pass), audited for weekly stability, dwell sensitivity, and diversion-regime sensitivity.
- **RQ4 (Major Event Impact — April 30 Parade):** Measure disruption during the 50th Anniversary Reunification Parade (`2025-04-18`, `25`, `27`, `30`) using clean Difference-in-Differences (DiD), regime decomposition (`2025-04-18`..`2025-04-30`), and placebo tests.

---

## 2. System Architecture (Lambda Architecture)

```text
Raw Bus GPS JSON ({inv_d["shard_file_count"]} shards, {inv_d["shard_size_gb"]:.3f} GB, data/raw/)
        │
        ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│ BATCH LAYER (PySpark 3.5.3 + Parquet Data Lake)                             │
│  00_stage_raw.py → 01_profile_raw.py → 02_etl.py → 02_segments.py           │
│  → 03_cell_slot.py → 04_baselines.py → 03_coverage.py → 03_method_evidence  │
│  → 05_rq1_estimation.py → 06_rq3_hotspots.py → 07_rq4_events.py             │
│  → 08_features.py → 09_rq2_forecast.py                                      │
│  Outputs: data/lake/*.parquet  &  results/**/*.json, *.csv (with _meta)     │
└───────────────────────────────────────┬─────────────────────────────────────┘
                                        │
┌───────────────────────────────────────┼─────────────────────────────────────┐
│ SPEED LAYER (Kafka 4.4.0 KRaft + Spark Structured Streaming)                │
│  pipelines/streaming/replay_producer.py (from data/lake/pings)              │
│  ──► Kafka topic ──► pipelines/streaming/speed_layer.py                     │
│      ({win_m}m window / {slide_m}m slide / {wm_m}m watermark, epoch UTC, soak={soak_wall:.2f} s) │
│  ──► PostgreSQL 16 (live_cell_state + cell_state_history)                   │
└───────────────────────────────────────┬─────────────────────────────────────┘
                                        │
┌───────────────────────────────────────▼─────────────────────────────────────┐
│ SERVING LAYER (FastAPI + React / MapLibre GL JS)                            │
│  FastAPI (:8000): /api/v1/traffic/live (staleness <= {stale_m} min, same day)    │
│                   /api/v1/analytics/*  (read-only from results/)            │
│                   /api/meta/{{thresholds,grid}} (from config/project.yaml)  │
│  Frontend (:3000): Grid-polygon Live Map + Parade Zone + 6-Tab Insights UI  │
└─────────────────────────────────────────────────────────────────────────────┘
```

All analytical parameters (`{grid_deg}°` grid, congestion cutoffs `r >= {r_free:.2f}` / `{r_mod:.2f}` / `{r_cong:.2f}`, watermark `{wm_m}` min, live staleness `{stale_m}` min) live in [`config/project.yaml`](config/project.yaml). Every JSON in `results/` carries a `_meta` provenance header (`script`, `git_sha`, `generated_at`, `config_hash`, `runtime_s`).

---

## 3. Repository Structure

```text
hcmc-traffic-platform/
├── config/project.yaml             # Single source of truth for all thresholds & paths
├── Makefile                        # Commands: make up, down, replay, test, audit
├── requirements.txt                # Full Python dependencies (PySpark, Kafka, FastAPI, pytest)
├── .env.example                    # Environment template (copy to .env; never commit .env)
├── pipelines/
│   ├── common/                     # Shared config, schema, dwell/R1-R2 helpers, _meta writer
│   ├── batch/                      # Batch PySpark scripts (00_stage_raw.py .. 09_rq2_forecast.py)
│   └── streaming/                  # Kafka replay, Spark speed layer, schema.sql, Lambda verifier
├── backend/                        # FastAPI serving API (Postgres live + results/ batch)
├── frontend/                       # React + TypeScript + Vite + MapLibre GL JS + Recharts
├── tests/                          # PySpark, no-leakage, and README-path unit tests
├── scripts/                        # Audit, live snapshot, README/report/slide/PDF generators
├── results/                        # Versioned analytical JSONs/CSVs + verified screenshots
├── docs/                           # ARCHITECTURE.md and Phase 1–8 engineering reports
└── report/                         # Final report (MD + PDF), slides (MD + PDF), video script
```

> Raw data (`data/raw/`), Parquet lake (`data/lake/`), and `.env` are gitignored and never committed.

---

## 4. Environment & Dataset Setup

### 4.1 System Requirements (macOS / Homebrew)
- **Python 3.11** (`python3.11` or `uv`)
- **OpenJDK 17** (`/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home`)
- **PostgreSQL 16** (`brew install postgresql@16`)
- **Apache Kafka 4.4.0** (`brew install kafka`, KRaft mode)
- **Node.js ≥ 20** (`npm` for `frontend/`)

### 4.2 Fresh-Clone Installation
```bash
# 1. Copy environment template (never commit .env)
cp .env.example .env

# 2. Create Python 3.11 virtual environment & install dependencies (recommended via uv)
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements.txt
# (Alternative if python3.11 is on PATH: python3.11 -m venv .venv && .venv/bin/pip install -r requirements.txt)

# 3. Install frontend dependencies
npm --prefix frontend install

# 4. Start PostgreSQL & Kafka and initialize streaming tables
brew services start postgresql@16
brew services start kafka
createdb hcmc_traffic || true
psql -h localhost -d hcmc_traffic -f pipelines/streaming/schema.sql
```

### 4.3 Obtaining & Placing Data
Place the raw HCMC Bus GPS archive ({inv_d["shard_file_count"]} JSON shards, {inv_d["shard_size_gb"]:.3f} GB, obtained from HCMUT HPC Lab / course instructor) under `data/raw/` matching `paths.raw_glob` in `config/project.yaml`.  
If you already have a pre-built Parquet data lake (`data/lake/`), you can symlink it into `data/lake` before running downstream batch or replay commands.

---

## 5. Chạy lại từ đầu (Reproducing From Scratch)

Set `JAVA_HOME` before running PySpark scripts:
```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
```

### 5.1 Batch & Verification Pipeline Order (`00 → 09`, Streaming, Snapshot)

All runtimes and row counts below are read directly from each artifact's `_meta.runtime_s` and `_meta.rows_in`:

| Step | Script | Primary Output | `rows_in` | Measured `runtime_s` |
|---|---|---|---|---|
{steps_table}

### 5.2 Streaming Replay & Live Dashboard (`make up` / `make replay`)
```bash
# Start PostgreSQL, Kafka, FastAPI backend (:8000), and Vite frontend (:3000)
make up

# Replay April 27 rehearsal (07:00-10:00 ICT) from data/lake/pings -> Kafka -> Spark -> Postgres
make replay DAY=2025-04-27 START_HOUR=7 END_HOUR=10 SPEED=120

# Snapshot current Postgres live_cell_state to results/08_live_snapshot.json
# (Verified reference snapshot: {snap_fresh["n_cells_fresh"]:,} fresh cells, {snap_fresh["n_cells_excluded_stale"]} stale excluded, {snap_fresh["ping_weighted_speed_kmh"]:.2f} km/h)
.venv/bin/python scripts/snapshot_live_state.py

# Stop backend and frontend
make down
```
- **Web UI (MapLibre):** `http://localhost:3000`
- **FastAPI Docs:** `http://localhost:8000/docs`

### 5.3 Regenerating Report, Slides, README & Verification
```bash
# Regenerate README.md and docs/ARCHITECTURE.md from config + results
.venv/bin/python scripts/build_readme.py

# Regenerate report figures (.png) and tables (.md) in report/assets/
.venv/bin/python scripts/build_report_assets.py

# Build final_report.md + final_report.pdf, slides.md + slides.pdf, video_script.md
.venv/bin/python scripts/build_final_report.py
.venv/bin/python scripts/build_slides_and_script.py

# Run full pytest suite (API + PySpark + no-leakage + README path checks)
make test

# Audit _meta provenance across all results/**/*.json (enforces zero -dirty)
make audit

# Independent cross-check of all numbers across reports, slides, tables, README, and docs
.venv/bin/python scripts/independent_number_check.py
```
"""


def build_architecture(cfg: Dict[str, Any]) -> str:
    inv = _load("00_raw_inventory.json")["data"]
    ov = _load("01_data_profile.json")["data"]["overview"]
    cov = _load("03_coverage.json")["data"]
    st = _load("07_streaming_metrics.json")["data"]

    grid_deg = float(cfg["spatial"]["grid_deg_step"])
    grid_m = round(grid_deg * 111_000 / 5) * 5
    win_m = int(cfg["temporal"]["window_minutes"])
    slide_m = int(cfg["temporal"]["slide_minutes"])
    wm_m = int(cfg["temporal"]["watermark_minutes"])
    stale_m = int(cfg["serving"]["live_staleness_minutes"])
    r_free = float(cfg["thresholds"]["free_flow_min"])
    r_mod = float(cfg["thresholds"]["moderate_min"])
    r_cong = float(cfg["thresholds"]["congested_min"])
    min_dist = int(cfg["thresholds"]["min_cell_slot_dist_m"])
    ff_pct = int(round(float(cfg["temporal"]["free_flow_percentile"]) * 100))
    ff_hrs = cfg["temporal"]["free_flow_hours"]
    ff_hr_range = f"{ff_hrs[0]:02d}:00–{ff_hrs[-1]:02d}:59"
    w15 = [w for w in cov["by_window_size"] if w["window_minutes"] == win_m][0]
    cov_i_prime = w15["denom_i_prime_observed_vff_service_domain"]["pct_ge_2_buses"]

    return f"""# Architecture & Methodology — HCMC Traffic Congestion Platform

*(Generated by `scripts/build_readme.py` from `config/project.yaml` and `results/**/*.json`.)*

## 1. Methodology Grounding

1. **Public Buses as Mobile Probes:**
   - The dataset comprises **{inv["shard_file_count"]}** raw JSON shards (**{inv["shard_size_gb"]:.3f} GB**), **{ov["total_rows_raw"]:,}** raw pings (**{ov["total_rows_dedup"]:,}** after global exact deduplication), **{ov["distinct_vehicles"]}** distinct vehicles (average **{ov["avg_active_vehicles_per_day_full_days"]:.1f}** active vehicles/full day) across **{ov["distinct_dates_vn"]}** Vietnam calendar days (**{ov["full_days_vn_count"]}** full days, `{ov["min_ts_vn"]}` to `{ov["max_ts_vn"]}` ICT).
2. **Data Cleaning & Dwell Isolation (`pipelines/batch/02_etl.py`, `pipelines/batch/02_segments.py`):**
   - Exact global deduplication on `(vehicle, datetime)` + R1/R2 near-duplicate auxiliary-stream filtering (`cleaning.dup_fix_window_sec = {cfg["cleaning"]["dup_fix_window_sec"]}` s).
   - Dwell and layover isolation using telematics flags (`door_up`, `door_down`, `ignition`) and continuous stationary runs ($\\ge {cfg["cleaning"]["layover_min_minutes"]}$ min at $\\le {cfg["cleaning"]["layover_speed_kmh"]:.1f}$ km/h).
3. **Grid Aggregation, Free-Flow Baseline & Congestion Index (`pipelines/batch/03_cell_slot.py`, `pipelines/batch/04_baselines.py`):**
   - Spatial grid step: `{grid_deg}°` (≈ `{grid_m}` m); temporal slot: `{win_m}` minutes; reliability threshold: cell-slot distance $\\ge {min_dist}$ m; bus-km weighted network coverage (metric `i'`): **{cov_i_prime:.2f}%**.
   - Free-flow speed $v_{{\\text{{ff}}}}(c)$ is the P{ff_pct} of reliable cell-slot space-mean speeds during `{ff_hr_range}` ICT (strictly on the training split `{cfg["splits"]["train_start"]}`..`{cfg["splits"]["train_end"]}` to prevent leakage).
   - Congestion ratio $r = v_{{\\text{{sm}}}} / v_{{\\text{{ff}}}}$ levels from `config/project.yaml`:
     - **Free-flow:** $r \\ge {r_free:.2f}$
     - **Moderate:** ${r_mod:.2f} \\le r < {r_free:.2f}$
     - **Congested:** ${r_cong:.2f} \\le r < {r_mod:.2f}$
     - **Severe:** $r < {r_cong:.2f}$
4. **Short-Term Forecasting (`pipelines/batch/08_features.py`, `pipelines/batch/09_rq2_forecast.py`):**
   - Chronological split: train `{cfg["splits"]["train_start"]}`..`{cfg["splits"]["train_end"]}`, val `{cfg["splits"]["val_start"]}`..`{cfg["splits"]["val_end"]}`, test `{cfg["splits"]["test_start"]}`..`{cfg["splits"]["test_end"]}`.
   - Leave-one-day-out (LODO) historical profiles for training rows; Spark MLlib `GBTRegressor` vs Linear Regression, Persistence, and target-slot Historical baselines at horizons `+15m` and `+30m`.

## 2. System Components

- **Batch Layer (`pipelines/batch/`):** PySpark 3.5.3 ETL, Parquet lake (`data/lake/`), baselines, RQ1–RQ4 analytics, and GBT forecasting; all outputs written with `_meta` provenance to `results/`.
- **Speed Layer (`pipelines/streaming/`):** `replay_producer.py` streams cleaned `data/lake/pings` to Apache Kafka 4.4.0 (KRaft); `speed_layer.py` runs Spark Structured Streaming (`{win_m}`-min window, `{slide_m}`-min slide, `{wm_m}`-min watermark, UTC epoch timestamps) and upserts `live_cell_state` + appends `cell_state_history` in PostgreSQL 16 (validated up to **{st["gates"]["max_wall_runtime_s"]:.2f} s** wall-clock soak).
- **Serving Layer (`backend/`):** FastAPI service exposing `/api/v1/traffic/live` (filtering `date_vn == latest` and age $\\le {stale_m}$ min, ping-weighted speed KPI), `/api/v1/analytics/*` (read-only from `results/`), and `/api/meta/{{thresholds,grid}}`.
- **Presentation Layer (`frontend/`):** React + TypeScript + Vite + MapLibre GL JS grid-polygon live map with parade polygon overlay and 6-tab Insights dashboard.
"""


def main() -> None:
    cfg = load_config()
    readme_text = build_readme(cfg)
    arch_text = build_architecture(cfg)

    readme_path = REPO_ROOT / "README.md"
    arch_path = REPO_ROOT / "docs" / "ARCHITECTURE.md"
    readme_path.write_text(readme_text, encoding="utf-8")
    arch_path.write_text(arch_text, encoding="utf-8")
    print(f"[S10.1b] Wrote {readme_path} ({len(readme_text):,} bytes)")
    print(f"[S10.1b] Wrote {arch_path} ({len(arch_text):,} bytes)")


if __name__ == "__main__":
    main()
