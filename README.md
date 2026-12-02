# HCMC Traffic Congestion Estimation & Forecasting Platform (CO5135 Big Data)

> **Short-Term Traffic Congestion Estimation and Forecasting in Ho Chi Minh City Using Bus GPS Trajectories**  
> **Course:** CO5135 – Big Data (HCMUT)  
> **Supervisor:** Assoc. Prof. Thoại Nam (HPC Lab – CSE – HCMUT)  
> **Team:** Võ Văn Dũng · Mai Quang Vinh · Huỳnh Xuân Quốc Việt

---

## 1. Objective & Research Questions

This repository implements an end-to-end **Lambda Architecture** analytics, forecasting, and live-monitoring platform built on **32.46 GB** of Ho Chi Minh City public bus GPS telemetry (**517 raw JSON shards**, **129,828,539 pings**, **55 days** from `2025-03-19` to `2025-05-13`).

- **RQ1 (Estimation):** Estimate city-wide spatio-temporal congestion on a 500 m × 500 m grid (`0.0045°` ≈ 500 m) and 15-minute slots using space-mean speed $v_{\text{sm}} = \sum \Delta d / \sum \Delta t$ and normalized speed ratio $r = v_{\text{sm}} / v_{\text{ff}}$ after filtering bus-stop dwell and terminal cells.
- **RQ2 (Short-Term Forecasting):** Predict cell-level congestion ratio $r$ at horizons **+15 min** (`h1`) and **+30 min** (`h2`) using Spark MLlib GBT with strict temporal splits and leave-one-day-out (LODO) historical profiles to prevent data leakage.
- **RQ3 (Hotspot Ranking):** Identify recurring bottlenecks by total delay (bus-hours) and delay per pass (seconds/pass), audited across weekly stability, sensitivity axes, and non-terminal scope.
- **RQ4 (Major Event Impact — April 30 Parade):** Measure the traffic disruption of the 50th Anniversary Reunification Parade (`2025-04-18`, `25`, `27`, `30`) using clean Difference-in-Differences (DiD), regime decomposition (`(a)` 13-day diversion regime vs `(b)` incremental closure), and placebo tests.

---

## 2. System Architecture (Lambda Architecture)

```text
32.46 GB Raw Bus GPS JSON (517 shards, data/raw/)
        │
        ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ BATCH LAYER (PySpark 3.5.3 + Parquet Data Lake)                         │
│  01_profile_and_stage.py → 02_etl_clean.py (R1–R5) → 03_aggregate_cells │
│  → 04_baselines.py (v_ff, historical) → 05..07 RQ1/RQ3/RQ4              │
│  → 08_features.py (LODO) → 09_rq2_forecast.py (Spark MLlib GBT)         │
│  Outputs: data/lake/*.parquet  &  results/**/*.json, *.csv (with _meta) │
└──────────────────────────────────────┬──────────────────────────────────┘
                                       │
┌──────────────────────────────────────┼──────────────────────────────────┐
│ SPEED LAYER (Kafka 4.4.0 KRaft + Spark Structured Streaming)            │
│  replay_producer.py (data/lake/pings) ──► Kafka topic                   │
│  ──► speed_layer.py (15m window / 5m slide / 5m watermark, epoch UTC)   │
│  ──► PostgreSQL 16 (live_cell_state + cell_state_history)               │
└──────────────────────────────────────┬──────────────────────────────────┘
                                       │
┌──────────────────────────────────────▼──────────────────────────────────┐
│ SERVING LAYER (FastAPI + React / MapLibre GL JS)                        │
│  FastAPI (:8000): /api/v1/traffic/live (freshness <= 15 min, same day)  │
│                   /api/v1/analytics/* (read-only from results/)         │
│                   /api/meta/{thresholds,grid} (from config/project.yaml)│
│  Frontend (:3000): Live Grid Map + Parade Zone + 6-Tab Insights UI      │
└─────────────────────────────────────────────────────────────────────────┘
```

All analytical parameters (grid step, speed/distance thresholds, congestion cutoffs, watermark, serving staleness window) are centralized in [`config/project.yaml`](config/project.yaml). Every output JSON in `results/` carries a `_meta` provenance block (`script`, `git_sha`, `generated_at`, `config_hash`, `runtime_s`).

---

## 3. Repository Structure

```text
hcmc-traffic-platform/
├── config/project.yaml             # Single source of truth for all thresholds & paths
├── Makefile                        # Developer entry points: up, down, replay, test, audit
├── .env.example                    # Environment variable template (copy to .env)
├── infra/postgres/init.sql         # PostgreSQL schema (live_cell_state, cell_state_history)
├── pipelines/
│   ├── common/                     # Config loader, schema, dwell/cleaning helpers, _meta writer
│   ├── batch/                      # Phases 1–6 PySpark batch scripts (01..09)
│   └── streaming/                  # Phase 7 Kafka replay, Spark speed layer, Lambda verifier
├── backend/                        # FastAPI serving API (Postgres live + results/ batch)
├── frontend/                       # React + TypeScript + Vite + MapLibre GL JS + Recharts
├── tests/                          # PySpark unit tests (dwell, dedup, no-leakage, timezones)
├── scripts/                        # Audit, live PG snapshot, report/slide/PDF generators
├── results/                        # Versioned analytical JSONs/CSVs + verified screenshots
├── docs/reports/                   # Phase 1–8 engineering verification reports
└── report/                         # Final report (MD + PDF), slides (MD + PDF), video script
```

> **Note:** Raw data (`data/raw/`), Parquet lake (`data/lake/`), and `.env` are gitignored and never committed.

---

## 4. Prerequisites & Dataset Setup

### 4.1 Environment Requirements
- **Python 3.11** (virtual environment at `.venv/`)
- **OpenJDK 17** (`/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home`)
- **Apache Kafka 4.4.0** (KRaft mode, Homebrew `kafka`)
- **PostgreSQL 16** (Homebrew `postgresql@16`)
- **Node.js ≥ 20** (for Vite/React frontend)
- **Google Chrome** (optional, for headless PDF export of `final_report.pdf` and `slides.pdf`)

### 4.2 Setup Steps
```bash
# 1. Create environment config (do NOT commit .env)
cp .env.example .env

# 2. Initialize PostgreSQL database & tables
brew services start postgresql@16
createdb hcmc_traffic
psql -h localhost -d hcmc_traffic -f infra/postgres/init.sql

# 3. Install Python & Frontend dependencies
python3.11 -m venv .venv
.venv/bin/pip install -r backend/requirements.txt
npm --prefix frontend install
```

### 4.3 Obtaining & Placing the Raw Dataset
Obtain the HCMC Bus GPS telemetry archive (517 raw JSON array shards, 32.46 GB, `2025-03-19` to `2025-05-13`) from the HCMUT HPC Lab / course instructor and place all `.json` shards in:
```text
data/raw/
```
Verify the raw inventory with:
```bash
.venv/bin/python scripts/inventory_raw.py
```

---

## 5. Running Each Phase

Set `JAVA_HOME` before running PySpark batch scripts:
```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
```

### Batch Pipeline (Phases 1–6)
```bash
# Phase 1: Raw profiling & staging Parquet
.venv/bin/python pipelines/batch/01_profile_and_stage.py

# Phase 2: ETL cleaning (R1–R5), segment construction, speed validation
.venv/bin/python pipelines/batch/02_etl_clean.py
.venv/bin/python pipelines/batch/02_speed_validation.py

# Phase 3: 500m × 15m cell-slot aggregation, free-flow & historical baselines, coverage, method evidence
.venv/bin/python pipelines/batch/03_aggregate_cells.py
.venv/bin/python pipelines/batch/04_baselines.py
.venv/bin/python pipelines/batch/03_coverage.py
.venv/bin/python pipelines/batch/03_method_evidence.py

# Phase 4: RQ1 congestion estimation, sensitivity, validation
.venv/bin/python pipelines/batch/05_rq1_estimation.py

# Phase 5: RQ3 hotspots & RQ4 April 30 parade DiD/placebo analysis
.venv/bin/python pipelines/batch/06_rq3_hotspots.py
.venv/bin/python pipelines/batch/07_rq4_events.py

# Phase 6: RQ2 LODO feature engineering & Spark MLlib GBT forecasting (+15m / +30m)
.venv/bin/python pipelines/batch/08_features.py
.venv/bin/python pipelines/batch/09_rq2_forecast.py
```

### Streaming & Serving Stack (Phases 7–8)
```bash
# Start PostgreSQL, Kafka, FastAPI backend (:8000), and Vite frontend (:3000)
make up

# Replay a verified day (e.g., April 27 rehearsal) from data/lake/pings -> Kafka -> Spark -> Postgres
make replay DAY=2025-04-27 START_HOUR=7 END_HOUR=10 SPEED=120

# Snapshot current PostgreSQL live_cell_state to results/08_live_snapshot.json
.venv/bin/python scripts/snapshot_live_state.py

# Stop backend and frontend
make down
```
- **Live Map & Insights UI:** `http://localhost:3000`
- **FastAPI OpenAPI Docs:** `http://localhost:8000/docs`

### Report, Slides & Assets (Phase 9)
```bash
# Generate all figures (.png) and tables (.md) in report/assets/ from results/
.venv/bin/python scripts/build_report_assets.py

# Build final_report.md + final_report.pdf (17 pages)
.venv/bin/python scripts/build_final_report.py

# Build slides.md + slides.pdf (13 slides) + video_script.md
.venv/bin/python scripts/build_slides_and_script.py
```

---

## 6. Testing, Provenance Audit & Verification

```bash
# Run full pytest suite (4 FastAPI serving tests + 18 PySpark unit/leakage tests)
make test

# Audit _meta provenance (git_sha, config_hash, zero -dirty) across all results/**/*.json
make audit

# Independent cross-check of all analytical numbers in reports, slides, and tables against results/
.venv/bin/python scripts/independent_number_check.py
```
