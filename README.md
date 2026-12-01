# HCMC Real-Time Traffic Congestion Platform (CO5135 Big Data)

> **Short-Term Traffic Congestion Estimation and Forecasting in Ho Chi Minh City Using Bus GPS Trajectories**  
> **Supervisor:** Assoc. Prof. Thoại Nam (HPC Lab – CSE – HCMUT)  
> **Team:** Võ Văn Dũng, Mai Quang Vinh, Huỳnh Xuân Quốc Việt

---

## 1. Architecture Overview (Lambda Architecture)

```text
[34GB Bus GPS JSON] ──► Batch Layer (PySpark ETL -> Parquet -> Free-Flow & GBT MLlib) ──┐
                                                                                        ▼
[Stream Replay] ──► Apache Kafka ──► Spark Structured Streaming (15m/5m) ──► PostgreSQL/PostGIS & Redis
                                                                                        │
                                                                                        ▼
                                                                   FastAPI + WebSocket (/ws/traffic)
                                                                                        │
                                                                                        ▼
                                                          React + MapLibre GL JS (Google Maps Style UI)
```

### Key Features Implemented
- **Real-Time Google Maps-style Traffic Layer:** 22 major HCMC arterial corridors served by the 31 representative bus routes, color-coded by normalized speed ratio ($r = v / v_{\text{free-flow}}$: Green $\ge 0.8\times$, Yellow $0.6\text{–}0.8\times$, Orange $0.4\text{–}0.6\times$, Red $< 0.4\times$).
- **Short-Term Forecasting Switch (`Now` / `+15m` / `+30m`):** Instantly preview predicted congestion evolution on the map and in the Corridor Detail Drawer.
- **Interactive Stream Replay & Scenarios:** Play/Pause/Reset, `10x / 30x / 60x` speed, and switch between **Weekday Rush Hour**, **April 27 Military Parade Road Closures**, and **Heavy Rain**.
- **Data Quality & Confounding Handling:** Automated fix for swapped `(x, y)` coordinates, UTC $\rightarrow$ ICT (`UTC+7`) conversion, omitted zero-valued fields, and **dwell-time filtering** (`door_up`, `door_down`, `ignition`).
- **Executive Insights Dashboard:** Top HCMC bottlenecks, April 30 Military Parade spillover case study, Spark MLlib GBT vs. Historical Baseline benchmark, and Kafka/Spark performance metrics.

---

## 2. Project Structure

```text
hcmc-traffic-platform/
├── docker-compose.yml              # PostGIS, Redis, Kafka (KRaft), Spark, Backend, Frontend
├── Makefile                        # Developer commands: make up, make up-full, make test
├── docs/ARCHITECTURE.md            # Literature grounding & methodology
├── infra/postgres/init.sql         # PostGIS tables, spatial GIST indexes, history archive
├── data/sample/                    # Realistic HCMC Bus GPS JSONL sample generator
├── pipelines/                      # Big Data Layer (PySpark Batch, Streaming, Enrichment)
│   ├── common/                     # Shared schema & cleaning/dwell-time logic
│   ├── batch/                      # JSON->Parquet ETL, Free-flow baselines, GBT MLlib training
│   ├── streaming/                  # Kafka Replay Producer & Spark Structured Streaming job
│   └── enrichment/                 # Open-Meteo weather & OSM bus stop extractors
├── backend/                        # Clean-architecture FastAPI + SQLAlchemy + WebSockets
└── frontend/                       # React + TypeScript + Vite + Tailwind + MapLibre GL JS
```

---

## 3. Quick Start (Docker Compose — Recommended)

Ensure **Docker Desktop** is running, then execute:

```bash
cd hcmc-traffic-platform
cp .env.example .env

# Option A: Start Demo Stack (PostgreSQL/PostGIS + Redis + Kafka + Backend + Frontend)
make up

# Option B: Start Full Big Data Stack (adds Spark Master/Worker + Kafka UI)
make up-full
```

Open in your browser:
- **Interactive Traffic Map & Insights UI:** `http://localhost:3000`
- **FastAPI Swagger API Docs:** `http://localhost:8000/docs`
- **Spark Master UI** *(with `make up-full`)*: `http://localhost:8080`
- **Kafka UI** *(with `make up-full`)*: `http://localhost:8085`

---

## 4. Running Big Data Pipelines on the Full 34 GB Dataset

1. Place raw JSON files in `data/raw/`.
2. Convert 34 GB JSON to date-partitioned Snappy Parquet:
   ```bash
   docker exec hcmc-spark-master spark-submit /opt/spark-apps/pipelines/batch/etl_json_to_parquet.py \
     --input /opt/spark-apps/data/raw/*.json --output /opt/spark-apps/data/lake/bus_gps_clean
   ```
3. Compute Free-Flow Speeds & Historical Profiles:
   ```bash
   docker exec hcmc-spark-master spark-submit /opt/spark-apps/pipelines/batch/compute_baselines.py \
     --input /opt/spark-apps/data/lake/bus_gps_clean --output /opt/spark-apps/data/baselines
   ```
4. Train & Benchmark Spark MLlib GBT Forecasters (+15m & +30m):
   ```bash
   docker exec hcmc-spark-master spark-submit /opt/spark-apps/pipelines/batch/train_gbt_model.py \
     --lake /opt/spark-apps/data/lake/bus_gps_clean --baselines /opt/spark-apps/data/baselines \
     --models-dir /opt/spark-apps/data/models
   ```
