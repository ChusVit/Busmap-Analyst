# Architecture & Methodology — HCMC Traffic Congestion Platform

## 1. Literature & Prior Work Grounding
This platform synthesizes established methodologies in Intelligent Transportation Systems (ITS) and Big Data Engineering:

1. **Public Buses as Floating Car Data (Mobile Probes):**
   - Inspired by the **HCMC Smart Move System (SMS)** (TUMI Lab / VGU / HCMC MCPT) and urban probe-vehicle studies, ~400 daily active public buses provide city-wide arterial coverage without fixed loop-detector installation costs.
2. **Dwell-Time vs. Traffic-Congestion Isolation:**
   - Bus trajectories suffer from *confounding* when vehicles stop to board/alight passengers. Following transit travel-time estimation literature, we explicitly isolate **station dwell time** using telematics signals (`door_up`, `door_down`, `ignition`) combined with spatial proximity to bus stops (OSM / MCPT `buyttphcm.com.vn`), ensuring low speeds at stops do not trigger false-positive congestion alerts.
3. **Free-Flow Speed Ratio & Congestion Indexing:**
   - Rather than raw speed thresholds (which unfairly penalize narrow inner-city streets), each cell/corridor $c$ is normalized against its own **free-flow speed** $v_{\text{ff}}(c)$ (85th percentile speed during `05:00–06:30` weekdays):
     $$r(c, t) = \frac{v(c, t)}{v_{\text{ff}}(c)}$$
   - Thresholds aligned with Milestone 1 & Google Maps traffic semantics:
     - **Free-flow (Green):** $r \ge 0.80$
     - **Moderate (Yellow):** $0.60 \le r < 0.80$
     - **Congested (Orange):** $0.40 \le r < 0.60$ *(matches Milestone 1's `< 0.6x` congestion definition)*
     - **Severe (Red):** $r < 0.40$
4. **Sparsity-Aware Lambda Architecture:**
   - Because only 64% of 15-minute cell windows contain $\ge 2$ buses, the **Speed Layer** (Kafka + Spark Structured Streaming with 15-min sliding window, 5-min slide, and watermark) blends live observations with **spatial neighbor speeds** ($k$-ring neighbors) and the **Batch Layer's historical profile** `(corridor_id, day_of_week, time_slot_15m)` via Bayesian/weighted shrinkage, surfacing explicit `high / medium / low` confidence badges to users.
5. **Spatio-Temporal Short-Term Forecasting (+15m, +30m):**
   - Gradient Boosted Trees (Spark MLlib `GBTRegressor` / `GBTClassifier`) leverage autoregressive lags ($t, t-5, t-15, t-30$), spatial neighbor velocities, temporal harmonics, weather precipitation (Open-Meteo), and event indicators (Parade road closures 24–30 Apr 2025), benchmarked strictly against the **Same-Hour Historical Average** and **Persistence** baselines on a chronological train/test split.

## 2. System Components
- **Data Lake & Batch Layer (`pipelines/batch/`):** PySpark ETL converts 34 GB raw JSON into date-partitioned Snappy Parquet, computes free-flow/historical baselines, and trains GBT forecasting models.
- **Speed Layer (`pipelines/streaming/`):** Chronological Stream Replay Producer publishes JSON telemetry to Apache Kafka (`bus-gps-raw`); Spark Structured Streaming aggregates 15-min sliding windows (5-min slide), scores +15m/+30m forecasts, and sinks to PostgreSQL/PostGIS & Redis.
- **Serving Layer (`backend/`):** Clean-architecture FastAPI service exposing REST GeoJSON endpoints, Analytics/Case-Study APIs, Replay Controls, and low-latency WebSocket push (`/ws/traffic`).
- **Presentation Layer (`frontend/`):** React + TypeScript + MapLibre GL JS Google Maps-style live traffic viewer with `Now / +15m / +30m` horizon switching, live bus probes, corridor trend drawer, and Insights Dashboard.
