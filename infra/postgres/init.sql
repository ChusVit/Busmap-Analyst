-- ============================================================================
-- HCMC Real-Time Traffic Congestion Platform - PostgreSQL / PostGIS Schema
-- ============================================================================
-- Designed for Lambda Architecture Serving Layer:
--   * Batch Layer writes: corridors, historical_profiles, model_benchmarks
--   * Speed Layer writes: live_corridor_states, congestion_history
-- ============================================================================

CREATE EXTENSION IF NOT EXISTS postgis;

-- 1. Road Corridors / Grid Cells Metadata (Served by 31 HCMC Bus Routes)
CREATE TABLE IF NOT EXISTS corridors (
    corridor_id        VARCHAR(64) PRIMARY KEY,
    name               VARCHAR(255) NOT NULL,
    district           VARCHAR(128) NOT NULL,
    road_class         VARCHAR(64) DEFAULT 'arterial',
    bus_routes         TEXT NOT NULL,                -- Comma-separated route numbers e.g. "1,3,45,93"
    free_flow_speed    DOUBLE PRECISION NOT NULL,    -- P85 speed during 05:00-06:30 (km/h)
    length_km          DOUBLE PRECISION NOT NULL,
    center_lat         DOUBLE PRECISION NOT NULL,
    center_lng         DOUBLE PRECISION NOT NULL,
    coordinates_json   TEXT NOT NULL,                -- GeoJSON LineString coordinates
    geom               GEOMETRY(LineString, 4326),
    is_parade_zone     BOOLEAN DEFAULT FALSE,
    is_metro_feeder    BOOLEAN DEFAULT FALSE,
    created_at         TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_corridors_geom ON corridors USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_corridors_district ON corridors (district);

-- 2. Batch Layer: Historical Speed Profiles (Baseline for RQ2)
CREATE TABLE IF NOT EXISTS historical_profiles (
    id                 BIGSERIAL PRIMARY KEY,
    corridor_id        VARCHAR(64) NOT NULL REFERENCES corridors(corridor_id) ON DELETE CASCADE,
    day_of_week        SMALLINT NOT NULL CHECK (day_of_week BETWEEN 0 AND 6),
    time_slot_15m      SMALLINT NOT NULL CHECK (time_slot_15m BETWEEN 0 AND 95),
    avg_speed_kmh      DOUBLE PRECISION NOT NULL,
    p50_speed_kmh      DOUBLE PRECISION NOT NULL,
    sample_count       INTEGER NOT NULL DEFAULT 0,
    updated_at         TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (corridor_id, day_of_week, time_slot_15m)
);

CREATE INDEX IF NOT EXISTS idx_hist_lookup ON historical_profiles (corridor_id, day_of_week, time_slot_15m);

-- 3. Speed Layer: Latest Real-Time State & Forecasts (+15m, +30m)
CREATE TABLE IF NOT EXISTS live_corridor_states (
    corridor_id        VARCHAR(64) PRIMARY KEY REFERENCES corridors(corridor_id) ON DELETE CASCADE,
    window_end         TIMESTAMPTZ NOT NULL,
    current_speed_kmh  DOUBLE PRECISION NOT NULL,
    speed_ratio        DOUBLE PRECISION NOT NULL,    -- current_speed / free_flow_speed
    congestion_level   VARCHAR(32) NOT NULL,         -- free_flow | moderate | congested | severe
    active_bus_count   INTEGER NOT NULL DEFAULT 0,
    confidence         VARCHAR(16) NOT NULL,         -- high | medium | low (sparsity-aware)
    forecast_15m_speed DOUBLE PRECISION NOT NULL,
    forecast_15m_level VARCHAR(32) NOT NULL,
    forecast_30m_speed DOUBLE PRECISION NOT NULL,
    forecast_30m_level VARCHAR(32) NOT NULL,
    dwell_filtered_cnt INTEGER NOT NULL DEFAULT 0,
    scenario           VARCHAR(32) NOT NULL DEFAULT 'weekday_rush',
    updated_at         TIMESTAMPTZ DEFAULT NOW()
);

-- 4. Time-Series Archive for Trend Charts & Analytics
CREATE TABLE IF NOT EXISTS congestion_history (
    id                 BIGSERIAL PRIMARY KEY,
    corridor_id        VARCHAR(64) NOT NULL REFERENCES corridors(corridor_id) ON DELETE CASCADE,
    recorded_at        TIMESTAMPTZ NOT NULL,
    speed_kmh          DOUBLE PRECISION NOT NULL,
    speed_ratio        DOUBLE PRECISION NOT NULL,
    congestion_level   VARCHAR(32) NOT NULL,
    active_bus_count   INTEGER NOT NULL DEFAULT 0,
    forecast_15m_speed DOUBLE PRECISION,
    forecast_30m_speed DOUBLE PRECISION,
    scenario           VARCHAR(32) NOT NULL DEFAULT 'weekday_rush'
);

CREATE INDEX IF NOT EXISTS idx_history_corridor_time ON congestion_history (corridor_id, recorded_at DESC);
