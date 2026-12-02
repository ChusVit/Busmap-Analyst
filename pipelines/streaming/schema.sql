-- S7.2b PostgreSQL Serving Layer Schema (hcmc_traffic)
DROP TABLE IF EXISTS live_cell_state;
DROP TABLE IF EXISTS cell_state_history;

CREATE TABLE live_cell_state (
    cell_id VARCHAR(32) PRIMARY KEY,
    date_vn VARCHAR(10) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    stream_v_kmh DOUBLE PRECISION NOT NULL,
    stream_v_kmh_pos DOUBLE PRECISION,
    v_ff_kmh DOUBLE PRECISION NOT NULL,
    r_stream DOUBLE PRECISION NOT NULL,
    r_stream_pos DOUBLE PRECISION,
    congestion_level VARCHAR(16) NOT NULL,
    congestion_level_pos VARCHAR(16),
    n_buses INTEGER NOT NULL,
    n_pings INTEGER NOT NULL,
    confidence VARCHAR(16) NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE cell_state_history (
    id BIGSERIAL PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    replay_day VARCHAR(10) NOT NULL,
    cell_id VARCHAR(32) NOT NULL,
    date_vn VARCHAR(10) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    stream_v_kmh DOUBLE PRECISION NOT NULL,
    stream_v_kmh_pos DOUBLE PRECISION,
    v_ff_kmh DOUBLE PRECISION NOT NULL,
    r_stream DOUBLE PRECISION NOT NULL,
    r_stream_pos DOUBLE PRECISION,
    congestion_level VARCHAR(16) NOT NULL,
    congestion_level_pos VARCHAR(16),
    n_buses INTEGER NOT NULL,
    n_pings INTEGER NOT NULL,
    confidence VARCHAR(16) NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_csh_run_day_cell_win
    ON cell_state_history (run_id, replay_day, cell_id, window_start);
