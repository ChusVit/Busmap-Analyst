"""Integration tests for S8.1 Serving Layer (real results/*.json, config/project.yaml, Postgres live)."""
from fastapi.testclient import TestClient

from app.main import app


def test_health_and_meta_endpoints():
    with TestClient(app) as client:
        r_health = client.get("/health")
        assert r_health.status_code == 200
        assert r_health.json()["status"] == "ok"

        r_th = client.get("/api/meta/thresholds")
        assert r_th.status_code == 200
        th_body = r_th.json()
        assert th_body["_meta"]["source"]["file"] == "config/project.yaml"
        assert th_body["_meta"]["source"]["config_hash"]
        assert "free_flow_min" in th_body["data"]
        assert "moderate_min" in th_body["data"]
        assert "congested_min" in th_body["data"]
        assert "confidence_high_min_buses" in th_body["data"]

        r_grid = client.get("/api/meta/grid")
        assert r_grid.status_code == 200
        grid_body = r_grid.json()
        assert grid_body["_meta"]["source"]["file"] == "config/project.yaml"
        for k in ("lat_min", "lat_max", "lng_min", "lng_max", "grid_deg_step"):
            assert k in grid_body["data"]


def test_batch_analytics_endpoints_have_meta_source():
    endpoints = [
        "/api/v1/analytics/data-profile",
        "/api/v1/analytics/etl-funnel",
        "/api/v1/analytics/speed-validation",
        "/api/v1/analytics/coverage",
        "/api/v1/analytics/rq1/time-of-day",
        "/api/v1/analytics/rq1/sensitivity",
        "/api/v1/analytics/rq1/top-cells",
        "/api/v1/analytics/rq1/cells-map",
        "/api/v1/analytics/rq2/metrics",
        "/api/v1/analytics/rq2/feature-importance",
        "/api/v1/analytics/rq3/hotspots",
        "/api/v1/analytics/rq4/events",
        "/api/v1/analytics/streaming-metrics",
    ]
    with TestClient(app) as client:
        for ep in endpoints:
            resp = client.get(ep)
            assert resp.status_code == 200, f"Expected 200 for {ep}, got {resp.status_code}: {resp.text[:200]}"
            body = resp.json()
            assert "_meta" in body and "source" in body["_meta"], f"Missing _meta.source in {ep}"
            src = body["_meta"]["source"]
            assert src.get("file"), f"Missing source.file in {ep}"
            assert src.get("git_sha"), f"Missing source.git_sha in {ep}"
            assert src.get("config_hash"), f"Missing source.config_hash in {ep}"


def test_live_endpoint_reads_postgres_with_ict_offset():
    with TestClient(app) as client:
        resp = client.get("/api/v1/traffic/live")
        # Either 200 (when Postgres live_cell_state is populated) or 503 (when empty/down)
        assert resp.status_code in (200, 503)
        if resp.status_code == 200:
            body = resp.json()
            assert body["_meta"]["source"]["file"] == "postgres://hcmc_traffic/live_cell_state"
            assert body["summary"]["n_cells_fresh"] == len(body["cells"])
            assert "n_cells_excluded_stale" in body["summary"]
            assert len(body["cells"]) > 0
            sample = body["cells"][0]
            assert "+07:00" in sample["window_start"]
            assert isinstance(sample["window_start_epoch"], int)


def test_live_endpoint_filters_stale_and_other_date_and_weights_by_pings():
    """S8.1b: Insert fresh, stale (>15m), and other-date rows inside a rolled-back PG transaction."""
    from datetime import datetime, timedelta, timezone
    from sqlalchemy import text
    from app.core.database import SessionLocal, get_db

    ict = timezone(timedelta(hours=7))
    now_utc = datetime.now(timezone.utc)
    conn = SessionLocal.kw["bind"].connect()
    trans = conn.begin()
    db = SessionLocal(bind=conn)

    def _override_db():
        try:
            yield db
        finally:
            pass

    app.dependency_overrides[get_db] = _override_db
    try:
        db.execute(text("DELETE FROM live_cell_state"))
        db.execute(
            text(
                """
                INSERT INTO live_cell_state
                (cell_id, date_vn, window_start, window_end, stream_v_kmh, v_ff_kmh, r_stream,
                 congestion_level, n_buses, n_pings, confidence, ingested_at, e2e_latency_ms)
                VALUES
                (:c1, '2025-04-27', :ws1, :we1, 10.0, 25.0, 0.40, 'congested', 3, 10, 'high', :ing, 1200.0),
                (:c2, '2025-04-27', :ws2, :we2, 22.0, 25.0, 0.88, 'free_flow', 4, 30, 'high', :ing, 1100.0),
                (:c3, '2025-04-27', :ws3, :we3, 35.0, 35.0, 1.00, 'free_flow', 1, 5,  'low',  :ing, 1000.0),
                (:c4, '2025-04-01', :ws4, :we4, 40.0, 40.0, 1.00, 'free_flow', 2, 20, 'medium', :ing, 1000.0)
                """
            ),
            {
                "c1": "hcmc_169_148",
                "ws1": datetime(2025, 4, 27, 9, 45, tzinfo=ict),
                "we1": datetime(2025, 4, 27, 10, 0, tzinfo=ict),
                "c2": "hcmc_170_148",
                "ws2": datetime(2025, 4, 27, 9, 35, tzinfo=ict),
                "we2": datetime(2025, 4, 27, 9, 50, tzinfo=ict),
                "c3": "hcmc_171_148",  # stale: 45 min older than max window_end (10:00)
                "ws3": datetime(2025, 4, 27, 9, 0, tzinfo=ict),
                "we3": datetime(2025, 4, 27, 9, 15, tzinfo=ict),
                "c4": "hcmc_172_148",  # other date (2025-04-01)
                "ws4": datetime(2025, 4, 1, 21, 40, tzinfo=ict),
                "we4": datetime(2025, 4, 1, 21, 55, tzinfo=ict),
                "ing": now_utc,
            },
        )
        with TestClient(app) as client:
            resp = client.get("/api/v1/traffic/live")
            assert resp.status_code == 200
            body = resp.json()
            ids = {c["cell_id"] for c in body["cells"]}
            assert ids == {"hcmc_169_148", "hcmc_170_148"}
            assert body["summary"]["n_cells_fresh"] == 2
            assert body["summary"]["n_cells_excluded_stale"] == 2
            assert body["summary"]["replay_date_vn"] == "2025-04-27"
            # Ping-weighted average: (10.0*10 + 22.0*30) / (10 + 30) = 760 / 40 = 19.0
            assert body["summary"]["avg_speed_kmh"] == 19.0
            assert body["summary"]["by_level"] == {"congested": 1, "free_flow": 1}
    finally:
        app.dependency_overrides.pop(get_db, None)
        db.close()
        trans.rollback()
        conn.close()
