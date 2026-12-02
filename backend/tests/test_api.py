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
            assert len(body["cells"]) > 0
            sample = body["cells"][0]
            assert "+07:00" in sample["window_start"]
            assert isinstance(sample["window_start_epoch"], int)
