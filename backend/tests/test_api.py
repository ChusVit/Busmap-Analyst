"""Integration tests for Phase 0 Serving Layer (zero simulation; returns 503 until results exist)."""
from fastapi.testclient import TestClient

from app.main import app


def test_health_and_ungenerated_endpoints_return_503():
    with TestClient(app) as client:
        r_health = client.get("/health")
        assert r_health.status_code == 200
        assert r_health.json()["status"] == "ok"

        for endpoint in [
            "/api/v1/traffic/live",
            "/api/v1/replay/status",
            "/api/v1/analytics/data-profile",
            "/api/v1/analytics/etl-funnel",
            "/api/v1/analytics/coverage",
            "/api/v1/analytics/rq1/time-of-day",
            "/api/v1/analytics/rq2/metrics",
            "/api/v1/analytics/rq3/hotspots",
            "/api/v1/analytics/rq4/events",
            "/api/v1/analytics/streaming-metrics",
        ]:
            resp = client.get(endpoint)
            assert resp.status_code == 503, f"Expected 503 for {endpoint}, got {resp.status_code}"
            assert "results not generated yet" in resp.json()["detail"]
