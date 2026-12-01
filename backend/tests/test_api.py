"""Integration tests for FastAPI Serving Layer endpoints."""
from fastapi.testclient import TestClient

from app.main import app


def test_health_and_live_traffic_endpoints():
    with TestClient(app) as client:
        r_health = client.get("/health")
        assert r_health.status_code == 200
        assert r_health.json()["status"] == "ok"

        r_live = client.get("/api/v1/traffic/live")
        assert r_live.status_code == 200
        data = r_live.json()
        assert data["geojson"]["type"] == "FeatureCollection"
        assert len(data["geojson"]["features"]) >= 30

        # Corridor detail endpoint
        r_detail = client.get("/api/v1/traffic/corridors/hcmc_pnt_q1")
        assert r_detail.status_code == 200
        detail = r_detail.json()
        assert detail["corridor"]["corridor_id"] == "hcmc_pnt_q1"
        assert len(detail["trend"]) == 10  # 8 past + 2 forecast points

        # Scenario switch to April 27 Parade
        r_ctrl = client.post(
            "/api/v1/replay/control",
            json={"action": "configure", "scenario": "parade_apr27", "speed_multiplier": 60},
        )
        assert r_ctrl.status_code == 200
        assert r_ctrl.json()["scenario"] == "parade_apr27"

        # Analytics endpoints
        assert client.get("/api/v1/analytics/overview").status_code == 200
        assert client.get("/api/v1/analytics/parade-case-study").status_code == 200
        assert client.get("/api/v1/analytics/model-benchmark").status_code == 200
