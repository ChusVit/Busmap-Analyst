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


def test_history_runs_and_window_uses_same_ping_weighted_kpi_rule():
    """S11.2: Verify /history/runs and /history deduplicate updates & compute ping-weighted KPI."""
    from datetime import datetime, timedelta, timezone
    from sqlalchemy import text
    from app.core.database import SessionLocal, get_db

    ict = timezone(timedelta(hours=7))
    t0 = datetime(2025, 4, 1, 7, 30, tzinfo=ict)
    t1 = datetime(2025, 4, 1, 7, 45, tzinfo=ict)
    ing_old = datetime(2025, 4, 1, 7, 35, tzinfo=ict)
    ing_new = datetime(2025, 4, 1, 7, 46, tzinfo=ict)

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
        db.execute(
            text(
                """
                INSERT INTO cell_state_history
                (run_id, replay_day, cell_id, date_vn, window_start, window_end,
                 stream_v_kmh, v_ff_kmh, r_stream, congestion_level,
                 n_buses, n_pings, confidence, ingested_at, e2e_latency_ms)
                VALUES
                ('test_s112_run', '2025-04-01', 'hcmc_169_148', '2025-04-01', :ws, :we,
                 30.0, 30.0, 1.00, 'free_flow', 2, 10, 'medium', :ing_old, 900.0),
                ('test_s112_run', '2025-04-01', 'hcmc_169_148', '2025-04-01', :ws, :we,
                 12.0, 30.0, 0.40, 'congested', 3, 20, 'high', :ing_new, 950.0),
                ('test_s112_run', '2025-04-01', 'hcmc_170_148', '2025-04-01', :ws, :we,
                 24.0, 30.0, 0.80, 'free_flow', 4, 60, 'high', :ing_new, 960.0)
                """
            ),
            {"ws": t0, "we": t1, "ing_old": ing_old, "ing_new": ing_new},
        )
        with TestClient(app) as client:
            r_runs = client.get("/api/v1/traffic/history/runs")
            assert r_runs.status_code == 200
            runs = r_runs.json()["runs"]
            test_run = next((r for r in runs if r["run_id"] == "test_s112_run"), None)
            assert test_run is not None
            assert test_run["n_windows"] == 1
            assert test_run["date_vn"] == "2025-04-01"

            r_hist = client.get(
                "/api/v1/traffic/history",
                params={"run_id": "test_s112_run", "window_start": t0.isoformat()},
            )
            assert r_hist.status_code == 200
            body = r_hist.json()
            assert body["summary"]["mode"] == "history"
            assert body["summary"]["run_id"] == "test_s112_run"
            assert body["summary"]["n_cells_fresh"] == 2
            # Deduplicated latest update for hcmc_169_148 (12.0 km/h, 20 pings) + hcmc_170_148 (24.0, 60 pings)
            # Ping-weighted avg = (12*20 + 24*60) / (20 + 60) = 1680 / 80 = 21.0
            assert body["summary"]["avg_speed_kmh"] == 21.0
            assert body["summary"]["by_level"] == {"congested": 1, "free_flow": 1}
    finally:
        app.dependency_overrides.pop(get_db, None)
        db.close()
        trans.rollback()
        conn.close()


def test_routes_network_detail_and_vehicles_endpoints():
    """S11.2: Verify /api/v1/routes, /network, /{route_no}, and /{route_no}/vehicles."""
    with TestClient(app) as client:
        r_list = client.get("/api/v1/routes")
        assert r_list.status_code == 200
        body = r_list.json()
        assert "_meta" in body and body["_meta"]["source"]["file"]
        routes = body["routes"]
        assert len(routes) >= 20
        sample_route = next((r["route_no"] for r in routes if r["n_pieces"] > 0), routes[0]["route_no"])

        r_net = client.get("/api/v1/routes/network")
        assert r_net.status_code == 200
        net = r_net.json()
        assert net["type"] == "FeatureCollection"
        assert "_meta" in net and len(net["features"]) > 100
        f0 = net["features"][0]["properties"]
        for k in ("piece_id", "routes", "cell_id", "n_obs", "length_m"):
            assert k in f0

        # Leading-zero normalization check (e.g. "01" -> "1" if route "1" exists)
        r_det = client.get(f"/api/v1/routes/{sample_route}")
        assert r_det.status_code == 200
        det = r_det.json()
        assert det["route"]["route_no"] == sample_route
        assert len(det["hourly_speed"]) > 0

        r_404 = client.get("/api/v1/routes/NON_EXISTENT_9999")
        assert r_404.status_code == 404

        r_veh = client.get(
            f"/api/v1/routes/{sample_route}/vehicles",
            params={"date": "2025-04-01", "window_start": "2025-04-01T07:30:00+07:00"},
        )
        assert r_veh.status_code == 200
        vbody = r_veh.json()
        assert vbody["route_no"] == sample_route
        assert isinstance(vbody["vehicles"], list)
        if vbody["vehicles"]:
            v0 = vbody["vehicles"][0]
            assert "+07:00" in v0["datetime_ict"]
            assert vbody["window_start_epoch"] <= v0["datetime"] < vbody["window_end_epoch"]


def test_action_mode_endpoints_and_forecast_anti_leakage():
    """S11.4: Verify /action/hotspots, /event-30-04, /anomalies, and /forecast anti-leakage guard."""
    with TestClient(app) as client:
        # (a) Hotspots
        r_hs = client.get("/api/v1/action/hotspots")
        assert r_hs.status_code == 200
        hs = r_hs.json()
        assert len(hs["hotspots"]) == 50
        h0 = hs["hotspots"][0]
        assert h0["delay_per_pass_sec"] > 0
        assert isinstance(h0["routes"], list)
        assert h0["center_lat"] is not None

        # (b) Event 30/04
        r_ev = client.get("/api/v1/action/event-30-04")
        assert r_ev.status_code == 200
        ev = r_ev.json()
        assert ev["event_date"] == "2025-04-30"
        assert len(ev["lost_cells"]) > 0
        assert len(ev["surge_cells"]) > 0
        assert len(ev["affected_routes"]) > 0
        assert "polygon" in ev["conclusion"].lower()

        # (c) Anomalies (rule-based)
        r_an = client.get("/api/v1/action/anomalies")
        assert r_an.status_code in (200, 503)
        if r_an.status_code == 200:
            an = r_an.json()
            assert an["n_evaluated_cells"] > 0
            assert an["rule"]["min_buses"] >= 2
            assert an["rule"]["r_drop_threshold"] > 0
            assert "chưa kiểm chứng ngoài" in an["rule_note"].lower()
            for item in an["anomalies"]:
                assert item["n_buses"] >= an["rule"]["min_buses"]
                assert item["r_stream"] < item["hist_r"] - an["rule"]["r_drop_threshold"] + 1e-6

        # (d) Forecast — test split allowed, train split BLOCKED (400)
        r_fc_ok = client.get("/api/v1/action/forecast", params={"date": "2025-04-27", "slot": "08:00"})
        assert r_fc_ok.status_code == 200
        fc = r_fc_ok.json()
        assert fc["split"] == "test"
        assert fc["selected_slot"] == "08:00"
        assert len(fc["cells"]) > 0

        r_fc_train = client.get("/api/v1/action/forecast", params={"date": "2025-04-01"})
        assert r_fc_train.status_code == 400
