"""
Real-Time Stream Replay Manager & WebSocket Broadcaster.
Runs a background async loop simulating the Kafka -> Spark Structured Streaming -> Serving Layer
dataflow, persists corridor states to PostgreSQL/SQLite, and pushes live GeoJSON updates
to all connected map clients.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from fastapi import WebSocket
from sqlalchemy.orm import Session

from app.core.database import SessionLocal
from app.models.traffic import CongestionHistory, Corridor, LiveCorridorState
from app.schemas.traffic import BusProbeDTO, CorridorMetricDTO, ReplayStatusDTO, ScenarioType
from app.services.congestion_engine import CongestionEngine
from app.services.hcmc_network import CORRIDOR_MAP, HCMC_CORRIDORS, corridor_center

logger = logging.getLogger(__name__)
VN_TZ = timezone(timedelta(hours=7))


class ReplayManager:
    def __init__(self) -> None:
        self.engine = CongestionEngine()
        self.is_playing: bool = True
        self.speed_multiplier: int = 30
        self.scenario: ScenarioType = "weekday_rush"
        self.sim_hour: float = 17.25  # Start right as HCMC evening rush intensifies (17:15)

        self.records_processed: int = 128_400
        self.throughput_rps: int = 420
        self.dwell_filtered_total: int = 17_960
        self.swapped_coords_fixed: int = 2_568

        self.latest_metrics: List[CorridorMetricDTO] = []
        self.latest_buses: List[BusProbeDTO] = []
        self._bus_routes_geo: Dict[str, Any] = self._load_bus_routes_geo()
        self._ws_clients: Set[WebSocket] = set()
        self._task: Optional[asyncio.Task] = None

    @staticmethod
    def _load_bus_routes_geo() -> Dict[str, Any]:
        p = Path(__file__).resolve().parent / "hcmc_bus_routes_snapped.json"
        if p.exists():
            return json.loads(p.read_text(encoding="utf-8"))
        return {}

    def seed_corridors(self, db: Session) -> None:
        """Idempotently seeds the 22 HCMC bus-served arterial corridors into the database."""
        existing = {row[0] for row in db.query(Corridor.corridor_id).all()}
        for spec in HCMC_CORRIDORS:
            if spec.corridor_id in existing:
                continue
            c_lat, c_lng = corridor_center(spec)
            db.add(
                Corridor(
                    corridor_id=spec.corridor_id,
                    name=spec.name,
                    district=spec.district,
                    road_class="arterial",
                    bus_routes=",".join(spec.bus_routes),
                    free_flow_speed=spec.free_flow_speed,
                    length_km=spec.length_km,
                    center_lat=c_lat,
                    center_lng=c_lng,
                    coordinates_json=json.dumps(spec.coordinates),
                    is_parade_zone=spec.is_parade_zone,
                    is_metro_feeder=spec.is_metro_feeder,
                )
            )
        db.commit()

    def bootstrap_initial_frame(self) -> None:
        """Computes and persists an initial snapshot synchronously at startup."""
        with SessionLocal() as db:
            self.seed_corridors(db)
        self._tick_sync(step_minutes=0.5)

    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def register_ws(self, ws: WebSocket) -> None:
        await ws.accept()
        self._ws_clients.add(ws)
        await ws.send_json(self.build_live_payload())

    def unregister_ws(self, ws: WebSocket) -> None:
        self._ws_clients.discard(ws)

    def configure(
        self,
        action: str,
        speed_multiplier: Optional[int] = None,
        scenario: Optional[ScenarioType] = None,
        sim_hour: Optional[float] = None,
    ) -> ReplayStatusDTO:
        if action == "play":
            self.is_playing = True
        elif action == "pause":
            self.is_playing = False
        elif action == "reset":
            self.sim_hour = 7.25 if self.scenario == "parade_apr27" else 17.25
            self.is_playing = True

        if speed_multiplier is not None:
            self.speed_multiplier = speed_multiplier
        if scenario is not None and scenario != self.scenario:
            self.scenario = scenario
            # Jump to the most illustrative hour for each scenario
            if scenario == "parade_apr27":
                self.sim_hour = 8.0
            elif scenario == "heavy_rain":
                self.sim_hour = 17.5
            else:
                self.sim_hour = 17.25
        if sim_hour is not None:
            self.sim_hour = sim_hour

        self._tick_sync(step_minutes=0.25)
        return self.get_status()

    async def _run_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(2.0)
                if self.is_playing:
                    step_mins = (self.speed_multiplier / 30.0) * 1.5
                    self.sim_hour = 5.0 + ((self.sim_hour - 5.0 + step_mins / 60.0) % 17.0)
                    self._tick_sync(step_minutes=step_mins)
                    await self.broadcast_current_state()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Replay loop error: %s", exc)

    def _tick_sync(self, step_minutes: float) -> None:
        metrics, buses, stats = self.engine.step(
            sim_hour=self.sim_hour,
            scenario=self.scenario,
            step_minutes=step_minutes,
        )
        self.latest_metrics = metrics
        self.latest_buses = buses
        self.records_processed += stats["records_batch"]
        self.throughput_rps = int(stats["records_batch"] * max(1, self.speed_multiplier // 10))
        self.dwell_filtered_total += stats["dwell_filtered"]
        self.swapped_coords_fixed += stats["swapped_fixed"]

        # Persist to DB Serving Layer
        now_utc = datetime.now(timezone.utc)
        try:
            with SessionLocal() as db:
                for m in metrics:
                    existing = db.get(LiveCorridorState, m.corridor_id)
                    if existing is None:
                        existing = LiveCorridorState(corridor_id=m.corridor_id)
                        db.add(existing)
                    existing.window_end = now_utc
                    existing.current_speed_kmh = m.current_speed_kmh
                    existing.speed_ratio = m.speed_ratio
                    existing.congestion_level = m.congestion_level
                    existing.active_bus_count = m.active_bus_count
                    existing.confidence = m.confidence
                    existing.forecast_15m_speed = m.forecast_15m_speed
                    existing.forecast_15m_level = m.forecast_15m_level
                    existing.forecast_30m_speed = m.forecast_30m_speed
                    existing.forecast_30m_level = m.forecast_30m_level
                    existing.dwell_filtered_cnt = m.dwell_filtered_cnt
                    existing.scenario = self.scenario
                    existing.updated_at = now_utc

                    db.add(
                        CongestionHistory(
                            corridor_id=m.corridor_id,
                            recorded_at=now_utc,
                            speed_kmh=m.current_speed_kmh,
                            speed_ratio=m.speed_ratio,
                            congestion_level=m.congestion_level,
                            active_bus_count=m.active_bus_count,
                            forecast_15m_speed=m.forecast_15m_speed,
                            forecast_30m_speed=m.forecast_30m_speed,
                            scenario=self.scenario,
                        )
                    )
                db.commit()
        except Exception as exc:
            logger.warning("DB persistence skipped during tick: %s", exc)

    async def broadcast_current_state(self) -> None:
        if not self._ws_clients:
            return
        payload = self.build_live_payload()
        stale: List[WebSocket] = []
        for ws in list(self._ws_clients):
            try:
                await ws.send_json(payload)
            except Exception:
                stale.append(ws)
        for ws in stale:
            self._ws_clients.discard(ws)

    def get_status(self) -> ReplayStatusDTO:
        hh = int(self.sim_hour)
        mm = int((self.sim_hour - hh) * 60)
        date_str = "2025-04-27" if self.scenario == "parade_apr27" else (
            "2025-04-18" if self.scenario == "heavy_rain" else "2025-04-15"
        )
        congested = sum(1 for m in self.latest_metrics if m.congestion_level in ("congested", "severe"))
        severe = sum(1 for m in self.latest_metrics if m.congestion_level == "severe")
        avg_spd = (
            round(sum(m.current_speed_kmh for m in self.latest_metrics) / len(self.latest_metrics), 1)
            if self.latest_metrics
            else 0.0
        )
        return ReplayStatusDTO(
            is_playing=self.is_playing,
            speed_multiplier=self.speed_multiplier,
            scenario=self.scenario,
            sim_time_vn=f"{date_str} {hh:02d}:{mm:02d} ICT",
            sim_hour=round(self.sim_hour, 2),
            records_processed=self.records_processed,
            throughput_rps=self.throughput_rps,
            dwell_filtered_total=self.dwell_filtered_total,
            swapped_coords_fixed=self.swapped_coords_fixed,
            active_buses_total=len(self.latest_buses),
            congested_corridors=congested,
            severe_corridors=severe,
            avg_city_speed_kmh=avg_spd,
        )

    def build_geojson(self, route_filter: Optional[str] = None) -> Dict[str, Any]:
        # When a specific bus route is selected, render its SINGLE 100% continuous,
        # zero-gap, zero-branch OSM path (split into contiguous segments inheriting live
        # congestion state from the nearest monitored corridor).
        if route_filter and route_filter in self._bus_routes_geo and self.latest_metrics:
            r_data = self._bus_routes_geo[route_filter]
            features = []
            for idx, seg_coords in enumerate(r_data["segments"], 1):
                mid = seg_coords[len(seg_coords) // 2]
                # Find nearest monitored corridor to inherit live traffic metrics
                nearest = min(
                    self.latest_metrics,
                    key=lambda m: (m.center_lng - mid[0]) ** 2 + (m.center_lat - mid[1]) ** 2,
                )
                props = nearest.model_dump()
                props["name"] = f"Tuyến {route_filter} ({r_data['route_name']}) — Đoạn {idx}/{len(r_data['segments'])}"
                props["length_km"] = round(r_data["length_km"] / len(r_data["segments"]), 2)
                props["bus_routes"] = [route_filter]
                props["center_lng"] = mid[0]
                props["center_lat"] = mid[1]
                features.append(
                    {
                        "type": "Feature",
                        "id": f"route_{route_filter}_seg_{idx}",
                        "geometry": {
                            "type": "LineString",
                            "coordinates": seg_coords,
                        },
                        "properties": props,
                    }
                )
            return {"type": "FeatureCollection", "features": features}

        features = []
        for m in self.latest_metrics:
            if route_filter and route_filter not in m.bus_routes:
                continue
            spec = CORRIDOR_MAP[m.corridor_id]
            features.append(
                {
                    "type": "Feature",
                    "id": m.corridor_id,
                    "geometry": {
                        "type": "LineString",
                        "coordinates": [list(pt) for pt in spec.coordinates],
                    },
                    "properties": m.model_dump(),
                }
            )
        return {"type": "FeatureCollection", "features": features}

    def build_live_payload(self) -> Dict[str, Any]:
        return {
            "type": "traffic_update",
            "replay": self.get_status().model_dump(),
            "geojson": self.build_geojson(),
            "buses": [b.model_dump() for b in self.latest_buses],
        }


replay_manager = ReplayManager()
