"""
Geographically accurate, OpenStreetMap road-snapped Ho Chi Minh City arterial
corridors covering ALL 31 representative bus routes in HCMC_BUS_GPS_DATASET_ver_1.pdf.

Polylines are snapped to actual OSM street geometries via OSRM
(see `pipelines/enrichment/snap_corridors_osrm.py`), ensuring exact alignment
with intersections, roundabouts, and road curves at every zoom level.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Tuple


@dataclass(frozen=True)
class CorridorSpec:
    corridor_id: str
    name: str
    district: str
    bus_routes: Tuple[str, ...]
    free_flow_speed: float
    length_km: float
    coordinates: Tuple[Tuple[float, float], ...]  # ([lng, lat], ...)
    neighbors: Tuple[str, ...]
    is_parade_zone: bool = False
    is_metro_feeder: bool = False
    peak_vulnerability: float = 0.65


def _load_snapped_corridors() -> List[CorridorSpec]:
    data_file = Path(__file__).resolve().parent / "hcmc_corridors_snapped.json"
    raw_items = json.loads(data_file.read_text(encoding="utf-8"))
    specs: List[CorridorSpec] = []
    for item in raw_items:
        specs.append(
            CorridorSpec(
                corridor_id=item["corridor_id"],
                name=item["name"],
                district=item["district"],
                bus_routes=tuple(item["bus_routes"]),
                free_flow_speed=float(item["free_flow_speed"]),
                length_km=float(item["length_km"]),
                coordinates=tuple((float(pt[0]), float(pt[1])) for pt in item["coordinates"]),
                neighbors=tuple(item.get("neighbors", [])),
                is_parade_zone=bool(item.get("is_parade_zone", False)),
                is_metro_feeder=bool(item.get("is_metro_feeder", False)),
                peak_vulnerability=float(item.get("peak_vulnerability", 0.7)),
            )
        )
    return specs


HCMC_CORRIDORS: List[CorridorSpec] = _load_snapped_corridors()
CORRIDOR_MAP: Dict[str, CorridorSpec] = {c.corridor_id: c for c in HCMC_CORRIDORS}


def corridor_center(spec: CorridorSpec) -> Tuple[float, float]:
    """Returns (center_lat, center_lng) for map centering & markers."""
    mid = spec.coordinates[len(spec.coordinates) // 2]
    return (mid[1], mid[0])
