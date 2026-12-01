"""
Smart Bus Trip Planner & Departure-Time Advisor.

Uses the platform's 31 OSM-snapped HCMC bus routes, live/forecasted congestion
profiles (historical + scenario modifiers: Weekday Rush / Parade 27-04 / Heavy Rain),
and dwell-time modeling to tell commuters the EXACT time to leave home so they
arrive on time (or 5-15 minutes early).
"""
from __future__ import annotations

import math
from typing import Any, Dict, List, Optional, Tuple

from app.schemas.traffic import ScenarioType
from app.services.congestion_engine import classify_congestion, historical_profile_ratio
from app.services.hcmc_network import HCMC_CORRIDORS, corridor_center

# Popular HCMC landmarks, universities, hospitals, and transit hubs
HCMC_PLACES: List[Dict[str, Any]] = [
    {"id": "benthanh", "name": "Chợ Bến Thành / Ga Metro Bến Thành (Q1)", "lat": 10.7719, "lng": 106.6981, "district": "Quận 1"},
    {"id": "bachkhoa", "name": "ĐH Bách Khoa TP.HCM (Lý Thường Kiệt, Q10)", "lat": 10.7721, "lng": 106.6579, "district": "Quận 10"},
    {"id": "dhqg", "name": "Làng Đại học Quốc Gia TP.HCM (Thủ Đức)", "lat": 10.8755, "lng": 106.8030, "district": "TP. Thủ Đức"},
    {"id": "tsn", "name": "Sân bay Quốc tế Tân Sơn Nhất (Tân Bình)", "lat": 10.8135, "lng": 106.6630, "district": "Tân Bình"},
    {"id": "bxmt", "name": "Bến xe Miền Tây (Kinh Dương Vương, Bình Tân)", "lat": 10.7395, "lng": 106.6194, "district": "Bình Tân"},
    {"id": "bxas", "name": "Bến xe An Sương (Quận 12 / Hóc Môn)", "lat": 10.8442, "lng": 106.6138, "district": "Quận 12"},
    {"id": "bxmd_cu", "name": "Bến xe Miền Đông cũ (Bình Thạnh)", "lat": 10.8145, "lng": 106.7115, "district": "Bình Thạnh"},
    {"id": "bxmd_moi", "name": "Bến xe Miền Đông mới (TP. Thủ Đức)", "lat": 10.8780, "lng": 106.8135, "district": "TP. Thủ Đức"},
    {"id": "cholon", "name": "Bến xe Chợ Lớn (Quận 5 / Quận 6)", "lat": 10.7514, "lng": 106.6512, "district": "Quận 5"},
    {"id": "hangxanh", "name": "Ngã Tư Hàng Xanh (Bình Thạnh)", "lat": 10.8013, "lng": 106.7115, "district": "Bình Thạnh"},
    {"id": "hoconrua", "name": "Hồ Con Rùa / Phạm Ngọc Thạch (Q3)", "lat": 10.7828, "lng": 106.6952, "district": "Quận 3"},
    {"id": "govap", "name": "Ngã Sáu Gò Vấp (Quang Trung / Nguyễn Oanh)", "lat": 10.8266, "lng": 106.6795, "district": "Gò Vấp"},
    {"id": "quangtrung", "name": "Công viên Phần mềm Quang Trung (Q12)", "lat": 10.8535, "lng": 106.6285, "district": "Quận 12"},
    {"id": "trungson", "name": "KDC Trung Sơn / Lotte Mart Quận 7", "lat": 10.7345, "lng": 106.6885, "district": "Quận 7"},
    {"id": "etowns", "name": "Etown Cộng Hòa (Tân Bình)", "lat": 10.8012, "lng": 106.6420, "district": "Tân Bình"},
    {"id": "binhthai", "name": "Ga Metro Bình Thái (TP. Thủ Đức)", "lat": 10.8325, "lng": 106.7640, "district": "TP. Thủ Đức"},
    {"id": "kcnc", "name": "Khu Công Nghệ Cao / Ga Khu CNC (Thủ Đức)", "lat": 10.8585, "lng": 106.7885, "district": "TP. Thủ Đức"},
    {"id": "nonglam", "name": "Đại học Nông Lâm TP.HCM (Thủ Đức)", "lat": 10.8715, "lng": 106.7920, "district": "TP. Thủ Đức"},
    {"id": "chothuduc", "name": "Chợ Thủ Đức / Vincom Thủ Đức", "lat": 10.8505, "lng": 106.7595, "district": "TP. Thủ Đức"},
    {"id": "ueh", "name": "Đại học Kinh Tế TP.HCM (Quận 10 / Quận 3)", "lat": 10.7612, "lng": 106.6685, "district": "Quận 10"},
    {"id": "vanthanh", "name": "Bến xe Văn Thánh / Landmark 81 (Bình Thạnh)", "lat": 10.7995, "lng": 106.7155, "district": "Bình Thạnh"},
    {"id": "hiepphuoc", "name": "KCN Hiệp Phước / Nhà Bè", "lat": 10.6550, "lng": 106.7290, "district": "Nhà Bè"},
]

PLACE_BY_ID: Dict[str, Dict[str, Any]] = {p["id"]: p for p in HCMC_PLACES}


def _haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2.0 * r * math.asin(math.sqrt(a))


def _flatten_route_coords(segments: List[List[List[float]]]) -> List[Tuple[float, float]]:
    pts: List[Tuple[float, float]] = []
    for seg in segments:
        for lng, lat in seg:
            if not pts or pts[-1] != (lat, lng):
                pts.append((lat, lng))
    return pts


def _polyline_distance_km(pts: List[Tuple[float, float]], i1: int, i2: int) -> float:
    lo, hi = min(i1, i2), max(i1, i2)
    dist = 0.0
    for k in range(lo, hi):
        dist += _haversine_km(pts[k][0], pts[k][1], pts[k + 1][0], pts[k + 1][1])
    return dist


def _format_hhmm(total_minutes: int) -> str:
    m = total_minutes % (24 * 60)
    return f"{m // 60:02d}:{m % 60:02d}"


def _parse_hhmm(hhmm: str) -> int:
    parts = hhmm.strip().split(":")
    h = max(0, min(23, int(parts[0])))
    m = max(0, min(59, int(parts[1]))) if len(parts) > 1 else 0
    return h * 60 + m


def _estimate_speed_at_hour(
    mid_lat: float,
    mid_lng: float,
    target_hour: float,
    scenario: ScenarioType,
) -> Tuple[float, float, str]:
    """Returns (predicted_bus_speed_kmh, free_flow_speed_kmh, nearest_corridor_name)."""
    nearest = min(
        HCMC_CORRIDORS,
        key=lambda c: (corridor_center(c)[0] - mid_lat) ** 2 + (corridor_center(c)[1] - mid_lng) ** 2,
    )
    ratio = historical_profile_ratio(target_hour, nearest.peak_vulnerability)

    # Apply scenario disruption modifier
    if scenario == "parade_apr27" and ((6.0 <= target_hour <= 11.5) or (16.0 <= target_hour <= 21.0)):
        if nearest.is_parade_zone:
            ratio *= 0.48
        else:
            ratio *= 0.80
    elif scenario == "heavy_rain":
        rain_factor = math.exp(-((target_hour - 17.5) ** 2) / 2.8)
        ratio *= 1.0 - 0.25 * rain_factor

    ratio = max(0.22, min(1.0, ratio))
    pred_speed = round(max(6.5, nearest.free_flow_speed * ratio), 1)
    return pred_speed, nearest.free_flow_speed, nearest.name


def plan_bus_trip(
    origin_id: str,
    destination_id: str,
    arrive_by: str,
    early_buffer_min: int,
    scenario: ScenarioType,
    bus_routes_geo: Dict[str, Any],
) -> Dict[str, Any]:
    origin = PLACE_BY_ID.get(origin_id)
    dest = PLACE_BY_ID.get(destination_id)
    if not origin or not dest:
        raise ValueError("Điểm đi hoặc điểm đến không hợp lệ.")
    if origin_id == destination_id:
        raise ValueError("Điểm xuất phát và điểm đến phải khác nhau.")

    arrive_min = _parse_hhmm(arrive_by)
    desired_arrival_min = arrive_min - max(0, early_buffer_min)
    travel_hour = max(5.0, min(22.0, (desired_arrival_min - 35) / 60.0))

    direct_km = _haversine_km(origin["lat"], origin["lng"], dest["lat"], dest["lng"])
    candidates: List[Dict[str, Any]] = []

    for route_no, r_data in bus_routes_geo.items():
        pts = _flatten_route_coords(r_data["segments"])
        if len(pts) < 2:
            continue

        # Closest point on route to Origin & Destination
        o_idx, o_dist = min(
            enumerate(_haversine_km(origin["lat"], origin["lng"], lat, lng) for lat, lng in pts),
            key=lambda x: x[1],
        )
        d_idx, d_dist = min(
            enumerate(_haversine_km(dest["lat"], dest["lng"], lat, lng) for lat, lng in pts),
            key=lambda x: x[1],
        )

        # Skip routes that don't actually bring the passenger closer or are too far away
        total_access_km = o_dist + d_dist
        if total_access_km > max(5.5, direct_km * 0.85):
            continue

        bus_dist_km = max(0.8, _polyline_distance_km(pts, o_idx, d_idx))
        mid_pt = pts[(o_idx + d_idx) // 2]

        # Extract exact ordered segment [lng, lat] from boarding stop -> alighting stop
        if o_idx <= d_idx:
            seg_pts = pts[o_idx : d_idx + 1]
        else:
            seg_pts = list(reversed(pts[d_idx : o_idx + 1]))
        if len(seg_pts) < 2:
            seg_pts = [(origin["lat"], origin["lng"]), (dest["lat"], dest["lng"])]
        path_coords = [[round(lng, 6), round(lat, 6)] for lat, lng in seg_pts]
        walk_origin_coords = [[origin["lng"], origin["lat"]], path_coords[0]]
        walk_dest_coords = [path_coords[-1], [dest["lng"], dest["lat"]]]

        pred_speed, ff_speed, bottleneck_corridor = _estimate_speed_at_hour(
            mid_pt[0], mid_pt[1], travel_hour, scenario
        )
        speed_ratio = pred_speed / max(ff_speed, 1.0)
        congestion_level = classify_congestion(speed_ratio)

        # Realistic component times (minutes)
        walk_to_stop_min = max(2, int(round((min(o_dist, 1.5) / 4.5) * 60)))
        walk_from_stop_min = max(2, int(round((min(d_dist, 1.5) / 4.5) * 60)))
        # If access > 1.5 km, assume short feeder/motorbike transfer at 20 km/h
        transfer_note = None
        if o_dist > 1.5 or d_dist > 1.5:
            extra_km = max(0.0, o_dist - 1.5) + max(0.0, d_dist - 1.5)
            walk_to_stop_min += int(round((extra_km / 20.0) * 60))
            transfer_note = f"Kết hợp trung chuyển ngắn (~{round(total_access_km, 1)} km ra/vào trục chính)"

        wait_min = 6 if congestion_level in ("free_flow", "moderate") else 9
        # Dwell time: ~1 stop per 0.65 km, ~25 seconds per stop
        est_stops = max(2, int(round(bus_dist_km / 0.65)))
        dwell_min = max(2, int(round((est_stops * 25) / 60.0)))

        in_bus_moving_min = (bus_dist_km / pred_speed) * 60.0
        in_bus_total_min = int(round(in_bus_moving_min + dwell_min))

        # Compare against free-flow (05:00 AM) baseline for user insight!
        ff_in_bus_min = int(round((bus_dist_km / max(ff_speed, 12.0)) * 60.0 + dwell_min))
        congestion_delay_min = max(0, in_bus_total_min - ff_in_bus_min)

        total_trip_min = walk_to_stop_min + wait_min + in_bus_total_min + walk_from_stop_min
        leave_home_min = desired_arrival_min - total_trip_min

        # Score favors short access distance + short total trip time
        score = total_trip_min + (total_access_km * 14.0)

        candidates.append(
            {
                "route_no": route_no,
                "route_name": r_data["route_name"],
                "leave_home_at": _format_hhmm(leave_home_min),
                "expected_arrival_at": _format_hhmm(desired_arrival_min),
                "target_arrival_at": _format_hhmm(arrive_min),
                "early_by_min": early_buffer_min,
                "total_duration_min": total_trip_min,
                "bus_distance_km": round(bus_dist_km, 1),
                "access_distance_km": round(total_access_km, 1),
                "predicted_speed_kmh": pred_speed,
                "free_flow_speed_kmh": ff_speed,
                "congestion_level": congestion_level,
                "congestion_delay_min": congestion_delay_min,
                "key_corridor": bottleneck_corridor,
                "transfer_note": transfer_note,
                "path_coordinates": path_coords,
                "walk_origin_coords": walk_origin_coords,
                "walk_dest_coords": walk_dest_coords,
                "breakdown": {
                    "walk_to_stop_min": walk_to_stop_min,
                    "wait_bus_min": wait_min,
                    "in_bus_min": in_bus_total_min,
                    "dwell_included_min": dwell_min,
                    "walk_to_dest_min": walk_from_stop_min,
                },
                "insight": (
                    f"Dự báo kẹt xe tăng thêm +{congestion_delay_min} phút quanh trục {bottleneck_corridor.split('(')[0].strip()} "
                    f"so với lúc thông thoáng ({ff_speed} → {pred_speed} km/h). "
                    f"Nên rời nhà lúc {_format_hhmm(leave_home_min)} để tới sớm {early_buffer_min} phút."
                    if congestion_delay_min >= 4
                    else f"Tuyến di chuyển khá thuận lợi ({pred_speed} km/h). Rời nhà lúc {_format_hhmm(leave_home_min)} để đến nơi lúc {_format_hhmm(desired_arrival_min)}."
                ),
                "_score": score,
            }
        )

    candidates.sort(key=lambda x: x["_score"])
    top_options = []
    for idx, c in enumerate(candidates[:3], 1):
        c.pop("_score", None)
        c["is_recommended"] = idx == 1
        top_options.append(c)

    return {
        "origin": origin,
        "destination": dest,
        "direct_distance_km": round(direct_km, 1),
        "target_arrival_at": _format_hhmm(arrive_min),
        "early_buffer_min": early_buffer_min,
        "scenario": scenario,
        "options": top_options,
    }
