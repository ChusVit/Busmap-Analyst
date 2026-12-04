"""
Action Mode Serving Routes (S11.4 — Tab "Hành động").
  - GET /api/v1/action/hotspots        (a) RQ3 top-50 delay/pass hotspots + peak hour + routes
  - GET /api/v1/action/event-30-04     (b) RQ4 detour lost/surge cells + polygon + affected routes + conclusion
  - GET /api/v1/action/anomalies       (c) Rule-based live/history anomaly alerts (r < hist_r - threshold, n_buses >= 2)
  - GET /api/v1/action/forecast        (d, P1) +15/+30 min GBT forecast STRICTLY for test-set date 2025-04-27
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd
import pyarrow.dataset as ds
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from app.api.routes_traffic import get_history_window, get_live_traffic
from app.core.database import get_db
from app.services.analytics_service import (
    REPO_ROOT,
    RESULTS_DIR,
    get_cell_names_map,
    get_project_config,
    load_result_csv,
    load_result_json,
    make_source_meta,
)

router = APIRouter(prefix="/api/v1/action", tags=["Action Mode"])

ICT = timezone(timedelta(hours=7))


def _cell_center(cell_id: str, cfg: Dict[str, Any]) -> Tuple[Optional[float], Optional[float]]:
    parts = cell_id.split("_")
    if len(parts) < 3:
        return None, None
    try:
        row = int(parts[-2])
        col = int(parts[-1])
    except ValueError:
        return None, None
    sp = cfg["spatial"]
    step = float(sp["grid_deg_step"])
    lat = float(sp["lat_min"]) + (row + 0.5) * step
    lng = float(sp["lng_min"]) + (col + 0.5) * step
    return round(lat, 6), round(lng, 6)


def _cell_label(cell_id: str, names: Dict[str, Dict[str, Any]], fallback_road: str = "", fallback_suburb: str = "") -> str:
    info = names.get(cell_id)
    if info:
        parts = [str(info.get(k) or "").strip() for k in ("road", "ward", "district")]
        parts = [p for p in parts if p]
        if parts:
            return ", ".join(parts)
        if info.get("display_name"):
            return str(info["display_name"])
    fb = ", ".join(p for p in (fallback_road.strip(), fallback_suburb.strip()) if p)
    return fb or cell_id


def _route_sort_key(rn: str) -> Tuple[int, str]:
    digits = ""
    for ch in rn:
        if ch.isdigit():
            digits += ch
        else:
            break
    return (int(digits) if digits else 99999, rn)


@lru_cache(maxsize=1)
def _get_cell_routes_map() -> Dict[str, List[str]]:
    path = RESULTS_DIR / "routes" / "route_network.geojson"
    if not path.exists():
        return {}
    gj = json.loads(path.read_text(encoding="utf-8"))
    mapping: Dict[str, Set[str]] = defaultdict(set)
    for feat in gj.get("features", []):
        props = feat.get("properties") or {}
        cid = str(props.get("cell_id") or "")
        if not cid:
            continue
        for r in props.get("routes") or []:
            mapping[cid].add(str(r))
    return {cid: sorted(rs, key=_route_sort_key) for cid, rs in mapping.items()}


@lru_cache(maxsize=1)
def _get_hist_r_lookup() -> Dict[Tuple[str, str, int], float]:
    """Returns `(cell_id, day_type, slot_15m) -> hist_r` from batch baselines."""
    cfg = get_project_config()
    base_dir = REPO_ROOT / cfg["paths"]["baselines_dir"]
    hp_dir = base_dir / "hist_profile"
    ff_dir = base_dir / "free_flow"
    if not hp_dir.exists() or not ff_dir.exists():
        return {}

    ff_pdf = ds.dataset(str(ff_dir), format="parquet").to_table(columns=["cell_id", "v_ff_kmh"]).to_pandas()
    ff_map = {str(r["cell_id"]): float(r["v_ff_kmh"]) for _, r in ff_pdf.iterrows() if pd.notna(r["v_ff_kmh"]) and float(r["v_ff_kmh"]) > 0}

    hp_pdf = ds.dataset(str(hp_dir), format="parquet").to_table(
        columns=["cell_id", "day_type", "slot_15m", "v_hist_median_kmh"]
    ).to_pandas()

    lookup: Dict[Tuple[str, str, int], float] = {}
    for _, row in hp_pdf.iterrows():
        if pd.isna(row["v_hist_median_kmh"]):
            continue
        cid = str(row["cell_id"])
        vff = ff_map.get(cid)
        if not vff:
            continue
        lookup[(cid, str(row["day_type"]), int(row["slot_15m"]))] = float(row["v_hist_median_kmh"]) / vff
    return lookup


def _date_to_day_type(date_vn: str, cfg: Dict[str, Any]) -> str:
    cal = cfg.get("calendar", {})
    comp = {c["date"] for c in cal.get("compensatory_workdays", [])}
    if date_vn in comp:
        return "weekday"
    holidays = {h["date"] for h in cal.get("public_holidays", [])}
    if date_vn in holidays:
        return "sun_holiday"
    dt = datetime.strptime(date_vn, "%Y-%m-%d")
    wd = dt.weekday()  # 0=Mon..6=Sun
    if wd == 5:
        return "sat"
    if wd == 6:
        return "sun_holiday"
    return "weekday"


@router.get("/hotspots")
def get_action_hotspots() -> Dict[str, Any]:
    cfg = get_project_config()
    names = get_cell_names_map()
    rows = load_result_csv("rq3/top50_by_delay_per_pass_primary_ff.csv")["rows"]
    peak_res = load_result_json("rq3/hotspot_peak_hours.json")
    peak_by_cell = peak_res["data"]["by_cell"]
    cell_routes = _get_cell_routes_map()

    items: List[Dict[str, Any]] = []
    for r in rows:
        cid = str(r["cell_id"])
        pk = peak_by_cell.get(cid, {})
        routes = pk.get("routes") if isinstance(pk.get("routes"), list) else cell_routes.get(cid, [])
        lat, lng = _cell_center(cid, cfg)
        items.append(
            {
                "rank": int(r["rank"]),
                "cell_id": cid,
                "label": _cell_label(cid, names, str(r.get("road") or ""), str(r.get("suburb") or "")),
                "delay_per_pass_sec": round(float(r["delay_per_pass_sec"]), 1),
                "total_delay_bus_hours": round(float(r["total_delay_bus_hours"]), 1),
                "n_passes": int(float(r["n_passes"])),
                "v_ff_kmh": round(float(r["v_ff_kmh"]), 1),
                "ff_source": str(r.get("ff_source") or "free_flow_hours"),
                "routes": routes,
                "n_routes": len(routes),
                "peak_hour_label": pk.get("peak_hour_label"),
                "peak_hour_pct_congested": pk.get("peak_hour_pct_congested"),
                "peak_hour_mean_r": pk.get("peak_hour_mean_r"),
                "center_lat": lat,
                "center_lng": lng,
            }
        )

    return {
        "_meta": {
            "source": make_source_meta("results/rq3/hotspot_peak_hours.json"),
            "row_count": len(items),
        },
        "hotspots": items,
    }


@router.get("/event-30-04")
def get_action_event_30_04(
    event_date: str = Query("2025-04-30", description="Parade event date (default 2025-04-30)"),
) -> Dict[str, Any]:
    cfg = get_project_config()
    names = get_cell_names_map()
    cell_routes = _get_cell_routes_map()

    lost_all = load_result_csv("rq4/detour_lost_cells.csv")["rows"]
    surge_all = load_result_csv("rq4/detour_surge_cells.csv")["rows"]
    rq4 = load_result_json("rq4/rq4_summary.json")["data"]

    available_dates = sorted({str(r["event_date"]) for r in lost_all})
    if event_date not in available_dates and available_dates:
        raise HTTPException(status_code=400, detail=f"Unknown event_date '{event_date}'; valid: {available_dates}")

    def _enrich(rows: List[Dict[str, Any]], kind: str) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        for r in rows:
            if str(r.get("event_date")) != event_date:
                continue
            cid = str(r["cell_id"])
            lat, lng = _cell_center(cid, cfg)
            routes = cell_routes.get(cid, [])
            out.append(
                {
                    "cell_id": cid,
                    "kind": kind,
                    "label": _cell_label(cid, names, str(r.get("road") or ""), str(r.get("suburb") or "")),
                    "zone": str(r.get("zone") or ""),
                    "dist_to_polygon_km": round(float(r.get("dist_to_polygon_km") or 0.0), 2),
                    "treat_avg_passes": round(float(r.get("treat_avg_passes") or 0.0), 1),
                    "ctrl_avg_passes": round(float(r.get("ctrl_avg_passes") or 0.0), 1),
                    "pct_change": round(float(r.get("pct_change") or 0.0), 1),
                    "routes": routes,
                    "center_lat": lat,
                    "center_lng": lng,
                }
            )
        return out

    lost_cells = _enrich(lost_all, "lost")
    surge_cells = _enrich(surge_all, "surge")

    route_impact: Dict[str, Dict[str, int]] = defaultdict(lambda: {"lost_cells": 0, "surge_cells": 0})
    for c in lost_cells:
        for rn in c["routes"]:
            route_impact[rn]["lost_cells"] += 1
    for c in surge_cells:
        for rn in c["routes"]:
            route_impact[rn]["surge_cells"] += 1

    affected_routes = [
        {
            "route_no": rn,
            "lost_cells": counts["lost_cells"],
            "surge_cells": counts["surge_cells"],
            "total_affected_cells": counts["lost_cells"] + counts["surge_cells"],
        }
        for rn, counts in sorted(
            route_impact.items(),
            key=lambda kv: (-(kv[1]["lost_cells"] + kv[1]["surge_cells"]), _route_sort_key(kv[0])),
        )
    ]

    gate = rq4.get("gate_detour_spatial_concentration", {})
    drops = gate.get("polygon_pass_drop_pct_all_4_events_total_a_plus_b", [])
    pct_in_core = gate.get("non_holiday_events_pct_in_polygon_or_ring")
    n_core = gate.get("non_holiday_events_lost_in_polygon_or_ring")
    n_tot = gate.get("non_holiday_events_lost_total_a_plus_b")
    drop_30_04 = drops[-1] if drops else None

    conclusion = (
        f"Lượt xe buýt trong polygon cấm đường Quận 1 giảm {drop_30_04}% ngày 30/04 "
        f"(và {min(drops):.2f}% đến {max(drops):.2f}% qua 4 ngày diễu binh); "
        f"{pct_in_core}% ô mất lượt ({n_core}/{n_tot} ở 3 sự kiện không lễ) tập trung tại polygon và vành đai 1 km."
        if drop_30_04 is not None and pct_in_core is not None
        else "Dữ liệu phân luồng lễ 30/04 từ results/rq4/rq4_summary.json."
    )

    return {
        "_meta": {
            "source": make_source_meta("results/rq4/rq4_summary.json"),
            "row_count": len(lost_cells) + len(surge_cells),
        },
        "event_date": event_date,
        "available_dates": available_dates,
        "parade_polygon": cfg.get("calendar", {}).get("parade_closure_polygon_wgs84", []),
        "conclusion": conclusion,
        "lost_cells": lost_cells,
        "surge_cells": surge_cells,
        "affected_routes": affected_routes,
    }


@router.get("/anomalies")
def get_action_anomalies(
    run_id: Optional[str] = Query(None, description="Optional history run_id; omit for live_cell_state"),
    window_start: Optional[str] = Query(None, description="Required when run_id is set"),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    cfg = get_project_config()
    srv = cfg["serving"]
    r_drop_thr = float(srv.get("anomaly_r_drop_threshold", 0.25))
    min_buses = int(srv.get("anomaly_min_buses", 2))
    top_k = int(srv.get("anomaly_top_k", 10))

    if run_id and window_start:
        traffic = get_history_window(run_id=run_id, window_start=window_start, db=db)
    else:
        traffic = get_live_traffic(db=db)

    summary = traffic["summary"]
    ws_iso = summary.get("latest_window_start")
    date_vn = str(summary.get("replay_date_vn") or "")
    if not ws_iso or not date_vn:
        return {
            "_meta": traffic["_meta"],
            "rule": {"min_buses": min_buses, "r_drop_threshold": r_drop_thr, "top_k": top_k},
            "rule_note": "Cảnh báo theo luật (r < hist_r − ngưỡng, n_buses ≥ 2), chưa kiểm chứng ngoài.",
            "anomalies": [],
        }

    ws_dt = datetime.fromisoformat(ws_iso).astimezone(ICT)
    slot_15m = ws_dt.hour * 4 + (ws_dt.minute // 15)
    day_type = _date_to_day_type(date_vn, cfg)

    hist_lookup = _get_hist_r_lookup()
    cell_routes = _get_cell_routes_map()

    anomalies: List[Dict[str, Any]] = []
    n_evaluated = 0
    for c in traffic["cells"]:
        nb = int(c["n_buses"])
        if nb < min_buses:
            continue
        cid = str(c["cell_id"])
        hist_r = hist_lookup.get((cid, day_type, slot_15m))
        if hist_r is None:
            continue
        n_evaluated += 1
        r_now = float(c["r_stream"])
        delta_r = r_now - hist_r
        if r_now < (hist_r - r_drop_thr):
            lat, lng = _cell_center(cid, cfg)
            anomalies.append(
                {
                    "cell_id": cid,
                    "label": c.get("cell_label") or cid,
                    "routes": cell_routes.get(cid, []),
                    "r_stream": round(r_now, 3),
                    "hist_r": round(hist_r, 3),
                    "delta_r": round(delta_r, 3),
                    "stream_v_kmh": round(float(c["stream_v_kmh"]), 1),
                    "v_ff_kmh": round(float(c["v_ff_kmh"]), 1),
                    "n_buses": nb,
                    "n_pings": int(c["n_pings"]),
                    "center_lat": lat,
                    "center_lng": lng,
                }
            )

    anomalies.sort(key=lambda x: (x["delta_r"], x["r_stream"]))
    top_anomalies = anomalies[:top_k]

    return {
        "_meta": {
            "source": make_source_meta("data/lake/baselines/hist_profile + traffic_window"),
            "row_count": len(top_anomalies),
        },
        "window_start": ws_iso,
        "date_vn": date_vn,
        "day_type": day_type,
        "slot_15m": slot_15m,
        "n_evaluated_cells": n_evaluated,
        "n_total_anomalies": len(anomalies),
        "rule": {
            "min_buses": min_buses,
            "r_drop_threshold": r_drop_thr,
            "top_k": top_k,
        },
        "rule_note": (
            f"Cảnh báo theo luật (n_buses ≥ {min_buses} và r < hist_r cùng slot − {r_drop_thr:.2f}), "
            "chưa kiểm chứng ngoài."
        ),
        "anomalies": top_anomalies,
    }


@router.get("/forecast")
def get_action_forecast(
    date: str = Query("2025-04-27", description="Test-split date YYYY-MM-DD (only 2025-04-27 supported)"),
    slot: Optional[str] = Query(None, description="15-min slot HH:MM ICT (e.g. 08:00)"),
) -> Dict[str, Any]:
    cfg = get_project_config()
    test_start = str(cfg["splits"]["test_start"])
    test_end = str(cfg["splits"]["test_end"])
    if not (test_start <= date <= test_end):
        raise HTTPException(
            status_code=400,
            detail=f"Anti-leakage guard: forecast is ONLY permitted for test-split dates [{test_start}..{test_end}], not {date}.",
        )

    res = load_result_json(f"rq2/forecast_{date}.json")
    data = res["data"]
    slots: List[str] = data.get("slots", [])
    if not slots:
        raise HTTPException(status_code=404, detail=f"No forecast slots available for {date}")

    chosen_slot = slot if (slot and slot in data["by_slot"]) else slots[0]
    names = get_cell_names_map()

    cells_out: List[Dict[str, Any]] = []
    for c in data["by_slot"][chosen_slot]:
        cid = str(c["cell_id"])
        lat, lng = _cell_center(cid, cfg)
        cells_out.append(
            {
                **c,
                "label": _cell_label(cid, names),
                "center_lat": lat,
                "center_lng": lng,
            }
        )

    return {
        "_meta": {
            "source": make_source_meta(f"results/rq2/forecast_{date}.json"),
            "row_count": len(cells_out),
        },
        "date_vn": date,
        "split": data["split"],
        "selected_slot": chosen_slot,
        "available_slots": slots,
        "summary": data["summary"],
        "cells": cells_out,
    }
