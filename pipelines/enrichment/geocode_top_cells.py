"""
S4.3 — Reverse-geocode top-50 rank_eligible (non-terminal) congested cells via OSM Nominatim.

Reads:
  - `results/rq1/congestion_by_cell.csv` (filters `rank_eligible == "true"` and `is_terminal_cell == "false"`, top 50)
  - Existing `results/cell_names.csv` (cache; skips API call for already-cached `cell_id`s)

Writes:
  - `results/cell_names.csv`

Rate limit: <= 1 request/s (`sleep(1.1)` between Nominatim HTTP requests).
User-Agent: generic academic app identifier (no personal name or email).
"""
from __future__ import annotations

import csv
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Dict, List

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config

NOMINATIM_URL = "https://nominatim.openstreetmap.org/reverse"
USER_AGENT = "co5135-student-project/1.0"
TOP_N = 50
RATE_LIMIT_SLEEP_SEC = 1.1


def reverse_geocode(lat: float, lng: float) -> Dict[str, str]:
    params = urllib.parse.urlencode({
        "format": "jsonv2",
        "lat": f"{lat:.6f}",
        "lon": f"{lng:.6f}",
        "zoom": "18",
        "addressdetails": "1",
        "accept-language": "vi",
    })
    url = f"{NOMINATIM_URL}?{params}"
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            addr = payload.get("address", {}) or {}
            road = (
                addr.get("road")
                or addr.get("pedestrian")
                or addr.get("highway")
                or addr.get("amenity")
                or addr.get("building")
                or ""
            )
            suburb = (
                addr.get("suburb")
                or addr.get("quarter")
                or addr.get("neighbourhood")
                or addr.get("village")
                or ""
            )
            district = (
                addr.get("city_district")
                or addr.get("county")
                or addr.get("district")
                or addr.get("town")
                or addr.get("city")
                or ""
            )
            return {
                "road": str(road),
                "suburb": str(suburb),
                "city_district": str(district),
                "display_name": str(payload.get("display_name", "")),
                "osm_type": str(payload.get("osm_type", "")),
                "osm_id": str(payload.get("osm_id", "")),
                "geocode_status": "ok",
            }
        except urllib.error.HTTPError as exc:
            if exc.code in (429, 500, 502, 503, 504) and attempt < 2:
                time.sleep(2.5 * (attempt + 1))
                continue
            return {
                "road": "",
                "suburb": "",
                "city_district": "",
                "display_name": "",
                "osm_type": "",
                "osm_id": "",
                "geocode_status": f"http_error_{exc.code}",
            }
        except Exception as exc:
            if attempt < 2:
                time.sleep(2.0 * (attempt + 1))
                continue
            return {
                "road": "",
                "suburb": "",
                "city_district": "",
                "display_name": "",
                "osm_type": "",
                "osm_id": "",
                "geocode_status": f"error_{type(exc).__name__}",
            }
    return {
        "road": "",
        "suburb": "",
        "city_district": "",
        "display_name": "",
        "osm_type": "",
        "osm_id": "",
        "geocode_status": "failed",
    }


def main() -> None:
    t0 = time.time()
    cfg = load_config()
    results_dir = REPO_ROOT / cfg["paths"]["results_dir"]
    in_csv = results_dir / "rq1" / "congestion_by_cell.csv"
    out_csv = results_dir / "cell_names.csv"

    if not in_csv.exists():
        raise FileNotFoundError(f"Missing input {in_csv}; run pipelines/batch/05_rq1_estimation.py first.")

    # Load existing cache if present
    cache: Dict[str, Dict[str, str]] = {}
    if out_csv.exists():
        with out_csv.open("r", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if row.get("geocode_status") == "ok" and row.get("cell_id"):
                    cache[row["cell_id"]] = row

    # Select top-50 rank_eligible non-terminal cells
    eligible: List[Dict[str, str]] = []
    with in_csv.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if row.get("rank_eligible", "").lower() == "true" and row.get("is_terminal_cell", "").lower() == "false":
                eligible.append(row)

    eligible.sort(
        key=lambda x: (-float(x["pct_congested_r_lt_0_6_bus_km"]), -float(x["peak_bus_km"]))
    )
    top_cells = eligible[:TOP_N]
    print(f"[S4.3] Selected top {len(top_cells)} rank_eligible non-terminal cells (cache hits={sum(1 for c in top_cells if c['cell_id'] in cache)}).")

    out_rows: List[Dict[str, str]] = []
    api_calls = 0
    for idx, cell in enumerate(top_cells, start=1):
        cid = cell["cell_id"]
        lat = float(cell["center_lat"])
        lng = float(cell["center_lng"])
        if cid in cache:
            geo = {
                "road": cache[cid].get("road", ""),
                "suburb": cache[cid].get("suburb", ""),
                "city_district": cache[cid].get("city_district", ""),
                "display_name": cache[cid].get("display_name", ""),
                "osm_type": cache[cid].get("osm_type", ""),
                "osm_id": cache[cid].get("osm_id", ""),
                "geocode_status": cache[cid].get("geocode_status", "ok"),
            }
        else:
            if api_calls > 0:
                time.sleep(RATE_LIMIT_SLEEP_SEC)
            geo = reverse_geocode(lat, lng)
            api_calls += 1
            if api_calls % 10 == 0 or api_calls == 1:
                print(f"  [{idx:02d}/{len(top_cells)}] {cid} -> {geo['road']} | {geo['suburb']} | {geo['city_district']} ({geo['geocode_status']})")

        out_rows.append({
            "rank": str(idx),
            "cell_id": cid,
            "center_lat": cell["center_lat"],
            "center_lng": cell["center_lng"],
            "n_peak_slots": cell["n_peak_slots"],
            "peak_bus_km": cell["peak_bus_km"],
            "pct_congested_r_lt_0_6_bus_km": cell["pct_congested_r_lt_0_6_bus_km"],
            "road": geo["road"],
            "suburb": geo["suburb"],
            "city_district": geo["city_district"],
            "display_name": geo["display_name"],
            "osm_type": geo["osm_type"],
            "osm_id": geo["osm_id"],
            "geocode_status": geo["geocode_status"],
        })

    fieldnames = list(out_rows[0].keys())
    with out_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(out_rows)

    ok_cnt = sum(1 for r in out_rows if r["geocode_status"] == "ok")
    print(f"[S4.3] DONE in {time.time() - t0:.2f}s | written={len(out_rows)} | ok={ok_cnt} | api_calls={api_calls} -> {out_csv}")


if __name__ == "__main__":
    main()
