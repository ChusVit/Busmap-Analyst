"""
Data Enrichment Script: Fetches HCMC bus stop coordinates from OpenStreetMap
via Overpass API to support dwell-time confounding isolation (30m radius stop check).
"""
import argparse
import json
from pathlib import Path
import requests

OVERPASS_URL = "https://overpass-api.de/api/interpreter"
QUERY = """
[out:json][timeout:60];
(
  node["highway"="bus_stop"](10.65,106.55,10.90,106.85);
);
out body;
"""


def fetch_bus_stops(output_path: Path) -> None:
    resp = requests.post(OVERPASS_URL, data={"data": QUERY}, timeout=90)
    resp.raise_for_status()
    data = resp.json()
    stops = [
        {
            "osm_id": el["id"],
            "name": el.get("tags", {}).get("name", "Unknown Stop"),
            "lat": el["lat"],
            "lng": el["lon"],
        }
        for el in data.get("elements", [])
        if "lat" in el and "lon" in el
    ]
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(stops, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[OSM] Extracted {len(stops)} HCMC bus stops -> {output_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="data/enrichment/hcmc_bus_stops.json")
    args = parser.parse_args()
    fetch_bus_stops(Path(args.output))
