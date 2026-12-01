"""
Data Enrichment Script: Fetches historical hourly weather for Ho Chi Minh City
(2025-03-20 to 2025-05-10) from Open-Meteo Archive API (free, no API key required).
Used as a rainfall/temperature feature for GBT forecasting & weather-congestion insights.
"""
import argparse
import json
from pathlib import Path
import requests

OPEN_METEO_URL = "https://archive-api.open-meteo.com/v1/archive"


def fetch_hcmc_weather(start_date: str, end_date: str, output_path: Path) -> None:
    params = {
        "latitude": 10.7769,
        "longitude": 106.7009,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": "temperature_2m,precipitation,rain,weather_code",
        "timezone": "Asia/Ho_Chi_Minh",
    }
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=30)
    resp.raise_for_status()
    payload = resp.json()

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    hours = len(payload.get("hourly", {}).get("time", []))
    print(f"[Weather] Saved {hours} hourly HCMC records ({start_date} -> {end_date}) to {output_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default="2025-03-20")
    parser.add_argument("--end", default="2025-05-10")
    parser.add_argument("--output", default="data/enrichment/hcmc_weather_2025.json")
    args = parser.parse_args()
    fetch_hcmc_weather(args.start, args.end, Path(args.output))
