"""
Generates a realistic sample HCMC Bus GPS JSONL dataset strictly adhering to
Table 3 & Table 4 of HCMC_BUS_GPS_DATASET_ver_1.pdf (HPC Lab, HCMUT),
including real-world artifacts: swapped (x, y) coordinates (~2%), bus stop
dwell-time events (door_up/door_down=True), and omitted zero fields.
"""
import json
import random
from datetime import datetime, timezone
from pathlib import Path

CORRIDOR_SEEDS = [
    ("Pham Ngoc Thach - Q1/Q3", 10.7830, 106.6952, 19.3, 4.8),
    ("Dien Bien Phu - Binh Thanh", 10.7985, 106.7120, 24.5, 10.2),
    ("Cong Hoa - Tan Binh", 10.8012, 106.6485, 22.8, 7.6),
    ("Vo Van Kiet - Q1/Q5", 10.7555, 106.6820, 31.0, 21.5),
    ("Nguyen Van Linh - Q7", 10.7285, 106.7050, 34.0, 24.2),
    ("Xa Lo Ha Noi - Thu Duc", 10.8180, 106.7620, 32.5, 15.8),
    ("Cach Mang Thang 8 - Q3/Q10", 10.7790, 106.6780, 21.0, 8.1),
    ("3 Thang 2 - Q10/Q11", 10.7682, 106.6650, 23.2, 11.4),
]


def generate_sample(output_path: Path, num_records: int = 2000) -> None:
    rng = random.Random(2025)
    # 2025-04-25 17:00:00 UTC+7 = 10:00:00 UTC
    base_ts = int(datetime(2025, 4, 25, 10, 0, 0, tzinfo=timezone.utc).timestamp())
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", encoding="utf-8") as fh:
        for i in range(num_records):
            _, lat, lng, ff_speed, rush_speed = rng.choice(CORRIDOR_SEEDS)
            vehicle = f"H{rng.randint(100, 199)}"
            ts = base_ts + (i // 4) * 10

            is_dwell = rng.random() < 0.14
            speed = round(rng.uniform(0.0, 2.0) if is_dwell else max(1.5, rng.gauss(rush_speed, 3.2)), 1)
            j_lat = round(lat + rng.uniform(-0.004, 0.004), 6)
            j_lng = round(lng + rng.uniform(-0.004, 0.004), 6)

            # Inject ~2% swapped coordinates noise (matching Milestone 1 findings)
            if rng.random() < 0.02:
                x_val, y_val = j_lng, j_lat
            else:
                x_val, y_val = j_lat, j_lng

            rec = {
                "vehicle": vehicle,
                "driver": "HPCLab",
                "speed": speed,
                "datetime": ts,
                "x": x_val,
                "y": y_val,
                "heading": round(rng.uniform(0, 360), 1),
                "ignition": True,
                "aircon": True,
                "door_up": is_dwell,
                "door_down": is_dwell,
                "sos": False,
                "working": False,
            }
            # Inject omitted zero-valued field occasionally
            if speed == 0.0 and rng.random() < 0.5:
                del rec["speed"]

            fh.write(json.dumps(rec) + "\n")

    print(f"[SampleData] Generated {num_records} HCMC Bus GPS records -> {output_path}")


if __name__ == "__main__":
    generate_sample(Path("data/sample/hcmc_bus_gps_sample.jsonl"))
