"""
S7.1 — Real Kafka Replay Producer (`pipelines/streaming/replay_producer.py`).

Replays cleaned GPS pings from `data/lake/pings/date_vn=<DAY>/` (already cleaned through
stateful R1/R2 in Batch ETL per REVIEW #5b) into Apache Kafka topic `bus-gps-raw` in
chronological order at a configurable replay speed (`--speed`), logging real throughput.

Supported verified replay days (non-aux):
  - `2025-04-01` (reference normal weekday)
  - `2025-04-27` (verified parade closure Sunday, 03:00-13:00 ICT)
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import List

import pyarrow.parquet as pq
from kafka import KafkaProducer

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay a real day of HCMC bus pings into Kafka")
    parser.add_argument("--day", required=True, help="Vietnam date YYYY-MM-DD (e.g. 2025-04-01 or 2025-04-27)")
    parser.add_argument("--speed", type=float, default=360.0, help="Replay speedup factor vs real time (e.g. 360 = 6 event-min/sec)")
    parser.add_argument("--start-hour", type=int, default=5, help="Start hour ICT (inclusive)")
    parser.add_argument("--end-hour", type=int, default=14, help="End hour ICT (exclusive)")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap server")
    parser.add_argument("--topic", default="bus-gps-raw", help="Kafka topic name")
    parser.add_argument("--stats-out", default="", help="Optional JSON path to save producer throughput stats")
    args = parser.parse_args()

    cfg = load_config()
    day_dir = REPO_ROOT / cfg["paths"]["lake_pings"] / f"date_vn={args.day}"
    if not day_dir.exists():
        raise FileNotFoundError(f"Missing lake pings partition: {day_dir}")

    t_load0 = time.time()
    table = pq.read_table(
        str(day_dir),
        columns=["vehicle", "datetime", "lat", "lng", "speed_kmh", "door_up", "ignition", "hour_vn", "is_outage_slot"],
    )
    # Filter to requested ICT hour window & non-outage, then sort chronologically by datetime
    d_col = table["datetime"].to_pylist()
    h_col = table["hour_vn"].to_pylist()
    out_col = table["is_outage_slot"].to_pylist()
    v_col = table["vehicle"].to_pylist()
    lat_col = table["lat"].to_pylist()
    lng_col = table["lng"].to_pylist()
    spd_col = table["speed_kmh"].to_pylist()
    door_col = table["door_up"].to_pylist()
    ign_col = table["ignition"].to_pylist()

    idxs: List[int] = [
        i for i in range(len(d_col))
        if (args.start_hour <= int(h_col[i]) < args.end_hour) and (not bool(out_col[i]))
    ]
    idxs.sort(key=lambda i: int(d_col[i]))
    n_total = len(idxs)
    if n_total == 0:
        raise RuntimeError(f"No non-outage pings found for {args.day} [{args.start_hour}..{args.end_hour}h)")

    min_ts = int(d_col[idxs[0]])
    max_ts = int(d_col[idxs[-1]])
    event_span_min = round((max_ts - min_ts) / 60.0, 2)
    print(
        f"[S7.1] Loaded {n_total:,} pings for {args.day} ({args.start_hour:02d}:00-{args.end_hour:02d}:00 ICT, "
        f"event_span={event_span_min} min) in {time.time() - t_load0:.2f}s. Streaming at {args.speed}x -> {args.topic}..."
    )

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=20,
        batch_size=65536,
        compression_type="gzip",
    )

    t_start = time.time()
    bytes_sent = 0
    sent = 0
    last_log = t_start

    for i in idxs:
        ev_ts = int(d_col[i])
        # Pace according to replay speed relative to min_ts
        if args.speed > 0:
            target_wall = t_start + (ev_ts - min_ts) / args.speed
            now = time.time()
            if target_wall > now + 0.005:
                time.sleep(min(target_wall - now, 1.0))

        now_ms = int(time.time() * 1000)
        payload = {
            "vehicle": str(v_col[i]),
            "datetime": ev_ts,
            "lat": float(lat_col[i]),
            "lng": float(lng_col[i]),
            "speed": float(spd_col[i]),
            "door_up": bool(door_col[i]),
            "ignition": bool(ign_col[i]),
            "replay_day": args.day,
            "replay_produced_ts_ms": now_ms,
        }
        producer.send(args.topic, key=payload["vehicle"], value=payload)
        sent += 1
        bytes_sent += 165  # approx serialized JSON bytes

        if sent % 100000 == 0 or (time.time() - last_log) >= 15.0:
            el = max(time.time() - t_start, 0.001)
            print(f"  [S7.1] {args.day}: sent {sent:,}/{n_total:,} ({sent / el:,.0f} msgs/s)")
            last_log = time.time()

    # Send a small synthetic watermark-advance sentinel ping (+10 min after max_ts, outside bbox so filtered after watermark)
    # No: keep only real pings; just flush cleanly and let Spark finish the final micro-batch!
    producer.flush()
    producer.close()
    wall_s = round(time.time() - t_start, 2)
    rate = round(sent / max(wall_s, 0.001), 2)
    print(f"[S7.1] DONE {args.day}: sent={sent:,} pings | event_span={event_span_min} min | wall={wall_s}s | throughput={rate:,.1f} msgs/s")

    if args.stats_out:
        out_p = Path(args.stats_out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(
            json.dumps(
                {
                    "day": args.day,
                    "hours_ict": [args.start_hour, args.end_hour],
                    "pings_sent": sent,
                    "event_span_minutes": event_span_min,
                    "replay_speed_x": args.speed,
                    "wall_seconds": wall_s,
                    "throughput_msgs_per_sec": rate,
                    "topic": args.topic,
                    "source": f"data/lake/pings/date_vn={args.day} (post-R1/R2)",
                },
                indent=2,
            ),
            encoding="utf-8",
        )


if __name__ == "__main__":
    main()
