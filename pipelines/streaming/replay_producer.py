"""
Kafka Stream Replay Producer:
Reads raw HCMC Bus GPS JSONL files chronologically and streams them into
Kafka topic `bus-gps-raw` at configurable replay speed (1x, 10x, 60x, 300x).
"""
import argparse
import json
import time
from pathlib import Path
from kafka import KafkaProducer


def replay_file(file_path: Path, bootstrap_servers: str, topic: str, speed_factor: float) -> None:
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        linger_ms=20,
        batch_size=32768,
    )

    prev_ts = None
    sent = 0
    started = time.time()

    with file_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            record = json.loads(line)
            ts = record.get("datetime")
            if prev_ts is not None and ts is not None and ts > prev_ts and speed_factor > 0:
                delay = (ts - prev_ts) / speed_factor
                if delay > 0.001:
                    time.sleep(min(delay, 2.0))
            prev_ts = ts

            producer.send(topic, key=str(record.get("vehicle", "unknown")), value=record)
            sent += 1
            if sent % 5000 == 0:
                elapsed = max(time.time() - started, 0.001)
                print(f"[Replay] Sent {sent:,} records ({sent / elapsed:.0f} rec/s) -> {topic}")

    producer.flush()
    producer.close()
    print(f"[Replay] Completed {sent:,} records from {file_path.name}")


def main() -> None:
    parser = argparse.ArgumentParser(description="HCMC Bus GPS Kafka Stream Replay")
    parser.add_argument("--input", required=True, help="Path to JSONL bus GPS file")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="bus-gps-raw", help="Kafka topic name")
    parser.add_argument("--speed", type=float, default=60.0, help="Replay speedup factor (0 = max throughput)")
    args = parser.parse_args()

    replay_file(Path(args.input), args.bootstrap, args.topic, args.speed)


if __name__ == "__main__":
    main()
