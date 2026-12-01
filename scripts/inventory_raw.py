"""
S0.3 Gate Script: Inspects raw dataset files in `data/raw/` before writing ETL.
Writes `results/00_raw_inventory.json` with `_meta` provenance block.
Exits with code 1 if `data/raw/` is missing or contains no data files (per GEMINI.md Rule 2).
"""
import gzip
import json
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.config import load_config
from pipelines.common.results import write_result


def inspect_first_records(file_path: Path, limit: int = 3):
    is_gz = file_path.suffix == ".gz"
    opener = (lambda p: gzip.open(p, "rt", encoding="utf-8", errors="replace")) if is_gz else (lambda p: p.open("r", encoding="utf-8", errors="replace"))

    with opener(file_path) as fh:
        head_chunk = fh.read(2048).lstrip()

    fmt = "json_array" if head_chunk.startswith("[") else ("jsonl" if head_chunk.startswith("{") else "unknown")
    samples = []
    fields = set()

    if fmt == "jsonl":
        with opener(file_path) as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                samples.append(obj)
                if isinstance(obj, dict):
                    fields.update(obj.keys())
                if len(samples) >= limit:
                    break
    elif fmt == "json_array":
        # Read first ~200 objects safely without loading multi-GB array into RAM
        buf = ""
        depth = 0
        in_str = False
        esc = False
        scan_limit = max(limit, 200)
        seen = 0
        inner_fields = set()
        with opener(file_path) as fh:
            while seen < scan_limit:
                ch = fh.read(1)
                if not ch:
                    break
                if in_str:
                    buf += ch
                    if esc:
                        esc = False
                    elif ch == "\\":
                        esc = True
                    elif ch == '"':
                        in_str = False
                    continue
                if ch == '"':
                    in_str = True
                    if depth >= 1:
                        buf += ch
                elif ch == "{":
                    depth += 1
                    buf += ch
                elif ch == "}":
                    depth -= 1
                    buf += ch
                    if depth == 0 and buf.strip():
                        obj = json.loads(buf)
                        seen += 1
                        if len(samples) < limit:
                            samples.append(obj)
                        if isinstance(obj, dict):
                            fields.update(obj.keys())
                            nested = obj.get("msgBusWayPoint")
                            if isinstance(nested, dict):
                                inner_fields.update(nested.keys())
                        buf = ""
                elif depth >= 1:
                    buf += ch
        return fmt, is_gz, samples, sorted(fields), sorted(inner_fields)

    return fmt, is_gz, samples, sorted(fields), []


def main() -> None:
    t0 = time.time()
    cfg = load_config()
    raw_dir = REPO_ROOT / cfg["paths"]["raw_dir"]

    if not raw_dir.exists():
        print(f"ERROR: Raw data directory does not exist: {raw_dir}", file=sys.stderr)
        sys.exit(1)

    files = sorted(
        p for p in raw_dir.rglob("*")
        if p.is_file() and not p.name.startswith(".")
    )
    if not files:
        print(f"ERROR: No raw dataset files found in {raw_dir}", file=sys.stderr)
        sys.exit(1)

    total_bytes = sum(p.stat().st_size for p in files)
    first_data_file = next(
        (p for p in files if p.suffix in {".json", ".jsonl", ".gz"}),
        files[0],
    )
    fmt, is_gz, samples, fields, inner_fields = inspect_first_records(first_data_file, limit=3)

    shard_files = [p for p in files if p.name.startswith("sub_raw_") and p.suffix == ".json"]
    shard_bytes = sum(p.stat().st_size for p in shard_files)

    payload = {
        "raw_dir": str(cfg["paths"]["raw_dir"]),
        "file_count_all": len(files),
        "shard_file_count": len(shard_files),
        "total_size_bytes_all": total_bytes,
        "total_size_gb_all": round(total_bytes / (1024 ** 3), 3),
        "shard_size_gb": round(shard_bytes / (1024 ** 3), 3),
        "auxiliary_files": [
            {"name": str(p.relative_to(raw_dir)), "size_mb": round(p.stat().st_size / (1024 ** 2), 2)}
            for p in files
            if not (p.name.startswith("sub_raw_") and p.suffix == ".json")
        ],
        "extensions": sorted({"".join(p.suffixes) for p in files}),
        "detected_format": fmt,
        "is_compressed_gzip": is_gz,
        "inspected_file": str(first_data_file.relative_to(raw_dir)),
        "top_level_fields": fields,
        "msgBusWayPoint_fields_first_200": inner_fields,
        "sample_records": samples,
        "files_preview": [
            {"name": str(p.relative_to(raw_dir)), "size_mb": round(p.stat().st_size / (1024 ** 2), 2)}
            for p in shard_files[:10]
        ],
    }

    out = write_result(
        name="00_raw_inventory",
        data=payload,
        script="scripts/inventory_raw.py",
        input_ref=cfg["paths"]["raw_dir"],
        runtime_s=round(time.time() - t0, 3),
    )
    print(f"Wrote {out} ({len(shard_files)} shards / {len(files)} total files, {payload['shard_size_gb']} GB shards, format={fmt})")


if __name__ == "__main__":
    main()
