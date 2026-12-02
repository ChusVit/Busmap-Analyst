"""
S2.1 — Batch ETL: Lossless Staging Parquet -> Cleaned Pings Parquet Lake (`pipelines/batch/02_etl.py`).

Reads ONLY from `data/lake/staging/` (S1.0) and `results/01_outage_slots.csv` (S1.1c).
All parameters, thresholds, bounding box, and calendar dates are loaded from `config/project.yaml`.

Exact Funnel Order (`PLAN.md` S2.1 & REVIEW #2d):
  0. in (staging)
  1. exact_dedup: global deterministic dedup on (vehicle, datetime)
     (round x/y to 6 -> most non-null fields -> smallest shard_id)
  2. drop_absurd_coords: drop null or |x| > 180 or |y| > 90; normalize coords (std x=lng, y=lat)
  3. drop_vehicle_days_outside_bbox: drop (vehicle, date_vn) with > cleaning.vehicle_day_max_outside_bbox_pct (50%) outside bbox
  4. filter_bbox: keep pings inside HCMC bounding box
  5. drop_near_duplicates: ordered by (vehicle, datetime), drop ping i if 0 < dt <= near_dup_max_dt_sec
     AND (round(lat, lng, near_dup_round_decimals) equal OR haversine < near_dup_max_dist_m)
  6. filter_speed: protobuf3 coalesce (speed -> 0.0, ignition/door_* -> False), keep speed in [0, 85]
  -> join 01_outage_slots.csv -> write `data/lake/pings/` partitioned by `date_vn` (Snappy Parquet)
  -> write `results/02_etl_funnel.json` with `_meta` provenance block and all 4 Gate metrics.
"""
from __future__ import annotations

import atexit
import csv
import os
import shutil
import statistics
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from pyspark.sql import SparkSession, Window, functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.common.cleaning import dedup_exact_global, haversine_m_expr
from pipelines.common.config import load_config
from pipelines.common.results import write_result


def _day_type(date_str: str, holidays: Set[str], comp_workdays: Set[str]) -> str:
    if date_str in comp_workdays:
        return "weekday"
    if date_str in holidays:
        return "sun_holiday"
    dow = datetime.strptime(date_str, "%Y-%m-%d").weekday()  # 0=Mon..6=Sun
    if dow == 5:
        return "sat"
    if dow == 6:
        return "sun_holiday"
    return "weekday"


def _compute_pair_metrics(df_with_pairs, target_dates: List[str], max_seg_dt: int, nd_max_dt: int, max_spd: float) -> Dict[str, Dict[str, Any]]:
    """
    Computes Gate 2 metrics on consecutive same-vehicle pairs for target_dates:
      - % pairs with 1 <= dt <= nd_max_dt (9s)
      - % pairs (0 < dt <= max_seg_dt (60s)) with implied speed > max_spd (85 km/h)
      - % pairs (1 <= dt <= nd_max_dt (9s)) with implied speed > max_spd (85 km/h)
    """
    implied_kmh = F.when(F.col("dt_prev") > 0, (F.col("dist_prev_m") / F.col("dt_prev")) * F.lit(3.6))
    rows = (
        df_with_pairs.filter(F.col("date_vn").isin(target_dates) & F.col("dt_prev").isNotNull() & (F.col("dt_prev") > 0))
        .withColumn("implied_kmh", implied_kmh)
        .groupBy("date_vn")
        .agg(
            F.count("*").alias("total_pairs"),
            F.sum(F.when((F.col("dt_prev") >= 1) & (F.col("dt_prev") <= nd_max_dt), 1).otherwise(0)).alias("pairs_1_9s"),
            F.sum(F.when((F.col("dt_prev") > 0) & (F.col("dt_prev") <= max_seg_dt), 1).otherwise(0)).alias("pairs_1_60s"),
            F.sum(
                F.when((F.col("dt_prev") > 0) & (F.col("dt_prev") <= max_seg_dt) & (F.col("implied_kmh") > max_spd), 1).otherwise(0)
            ).alias("pairs_1_60s_gt85"),
            F.sum(
                F.when((F.col("dt_prev") >= 1) & (F.col("dt_prev") <= nd_max_dt) & (F.col("implied_kmh") > max_spd), 1).otherwise(0)
            ).alias("pairs_1_9s_gt85"),
        )
        .collect()
    )
    out: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        d = str(r["date_vn"])
        tot = int(r["total_pairs"])
        p19 = int(r["pairs_1_9s"])
        p160 = int(r["pairs_1_60s"])
        gt85_60 = int(r["pairs_1_60s_gt85"])
        gt85_9 = int(r["pairs_1_9s_gt85"])
        out[d] = {
            "total_consecutive_pairs": tot,
            "pairs_dt_1_9s": p19,
            "pct_dt_1_9s": round(100.0 * p19 / tot, 4) if tot else 0.0,
            "pairs_dt_1_60s": p160,
            "pairs_dt_1_60s_speed_gt_85": gt85_60,
            "pct_dt_1_60s_speed_gt_85": round(100.0 * gt85_60 / p160, 4) if p160 else 0.0,
            "pairs_dt_1_9s_speed_gt_85": gt85_9,
            "pct_dt_1_9s_speed_gt_85": round(100.0 * gt85_9 / p19, 4) if p19 else 0.0,
        }
    return out


def main() -> None:
    t0 = time.time()
    timings: Dict[str, float] = {}
    cfg = load_config()

    staging_dir = REPO_ROOT / cfg["paths"]["lake_staging"]
    out_pings_dir = REPO_ROOT / cfg["paths"]["lake_pings"]
    outage_csv = REPO_ROOT / cfg["paths"]["results_dir"] / "01_outage_slots.csv"

    assert staging_dir.exists(), f"Staging directory not found: {staging_dir}"
    assert outage_csv.exists(), f"Outage slots CSV not found: {outage_csv}"

    # Verify outage CSV keys are unique so left join never duplicates rows
    outage_keys: List[Tuple[str, str]] = []
    outage_dates: Set[str] = set()
    with outage_csv.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            k = (row["date_vn"].strip(), row["slot_start"].strip())
            outage_keys.append(k)
            outage_dates.add(k[0])
    assert len(outage_keys) == len(set(outage_keys)), "Duplicate (date_vn, slot_start) in 01_outage_slots.csv!"

    tz_name = cfg["project"]["timezone"]
    sp = cfg["spatial"]
    cl = cfg["cleaning"]
    prof = cfg["profiling"]
    temp = cfg["temporal"]
    cal = cfg["calendar"]

    lat_min, lat_max = float(sp["lat_min"]), float(sp["lat_max"])
    lng_min, lng_max = float(sp["lng_min"]), float(sp["lng_max"])
    grid_step = float(sp["grid_deg_step"])

    min_spd = float(cl["min_valid_speed_kmh"])
    max_spd = float(cl["max_valid_speed_kmh"])
    max_seg_dt = int(cl["max_segment_dt_sec"])
    veh_day_max_out_pct = float(cl["vehicle_day_max_outside_bbox_pct"])

    coord_round_dec = int(prof["coord_round_decimals"])
    nd_max_dt = int(prof["near_dup_max_dt_sec"])
    nd_round_dec = int(prof["near_dup_round_decimals"])
    nd_max_dist_m = float(prof["near_dup_max_dist_m"])

    slot_min = int(temp["window_minutes"])
    slots_per_hour = 60 // slot_min

    holidays: Set[str] = {h["date"] for h in cal["public_holidays"]}
    comp_workdays: Set[str] = {w["date"] for w in cal["compensatory_workdays"]}
    parade_dates: Set[str] = {e["date"] for e in cal["parade_closure_events"]}
    boundary_dates: Set[str] = {
        cal["dataset_start_ict"][:10],
        cal["dataset_end_ict"][:10],
    }

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S2.1-BatchETL")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    tmp_root = tempfile.mkdtemp(prefix="co5135_s21_etl_")
    atexit.register(shutil.rmtree, tmp_root, True)
    tmp_dedup_dir = str(Path(tmp_root) / "dedup")
    tmp_win_dir = str(Path(tmp_root) / "windowed")

    # ------------------------------------------------------------------
    # Stage 0 & 1: Read staging & Global Exact Dedup
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.1] Stage 0-1: Reading staging and running deterministic global exact dedup...")
    raw_df = spark.read.parquet(str(staging_dir))
    rows_in = int(raw_df.count())

    dedup_raw = dedup_exact_global(raw_df, coord_round_decimals=coord_round_dec)
    dedup_enriched = (
        dedup_raw.withColumn("ts_utc", F.to_timestamp(F.from_unixtime(F.col("datetime"))))
        .withColumn("ts_vn", F.from_utc_timestamp(F.col("ts_utc"), tz_name))
        .withColumn("date_vn", F.date_format(F.col("ts_vn"), "yyyy-MM-dd"))
        .withColumn("hour_vn", F.hour(F.col("ts_vn")))
        .withColumn("minute_vn", F.minute(F.col("ts_vn")))
        .drop("ts_utc", "ts_vn")
    )
    dedup_enriched.write.mode("overwrite").parquet(tmp_dedup_dir)
    dedup_df = spark.read.parquet(tmp_dedup_dir)
    rows_after_exact_dedup = int(dedup_df.count())
    dropped_exact_dedup = rows_in - rows_after_exact_dedup
    timings["stage1_exact_dedup_s"] = round(time.time() - ts_stage, 2)
    print(f"  in={rows_in:,} -> after_exact_dedup={rows_after_exact_dedup:,} (dropped={dropped_exact_dedup:,}) [{timings['stage1_exact_dedup_s']}s]")

    # ------------------------------------------------------------------
    # Stage 2, 3, 4: Absurd coords -> Vehicle-day >50% outside bbox -> BBox filter
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.1] Stage 2-4: Absurd coords, vehicle-day >50% outside bbox, and bbox filter...")
    is_absurd = (
        F.col("x").isNull()
        | F.col("y").isNull()
        | (F.abs(F.col("x")) > F.lit(180.0))
        | (F.abs(F.col("y")) > F.lit(90.0))
    )
    is_std = F.col("x").between(lng_min, lng_max) & F.col("y").between(lat_min, lat_max)
    is_swp = (~is_std) & F.col("x").between(lat_min, lat_max) & F.col("y").between(lng_min, lng_max)
    in_bbox = is_std | is_swp

    # Step 3 lookup: compute outside-bbox % per (vehicle, date_vn) on non-absurd pings BEFORE bbox filter
    vd_rows = (
        dedup_df.filter(~is_absurd)
        .groupBy("vehicle", "date_vn")
        .agg(
            F.count("*").alias("total_pings"),
            F.sum(F.when(~in_bbox, 1).otherwise(0)).alias("outside_pings"),
        )
        .filter(F.col("outside_pings") > 0)
        .collect()
    )
    dropped_vehicle_days: List[Dict[str, Any]] = []
    dropped_vd_keys: List[str] = []
    for r in vd_rows:
        tot_p = int(r["total_pings"])
        out_p = int(r["outside_pings"])
        out_pct = 100.0 * out_p / tot_p
        if out_pct > veh_day_max_out_pct:
            v = str(r["vehicle"])
            d = str(r["date_vn"])
            dropped_vd_keys.append(f"{v}|{d}")
            dropped_vehicle_days.append({
                "vehicle": v,
                "date_vn": d,
                "total_pings": tot_p,
                "outside_pings": out_p,
                "outside_pct": round(out_pct, 4),
            })
    dropped_vehicle_days.sort(key=lambda x: (x["vehicle"], x["date_vn"]))

    vd_key_col = F.concat_ws("|", F.col("vehicle"), F.col("date_vn"))
    is_dropped_vd = vd_key_col.isin(dropped_vd_keys) if dropped_vd_keys else F.lit(False)

    # Single-pass exact accounting for Steps 2, 3, 4
    s234_counts = (
        dedup_df.agg(
            F.sum(F.when(is_absurd, 1).otherwise(0)).alias("dropped_absurd"),
            F.sum(F.when((~is_absurd) & is_dropped_vd, 1).otherwise(0)).alias("dropped_vd"),
            F.sum(F.when((~is_absurd) & (~is_dropped_vd) & (~in_bbox), 1).otherwise(0)).alias("dropped_bbox"),
            F.sum(F.when((~is_absurd) & (~is_dropped_vd) & is_swp, 1).otherwise(0)).alias("swapped_fixed"),
        )
        .collect()[0]
    )
    dropped_absurd_coords = int(s234_counts["dropped_absurd"])
    rows_after_absurd = rows_after_exact_dedup - dropped_absurd_coords

    dropped_vd_rows = int(s234_counts["dropped_vd"])
    rows_after_vd = rows_after_absurd - dropped_vd_rows

    dropped_bbox_rows = int(s234_counts["dropped_bbox"])
    rows_after_bbox = rows_after_vd - dropped_bbox_rows
    swapped_coords_fixed = int(s234_counts["swapped_fixed"])

    timings["stage2_4_spatial_filters_s"] = round(time.time() - ts_stage, 2)
    print(
        f"  absurd_dropped={dropped_absurd_coords:,} | vd_dropped={dropped_vd_rows:,} "
        f"({len(dropped_vehicle_days)} vehicle-days) | bbox_dropped={dropped_bbox_rows:,} "
        f"-> after_bbox={rows_after_bbox:,} [{timings['stage2_4_spatial_filters_s']}s]"
    )

    # ------------------------------------------------------------------
    # Stage 5 & 6: Near-duplicate merge + Speed filter + Protobuf coalesce + Outage join
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.1] Stage 5-6: Near-dup detection, protobuf coalesce, speed filter, outage join...")
    post_bbox_df = (
        dedup_df.filter((~is_absurd) & (~is_dropped_vd) & in_bbox)
        .withColumn("lat", F.when(is_swp, F.col("x")).otherwise(F.col("y")))
        .withColumn("lng", F.when(is_swp, F.col("y")).otherwise(F.col("x")))
    )

    w_veh = Window.partitionBy("vehicle").orderBy("datetime")
    prev_dt = F.lag("datetime").over(w_veh)
    prev_lat = F.lag("lat").over(w_veh)
    prev_lng = F.lag("lng").over(w_veh)
    dt_prev = F.col("datetime") - prev_dt
    dist_prev_m = haversine_m_expr(F.col("lat"), F.col("lng"), prev_lat, prev_lng)
    same_pos_round = (
        (F.round(F.col("lat"), nd_round_dec) == F.round(prev_lat, nd_round_dec))
        & (F.round(F.col("lng"), nd_round_dec) == F.round(prev_lng, nd_round_dec))
    )
    is_near_dup = (
        prev_dt.isNotNull()
        & (dt_prev > F.lit(0))
        & (dt_prev <= F.lit(nd_max_dt))
        & (same_pos_round | (dist_prev_m < F.lit(nd_max_dist_m)))
    )

    # Protobuf3 omitted-default coalesce
    speed_kmh = F.coalesce(F.col("speed").cast("double"), F.lit(0.0))
    ignition_c = F.coalesce(F.col("ignition"), F.lit(False))
    door_up_c = F.coalesce(F.col("door_up"), F.lit(False))
    door_down_c = F.coalesce(F.col("door_down"), F.lit(False))
    aircon_c = F.coalesce(F.col("aircon"), F.lit(False))
    sos_c = F.coalesce(F.col("sos"), F.lit(False))
    working_c = F.coalesce(F.col("working"), F.lit(False))

    slot_15m_col = F.col("hour_vn") * F.lit(slots_per_hour) + F.floor(F.col("minute_vn") / F.lit(slot_min)).cast("int")
    slot_start_col = F.format_string(
        "%02d:%02d",
        F.col("hour_vn"),
        (F.floor(F.col("minute_vn") / F.lit(slot_min)) * F.lit(slot_min)).cast("int"),
    )

    # Pure-JVM day_type expression matching config/project.yaml calendar
    dow_spark = F.dayofweek(F.to_date(F.col("date_vn")))  # 1=Sun, 7=Sat
    day_type_col = (
        F.when(F.col("date_vn").isin(list(comp_workdays)), F.lit("weekday"))
        .when(F.col("date_vn").isin(list(holidays)) | (dow_spark == F.lit(1)), F.lit("sun_holiday"))
        .when(dow_spark == F.lit(7), F.lit("sat"))
        .otherwise(F.lit("weekday"))
    )

    cell_id_col = F.concat(
        F.lit("hcmc_"),
        F.floor((F.col("lat") - F.lit(lat_min)) / F.lit(grid_step)).cast("string"),
        F.lit("_"),
        F.floor((F.col("lng") - F.lit(lng_min)) / F.lit(grid_step)).cast("string"),
    )

    # Outage slot lookup (pure JVM CSV read + broadcast left join)
    outage_lookup_df = (
        spark.read.option("header", True)
        .csv(str(outage_csv))
        .select(F.trim(F.col("date_vn")).alias("date_vn"), F.trim(F.col("slot_start")).alias("slot_start"))
        .distinct()
        .withColumn("_is_outage", F.lit(True))
    )

    windowed_df = (
        post_bbox_df.withColumn("dt_prev", dt_prev)
        .withColumn("dist_prev_m", dist_prev_m)
        .withColumn("is_near_dup", is_near_dup)
        .withColumn("speed_kmh", speed_kmh)
        .withColumn("is_valid_speed", F.col("speed_kmh").between(min_spd, max_spd))
        .withColumn("ignition", ignition_c)
        .withColumn("door_up", door_up_c)
        .withColumn("door_down", door_down_c)
        .withColumn("aircon", aircon_c)
        .withColumn("sos", sos_c)
        .withColumn("working", working_c)
        .withColumn("is_dwell", (~ignition_c) | door_up_c | door_down_c)
        .withColumn("slot_15m", slot_15m_col)
        .withColumn("slot_start", slot_start_col)
        .withColumn("day_type", day_type_col)
        .withColumn("cell_id", cell_id_col)
        .join(F.broadcast(outage_lookup_df), on=["date_vn", "slot_start"], how="left")
        .withColumn("is_outage_slot", F.coalesce(F.col("_is_outage"), F.lit(False)))
        .drop("_is_outage", "speed", "x", "y", "heading", "msgType")
    )

    windowed_df.write.mode("overwrite").parquet(tmp_win_dir)
    win_df = spark.read.parquet(tmp_win_dir)
    timings["stage5_6_window_materialize_s"] = round(time.time() - ts_stage, 2)
    print(f"  Materialized windowed intermediate Parquet [{timings['stage5_6_window_materialize_s']}s]")

    # ------------------------------------------------------------------
    # Funnel counts for Steps 5 & 6 + Per-day near-dup dropped + Gate 2 BEFORE
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.1] Computing Steps 5-6 counts, per-day near-dup stats, and Gate 2 (before/after)...")
    s56_row = (
        win_df.agg(
            F.count("*").alias("pre_nd_cnt"),
            F.sum(F.when(F.col("is_near_dup"), 1).otherwise(0)).alias("dropped_nd"),
            F.sum(F.when((~F.col("is_near_dup")) & (~F.col("is_valid_speed")), 1).otherwise(0)).alias("dropped_spd"),
            F.sum(F.when((~F.col("is_near_dup")) & F.col("is_valid_speed"), 1).otherwise(0)).alias("rows_out"),
        )
        .collect()[0]
    )
    assert int(s56_row["pre_nd_cnt"]) == rows_after_bbox, (
        f"Row count mismatch before near-dup: {s56_row['pre_nd_cnt']} vs {rows_after_bbox}"
    )
    dropped_near_dup = int(s56_row["dropped_nd"])
    rows_after_near_dup = rows_after_bbox - dropped_near_dup
    dropped_speed = int(s56_row["dropped_spd"])
    rows_out = int(s56_row["rows_out"])
    assert rows_after_near_dup - dropped_speed == rows_out

    # Per-day near-dup counts
    nd_by_day_rows = (
        win_df.groupBy("date_vn")
        .agg(
            F.count("*").alias("pre_near_dup_rows"),
            F.sum(F.when(F.col("is_near_dup"), 1).otherwise(0)).alias("near_dup_dropped"),
        )
        .orderBy("date_vn")
        .collect()
    )
    near_dup_by_day = []
    pre_nd_by_day_map: Dict[str, int] = {}
    for r in nd_by_day_rows:
        d = str(r["date_vn"])
        pre_c = int(r["pre_near_dup_rows"])
        nd_c = int(r["near_dup_dropped"])
        pre_nd_by_day_map[d] = pre_c
        near_dup_by_day.append({
            "date_vn": d,
            "pre_near_dup_rows": pre_c,
            "near_dup_dropped": nd_c,
            "near_dup_dropped_pct": round(100.0 * nd_c / pre_c, 4) if pre_c else 0.0,
        })

    # Gate 2: BEFORE and AFTER near-dup on 2025-03-22 and 2025-03-26
    gate2_dates = ["2025-03-22", "2025-03-26"]
    gate2_context_dates = ["2025-03-21", "2025-03-22", "2025-03-25", "2025-03-26"]
    gate2_before = _compute_pair_metrics(win_df, gate2_dates, max_seg_dt, nd_max_dt, max_spd)

    post_nd_subset = (
        win_df.filter(F.col("date_vn").isin(gate2_context_dates) & (~F.col("is_near_dup")))
        .select("vehicle", "datetime", "date_vn", "lat", "lng")
    )
    w_g2 = Window.partitionBy("vehicle").orderBy("datetime")
    p_dt2 = F.lag("datetime").over(w_g2)
    p_lat2 = F.lag("lat").over(w_g2)
    p_lng2 = F.lag("lng").over(w_g2)
    post_nd_pairs = (
        post_nd_subset.withColumn("dt_prev", F.col("datetime") - p_dt2)
        .withColumn("dist_prev_m", haversine_m_expr(F.col("lat"), F.col("lng"), p_lat2, p_lng2))
    )
    gate2_after = _compute_pair_metrics(post_nd_pairs, gate2_dates, max_seg_dt, nd_max_dt, max_spd)
    timings["stage_gate2_metrics_s"] = round(time.time() - ts_stage, 2)

    # ------------------------------------------------------------------
    # Write final cleaned pings lake partitioned by date_vn
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print(f"[S2.1] Writing final Parquet lake to {out_pings_dir} (partitioned by date_vn)...")
    final_cols = [
        "vehicle",
        "driver",
        "datetime",
        "lat",
        "lng",
        "cell_id",
        "speed_kmh",
        "ignition",
        "door_up",
        "door_down",
        "aircon",
        "sos",
        "working",
        "is_dwell",
        "hour_vn",
        "minute_vn",
        "slot_15m",
        "slot_start",
        "day_type",
        "is_outage_slot",
        "shard_id",
        "date_vn",
    ]
    final_df = (
        win_df.filter((~F.col("is_near_dup")) & F.col("is_valid_speed"))
        .select(*final_cols)
    )
    if out_pings_dir.exists():
        shutil.rmtree(out_pings_dir)
    out_pings_dir.parent.mkdir(parents=True, exist_ok=True)
    (
        final_df.repartition("date_vn")
        .sortWithinPartitions("vehicle", "datetime")
        .write.mode("overwrite")
        .partitionBy("date_vn")
        .parquet(str(out_pings_dir))
    )
    timings["stage_write_lake_s"] = round(time.time() - ts_stage, 2)

    # ------------------------------------------------------------------
    # Verify on disk + Gate 3 & Gate 4
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.1] Verifying written Parquet lake on disk and computing Gate 3 & Gate 4...")
    disk_df = spark.read.parquet(str(out_pings_dir))
    daily_disk_rows = (
        disk_df.groupBy("date_vn")
        .agg(
            F.count("*").alias("rows_out"),
            F.countDistinct("vehicle").alias("active_vehicles"),
            F.sum(F.when(F.col("is_outage_slot"), 1).otherwise(0)).alias("outage_slot_pings"),
        )
        .orderBy("date_vn")
        .collect()
    )
    rows_out_on_disk = sum(int(r["rows_out"]) for r in daily_disk_rows)
    assert rows_out_on_disk == rows_out, f"Disk count {rows_out_on_disk} != expected {rows_out}"

    # Gate 3: 25-30/03 daily pings vs median of clean normal same-day_type days
    anomalous_nd_week = {f"2025-03-{d:02d}" for d in range(24, 32)}
    gate3_target_dates = [f"2025-03-{d:02d}" for d in range(25, 31)]

    normal_by_dt: Dict[str, List[Tuple[str, int]]] = {"weekday": [], "sat": [], "sun_holiday": []}
    daily_out_map: Dict[str, int] = {}
    daily_summary_list: List[Dict[str, Any]] = []
    outage_pings_by_day: List[Dict[str, Any]] = []
    total_outage_slot_pings = 0

    for r in daily_disk_rows:
        d = str(r["date_vn"])
        c_out = int(r["rows_out"])
        c_veh = int(r["active_vehicles"])
        c_outage = int(r["outage_slot_pings"])
        dt_lbl = _day_type(d, holidays, comp_workdays)
        daily_out_map[d] = c_out
        total_outage_slot_pings += c_outage

        daily_summary_list.append({
            "date_vn": d,
            "day_type": dt_lbl,
            "is_boundary_partial_day": d in boundary_dates,
            "rows_out": c_out,
            "active_vehicles": c_veh,
            "outage_slot_pings": c_outage,
        })
        if c_outage > 0:
            outage_pings_by_day.append({
                "date_vn": d,
                "outage_slot_pings": c_outage,
                "total_pings_out": c_out,
                "outage_slot_pct": round(100.0 * c_outage / c_out, 4) if c_out else 0.0,
            })

        is_clean_normal = (
            d not in boundary_dates
            and d not in holidays
            and d not in parade_dates
            and d not in outage_dates
            and d not in anomalous_nd_week
        )
        if is_clean_normal:
            normal_by_dt[dt_lbl].append((d, c_out))

    normal_medians = {
        dt_lbl: {
            "median_pings": round(statistics.median([c for _, c in vals]), 1) if vals else None,
            "reference_days_count": len(vals),
            "reference_dates": [d for d, _ in vals],
        }
        for dt_lbl, vals in normal_by_dt.items()
    }

    gate3_rows = []
    for d in gate3_target_dates:
        dt_lbl = _day_type(d, holidays, comp_workdays)
        med = normal_medians[dt_lbl]["median_pings"]
        c_out = daily_out_map[d]
        c_pre = pre_nd_by_day_map[d]
        diff_pct = round(100.0 * (c_out - med) / med, 4) if med else None
        gate3_rows.append({
            "date_vn": d,
            "day_type": dt_lbl,
            "has_outage_slots": d in outage_dates,
            "pings_before_near_dup": c_pre,
            "pings_after_etl": c_out,
            "normal_same_day_type_median": med,
            "diff_pct_vs_normal_median": diff_pct,
            "within_3pct": abs(diff_pct) <= 3.0 if diff_pct is not None else False,
        })

    # Disk size stats
    parquet_files = list(out_pings_dir.rglob("*.parquet"))
    total_bytes = sum(p.stat().st_size for p in parquet_files)
    partition_dirs = sorted(p.name for p in out_pings_dir.glob("date_vn=*") if p.is_dir())
    timings["stage_verify_disk_s"] = round(time.time() - ts_stage, 2)

    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    # Funnel steps accounting
    funnel_steps = [
        {
            "step": 1,
            "name": "exact_dedup",
            "rule": f"global deterministic dedup on (vehicle, datetime); round x/y={coord_round_dec}, max non-null, min shard_id",
            "rows_in": rows_in,
            "rows_dropped": dropped_exact_dedup,
            "rows_out": rows_after_exact_dedup,
            "dropped_pct_of_in": round(100.0 * dropped_exact_dedup / rows_in, 4),
        },
        {
            "step": 2,
            "name": "drop_absurd_coords",
            "rule": "drop null x/y or |x| > 180 or |y| > 90; normalize coords (std x=lng, y=lat)",
            "rows_in": rows_after_exact_dedup,
            "rows_dropped": dropped_absurd_coords,
            "rows_out": rows_after_absurd,
            "dropped_pct_of_in": round(100.0 * dropped_absurd_coords / rows_in, 6),
        },
        {
            "step": 3,
            "name": "drop_vehicle_days_outside_bbox",
            "rule": f"drop (vehicle, date_vn) with > {veh_day_max_out_pct}% pings outside HCMC bbox (pre-bbox filter)",
            "rows_in": rows_after_absurd,
            "rows_dropped": dropped_vd_rows,
            "rows_out": rows_after_vd,
            "dropped_pct_of_in": round(100.0 * dropped_vd_rows / rows_in, 4),
        },
        {
            "step": 4,
            "name": "filter_bbox",
            "rule": f"keep lat in [{lat_min}, {lat_max}] and lng in [{lng_min}, {lng_max}]",
            "rows_in": rows_after_vd,
            "rows_dropped": dropped_bbox_rows,
            "rows_out": rows_after_bbox,
            "dropped_pct_of_in": round(100.0 * dropped_bbox_rows / rows_in, 4),
        },
        {
            "step": 5,
            "name": "drop_near_duplicates",
            "rule": f"ordered by (vehicle, datetime): drop if 0 < dt <= {nd_max_dt}s AND (round({nd_round_dec}) equal OR dist < {nd_max_dist_m}m)",
            "rows_in": rows_after_bbox,
            "rows_dropped": dropped_near_dup,
            "rows_out": rows_after_near_dup,
            "dropped_pct_of_in": round(100.0 * dropped_near_dup / rows_in, 4),
        },
        {
            "step": 6,
            "name": "filter_speed",
            "rule": f"protobuf3 coalesce (speed->0, ignition/door->False); keep speed_kmh in [{min_spd}, {max_spd}]",
            "rows_in": rows_after_near_dup,
            "rows_dropped": dropped_speed,
            "rows_out": rows_out,
            "dropped_pct_of_in": round(100.0 * dropped_speed / rows_in, 6),
        },
    ]

    total_dropped = sum(s["rows_dropped"] for s in funnel_steps)
    accounting_ok = (rows_in - total_dropped == rows_out) and (rows_out == rows_out_on_disk)
    assert accounting_ok, f"Funnel accounting failed: {rows_in} - {total_dropped} != {rows_out} (disk={rows_out_on_disk})"

    result_data: Dict[str, Any] = {
        "funnel": funnel_steps,
        "summary": {
            "rows_in": rows_in,
            "total_dropped": total_dropped,
            "total_dropped_pct": round(100.0 * total_dropped / rows_in, 4),
            "rows_out": rows_out,
            "rows_out_verified_on_disk": rows_out_on_disk,
            "retained_pct": round(100.0 * rows_out / rows_in, 4),
            "swapped_coords_fixed": swapped_coords_fixed,
            "output_parquet_dir": cfg["paths"]["lake_pings"],
            "output_parquet_size_gb": round(total_bytes / (1024 ** 3), 4),
            "output_parquet_files": len(parquet_files),
            "output_partitions_count": len(partition_dirs),
            "stage_timings_s": timings,
            "total_runtime_s": total_runtime_s,
        },
        "gate_1_funnel_accounting": {
            "rows_in": rows_in,
            "rows_after_exact_dedup": rows_after_exact_dedup,
            "total_dropped": total_dropped,
            "rows_out": rows_out,
            "rows_out_verified_on_disk": rows_out_on_disk,
            "in_minus_dropped_equals_out": accounting_ok,
        },
        "gate_2_near_dup_effect_mar22_vs_mar26": {
            "before_near_dup": gate2_before,
            "after_near_dup": gate2_after,
        },
        "gate_3_mar25_30_daily_pings_vs_normal_median": {
            "normal_reference_medians_by_day_type": normal_medians,
            "mar25_to_mar30": gate3_rows,
        },
        "gate_4_outage_slot_pings_by_date": {
            "total_outage_slot_pings": total_outage_slot_pings,
            "total_outage_slot_pct_of_out": round(100.0 * total_outage_slot_pings / rows_out, 4) if rows_out else 0.0,
            "days_with_outage_pings": len(outage_pings_by_day),
            "by_date_vn": outage_pings_by_day,
        },
        "dropped_vehicle_days_outside_bbox": {
            "threshold_pct": veh_day_max_out_pct,
            "count_vehicle_days": len(dropped_vehicle_days),
            "total_pings_dropped": dropped_vd_rows,
            "vehicle_days": dropped_vehicle_days,
        },
        "near_dup_dropped_by_date_vn": near_dup_by_day,
        "daily_output_summary_vn": daily_summary_list,
    }

    out_json = write_result(
        "02_etl_funnel.json",
        result_data,
        script="pipelines/batch/02_etl.py",
        input_ref=f"{cfg['paths']['lake_staging']} + results/01_outage_slots.csv",
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters="exact_dedup -> drop_absurd -> drop_veh_day_gt50pct_out -> bbox -> drop_near_dup -> speed_0_85; attach is_outage_slot",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
    )
    print(f"[S2.1] DONE in {total_runtime_s}s! Wrote {out_json}")
    print(f"  rows_in={rows_in:,} -> rows_out={rows_out:,} ({result_data['summary']['retained_pct']}%) | size={result_data['summary']['output_parquet_size_gb']} GB")


if __name__ == "__main__":
    main()
