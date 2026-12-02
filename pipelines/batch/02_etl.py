"""
S2.1b — Batch ETL: Lossless Staging Parquet -> Cleaned Pings Parquet Lake (`pipelines/batch/02_etl.py`).

Reads ONLY from `data/lake/staging/` (S1.0) and `results/01_outage_slots.csv` (S1.1c).
All parameters, thresholds, bounding box, validation dates, and calendar dates are loaded from `config/project.yaml`.

Exact Funnel Order (`PLAN.md` S2.1 & REVIEW #2-P2a):
  0. in (staging)
  1. exact_dedup: global deterministic dedup on (vehicle, datetime)
     (round x/y to 6 -> most non-null fields -> smallest shard_id)
  2. drop_absurd_coords: drop null or |x| > 180 or |y| > 90; normalize coords (std x=lng, y=lat)
  3. drop_vehicle_days_outside_bbox: drop (vehicle, date_vn) with > cleaning.vehicle_day_max_outside_bbox_pct (50%) outside bbox
  4. filter_bbox: keep pings inside HCMC bounding box
     [Pre-R1/R2 measurement: compute `is_aux_stream_vd` (>20% pairs dt 1-9s) & Gate 2 BEFORE]
  5a. drop_r1_moving_dup_fix (R1): group by (vehicle, round(lat,5), round(lng,5), speed) for speed > 0;
      drop ALL copies that have another ping in the same group within <= cleaning.dup_fix_window_sec (30s)
  5b. drop_r2_near_dup (R2): on remaining pings ordered by (vehicle, datetime), drop ping i if
      0 < dt <= cleaning.near_dup_max_dt_sec (9s) AND (round(5) equal OR dist < cleaning.near_dup_max_dist_m (5m))
  6. filter_speed: protobuf3 coalesce (speed -> 0.0, ignition/door_* -> False), keep speed_kmh in [0, 85]
  -> attach `is_outage_slot` (join 01_outage_slots.csv) & `is_aux_stream_vd`
  -> write `data/lake/pings/` partitioned by `date_vn` (Snappy Parquet)
  -> write `results/02_etl_funnel.json` with `_meta` provenance block and all 4 Gates.
"""
from __future__ import annotations

import atexit
import csv
import os
import shutil
import sys
import tempfile
import time
from datetime import datetime, timedelta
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


def _prev_date_str(date_str: str) -> str:
    return (datetime.strptime(date_str, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")


def _compute_pair_metrics(
    df_with_pairs,
    target_dates: List[str],
    dt_col: str,
    dist_col: str,
    max_seg_dt: int,
    nd_max_dt: int,
    max_spd: float,
) -> Dict[str, Dict[str, Any]]:
    """
    Computes Gate 2 metrics on consecutive same-vehicle pairs for target_dates:
      - % pairs with 1 <= dt <= nd_max_dt (9s)
      - % pairs with dt > max_seg_dt (60s)
      - % pairs (0 < dt <= max_seg_dt (60s)) with implied speed > max_spd (85 km/h)
    """
    dt_c = F.col(dt_col)
    dist_c = F.col(dist_col)
    implied_kmh = F.when(dt_c > 0, (dist_c / dt_c) * F.lit(3.6))
    rows = (
        df_with_pairs.filter(F.col("date_vn").isin(target_dates) & dt_c.isNotNull() & (dt_c > 0))
        .withColumn("implied_kmh", implied_kmh)
        .groupBy("date_vn")
        .agg(
            F.count("*").alias("total_pairs"),
            F.sum(F.when((dt_c >= 1) & (dt_c <= nd_max_dt), 1).otherwise(0)).alias("pairs_1_9s"),
            F.sum(F.when(dt_c > max_seg_dt, 1).otherwise(0)).alias("pairs_gt_60s"),
            F.sum(F.when((dt_c > 0) & (dt_c <= max_seg_dt), 1).otherwise(0)).alias("pairs_1_60s"),
            F.sum(
                F.when((dt_c > 0) & (dt_c <= max_seg_dt) & (F.col("implied_kmh") > max_spd), 1).otherwise(0)
            ).alias("pairs_1_60s_gt85"),
            F.sum(
                F.when((dt_c >= 1) & (dt_c <= nd_max_dt) & (F.col("implied_kmh") > max_spd), 1).otherwise(0)
            ).alias("pairs_1_9s_gt85"),
        )
        .collect()
    )
    out: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        d = str(r["date_vn"])
        tot = int(r["total_pairs"])
        p19 = int(r["pairs_1_9s"])
        pgt60 = int(r["pairs_gt_60s"])
        p160 = int(r["pairs_1_60s"])
        gt85_60 = int(r["pairs_1_60s_gt85"])
        gt85_9 = int(r["pairs_1_9s_gt85"])
        out[d] = {
            "total_consecutive_pairs": tot,
            "pairs_dt_1_9s": p19,
            "pct_dt_1_9s": round(100.0 * p19 / tot, 4) if tot else 0.0,
            "pairs_dt_gt_60s": pgt60,
            "pct_dt_gt_60s": round(100.0 * pgt60 / tot, 4) if tot else 0.0,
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
    with outage_csv.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            outage_keys.append((row["date_vn"].strip(), row["slot_start"].strip()))
    assert len(outage_keys) == len(set(outage_keys)), "Duplicate (date_vn, slot_start) in 01_outage_slots.csv!"

    tz_name = cfg["project"]["timezone"]
    sp = cfg["spatial"]
    cl = cfg["cleaning"]
    prof = cfg["profiling"]
    temp = cfg["temporal"]
    cal = cfg["calendar"]
    ev = cfg["etl_validation"]

    lat_min, lat_max = float(sp["lat_min"]), float(sp["lat_max"])
    lng_min, lng_max = float(sp["lng_min"]), float(sp["lng_max"])
    grid_step = float(sp["grid_deg_step"])

    min_spd = float(cl["min_valid_speed_kmh"])
    max_spd = float(cl["max_valid_speed_kmh"])
    max_seg_dt = int(cl["max_segment_dt_sec"])
    veh_day_max_out_pct = float(cl["vehicle_day_max_outside_bbox_pct"])
    dup_fix_window_sec = int(cl["dup_fix_window_sec"])
    aux_vd_r1_pct = float(cl["aux_stream_vehday_r1_pct"])
    nd_max_dt = int(cl["near_dup_max_dt_sec"])
    nd_round_dec = int(cl["near_dup_round_decimals"])
    nd_max_dist_m = float(cl["near_dup_max_dist_m"])

    coord_round_dec = int(prof["coord_round_decimals"])

    slot_min = int(temp["window_minutes"])
    slots_per_hour = 60 // slot_min

    ref_normal_date = str(ev["reference_normal_date"])
    aux_check_dates = [str(d) for d in ev["aux_check_dates"]]
    aux_day_min_flagged_vd = int(ev["aux_day_min_flagged_vd"])
    max_gt85_after_pct = float(ev["max_speed_gt85_pct_after"])
    gate2_dates = [ref_normal_date] + [d for d in aux_check_dates if d != ref_normal_date]
    gate2_context_dates = sorted({d for d in gate2_dates} | {_prev_date_str(d) for d in gate2_dates})

    holidays: Set[str] = {h["date"] for h in cal["public_holidays"]}
    comp_workdays: Set[str] = {w["date"] for w in cal["compensatory_workdays"]}
    boundary_dates: Set[str] = {
        cal["dataset_start_ict"][:10],
        cal["dataset_end_ict"][:10],
    }

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.appName("CO5135-S2.1b-BatchETL")
        .master(cfg["spark"]["master"])
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    tmp_root = tempfile.mkdtemp(prefix="co5135_s21b_etl_")
    atexit.register(shutil.rmtree, tmp_root, True)
    tmp_dedup_dir = str(Path(tmp_root) / "dedup")
    tmp_pre_r1_dir = str(Path(tmp_root) / "pre_r1")
    tmp_r2_dir = str(Path(tmp_root) / "r2")

    # ------------------------------------------------------------------
    # Stage 0 & 1: Read staging & Global Exact Dedup
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.1b] Stage 0-1: Reading staging and running deterministic global exact dedup...")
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
    print("[S2.1b] Stage 2-4: Absurd coords, vehicle-day >50% outside bbox, and bbox filter...")
    is_absurd = (
        F.col("x").isNull()
        | F.col("y").isNull()
        | (F.abs(F.col("x")) > F.lit(180.0))
        | (F.abs(F.col("y")) > F.lit(90.0))
    )
    is_std = F.col("x").between(lng_min, lng_max) & F.col("y").between(lat_min, lat_max)
    is_swp = (~is_std) & F.col("x").between(lat_min, lat_max) & F.col("y").between(lng_min, lng_max)
    in_bbox = is_std | is_swp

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
    # Stage 5a (R1): Pre-R1/R2 pair metrics + aux-stream detection + R1 moving dup fix
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.1b] Stage 5a: Computing pre-R1/R2 pairs, is_aux_stream_vd, and R1 moving dup-fix...")
    post_bbox_df = (
        dedup_df.filter((~is_absurd) & (~is_dropped_vd) & in_bbox)
        .withColumn("lat", F.when(is_swp, F.col("x")).otherwise(F.col("y")))
        .withColumn("lng", F.when(is_swp, F.col("y")).otherwise(F.col("x")))
        .withColumn("speed_kmh", F.coalesce(F.col("speed").cast("double"), F.lit(0.0)))
        .withColumn("ignition", F.coalesce(F.col("ignition"), F.lit(False)))
        .withColumn("door_up", F.coalesce(F.col("door_up"), F.lit(False)))
        .withColumn("door_down", F.coalesce(F.col("door_down"), F.lit(False)))
        .withColumn("aircon", F.coalesce(F.col("aircon"), F.lit(False)))
        .withColumn("sos", F.coalesce(F.col("sos"), F.lit(False)))
        .withColumn("working", F.coalesce(F.col("working"), F.lit(False)))
        .drop("speed", "x", "y", "heading", "msgType")
    )

    # Pre-R1/R2 consecutive pairs (for is_aux_stream_vd and Gate 2 BEFORE)
    w_veh = Window.partitionBy("vehicle").orderBy("datetime")
    pre_dt_prev = F.col("datetime") - F.lag("datetime").over(w_veh)
    pre_dist_prev_m = haversine_m_expr(
        F.col("lat"), F.col("lng"), F.lag("lat").over(w_veh), F.lag("lng").over(w_veh)
    )

    # R1: group by (vehicle, round(lat,5), round(lng,5), speed_kmh) for speed_kmh > 0
    # Zero-skew guard: when speed_kmh <= 0, include datetime in partition key so each row is singleton
    r1_lat = F.round(F.col("lat"), nd_round_dec)
    r1_lng = F.round(F.col("lng"), nd_round_dec)
    r1_zero_guard = F.when(F.col("speed_kmh") > F.lit(0.0), F.lit(0)).otherwise(F.col("datetime"))
    w_r1 = Window.partitionBy("vehicle", r1_lat, r1_lng, "speed_kmh", r1_zero_guard).orderBy("datetime")
    r1_prev_dt = F.lag("datetime").over(w_r1)
    r1_next_dt = F.lead("datetime").over(w_r1)
    is_r1_dup_fix = (F.col("speed_kmh") > F.lit(0.0)) & (
        (r1_prev_dt.isNotNull() & ((F.col("datetime") - r1_prev_dt) <= F.lit(dup_fix_window_sec)))
        | (r1_next_dt.isNotNull() & ((r1_next_dt - F.col("datetime")) <= F.lit(dup_fix_window_sec)))
    )

    pre_r1_df = (
        post_bbox_df.withColumn("pre_dt_prev", pre_dt_prev)
        .withColumn("pre_dist_prev_m", pre_dist_prev_m)
        .withColumn("is_r1_dup_fix", is_r1_dup_fix)
    )
    pre_r1_df.write.mode("overwrite").parquet(tmp_pre_r1_dir)
    pre_r1_read = spark.read.parquet(tmp_pre_r1_dir)
    timings["stage5a_r1_materialize_s"] = round(time.time() - ts_stage, 2)

    # Compute is_aux_stream_vd (r1_dropped / pre_r1_rows > aux_stream_vehday_r1_pct) + Gate 2 BEFORE + R1 drop counts by day
    ts_stage = time.time()
    aux_vd_rows = (
        pre_r1_read.groupBy("vehicle", "date_vn")
        .agg(
            F.count("*").alias("pre_r1_rows"),
            F.sum(F.when(F.col("is_r1_dup_fix"), 1).otherwise(0)).alias("r1_dropped"),
        )
        .collect()
    )
    aux_vd_keys: List[str] = []
    aux_vd_count_by_date: Dict[str, int] = {}
    total_vd_count_by_date: Dict[str, int] = {}
    for r in aux_vd_rows:
        d = str(r["date_vn"])
        pre_c = int(r["pre_r1_rows"])
        r1_c = int(r["r1_dropped"])
        total_vd_count_by_date[d] = total_vd_count_by_date.get(d, 0) + 1
        if pre_c > 0 and (100.0 * r1_c / pre_c) > aux_vd_r1_pct:
            aux_vd_keys.append(f"{r['vehicle']}|{d}")
            aux_vd_count_by_date[d] = aux_vd_count_by_date.get(d, 0) + 1

    gate2_before = _compute_pair_metrics(
        pre_r1_read, gate2_dates, "pre_dt_prev", "pre_dist_prev_m", max_seg_dt, nd_max_dt, max_spd
    )

    r1_day_rows = (
        pre_r1_read.groupBy("date_vn")
        .agg(
            F.count("*").alias("pre_r1_rows"),
            F.sum(F.when(F.col("is_r1_dup_fix"), 1).otherwise(0)).alias("r1_dropped"),
        )
        .orderBy("date_vn")
        .collect()
    )
    pre_r1_total = sum(int(r["pre_r1_rows"]) for r in r1_day_rows)
    assert pre_r1_total == rows_after_bbox, f"Pre-R1 count mismatch: {pre_r1_total} != {rows_after_bbox}"
    dropped_r1 = sum(int(r["r1_dropped"]) for r in r1_day_rows)
    rows_after_r1 = rows_after_bbox - dropped_r1
    r1_by_day_map = {str(r["date_vn"]): (int(r["pre_r1_rows"]), int(r["r1_dropped"])) for r in r1_day_rows}
    timings["stage5a_aux_and_gate2_before_s"] = round(time.time() - ts_stage, 2)
    print(
        f"  R1 dropped={dropped_r1:,} -> after_R1={rows_after_r1:,} | "
        f"aux_stream_vd={len(aux_vd_keys):,} [{timings['stage5a_r1_materialize_s']}s + {timings['stage5a_aux_and_gate2_before_s']}s]"
    )

    # ------------------------------------------------------------------
    # Stage 5b (R2) & Stage 6 (Speed filter) + Outage/Aux flags
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print("[S2.1b] Stage 5b-6: Running R2 (dt<=9s) on post-R1 pings, speed filter, outage & aux flags...")
    post_r1_df = pre_r1_read.filter(~F.col("is_r1_dup_fix")).drop("pre_dt_prev", "pre_dist_prev_m", "is_r1_dup_fix")

    r2_prev_dt = F.lag("datetime").over(w_veh)
    r2_prev_lat = F.lag("lat").over(w_veh)
    r2_prev_lng = F.lag("lng").over(w_veh)
    r2_dt_prev = F.col("datetime") - r2_prev_dt
    r2_dist_prev_m = haversine_m_expr(F.col("lat"), F.col("lng"), r2_prev_lat, r2_prev_lng)
    r2_same_pos = (
        (F.round(F.col("lat"), nd_round_dec) == F.round(r2_prev_lat, nd_round_dec))
        & (F.round(F.col("lng"), nd_round_dec) == F.round(r2_prev_lng, nd_round_dec))
    )
    is_r2_near_dup = (
        r2_prev_dt.isNotNull()
        & (r2_dt_prev > F.lit(0))
        & (r2_dt_prev <= F.lit(nd_max_dt))
        & (r2_same_pos | (r2_dist_prev_m < F.lit(nd_max_dist_m)))
    )

    slot_15m_col = F.col("hour_vn") * F.lit(slots_per_hour) + F.floor(F.col("minute_vn") / F.lit(slot_min)).cast("int")
    slot_start_col = F.format_string(
        "%02d:%02d",
        F.col("hour_vn"),
        (F.floor(F.col("minute_vn") / F.lit(slot_min)) * F.lit(slot_min)).cast("int"),
    )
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

    outage_lookup_df = (
        spark.read.option("header", True)
        .csv(str(outage_csv))
        .select(F.trim(F.col("date_vn")).alias("date_vn"), F.trim(F.col("slot_start")).alias("slot_start"))
        .distinct()
        .withColumn("_is_outage", F.lit(True))
    )

    is_aux_vd_col = (
        F.concat_ws("|", F.col("vehicle"), F.col("date_vn")).isin(aux_vd_keys)
        if aux_vd_keys
        else F.lit(False)
    )

    r2_df = (
        post_r1_df.withColumn("is_r2_near_dup", is_r2_near_dup)
        .withColumn("is_valid_speed", F.col("speed_kmh").between(min_spd, max_spd))
        .withColumn("is_dwell", (~F.col("ignition")) | F.col("door_up") | F.col("door_down"))
        .withColumn("slot_15m", slot_15m_col)
        .withColumn("slot_start", slot_start_col)
        .withColumn("day_type", day_type_col)
        .withColumn("cell_id", cell_id_col)
        .withColumn("is_aux_stream_vd", is_aux_vd_col)
        .join(F.broadcast(outage_lookup_df), on=["date_vn", "slot_start"], how="left")
        .withColumn("is_outage_slot", F.coalesce(F.col("_is_outage"), F.lit(False)))
        .drop("_is_outage")
    )
    r2_df.write.mode("overwrite").parquet(tmp_r2_dir)
    r2_read = spark.read.parquet(tmp_r2_dir)
    timings["stage5b_r2_materialize_s"] = round(time.time() - ts_stage, 2)

    # R2 & Speed counts + Gate 2 AFTER (on post-R1+R2, before speed filter, with 1-day prior context)
    ts_stage = time.time()
    r2_day_rows = (
        r2_read.groupBy("date_vn")
        .agg(
            F.count("*").alias("pre_r2_rows"),
            F.sum(F.when(F.col("is_r2_near_dup"), 1).otherwise(0)).alias("r2_dropped"),
            F.sum(F.when((~F.col("is_r2_near_dup")) & (~F.col("is_valid_speed")), 1).otherwise(0)).alias("spd_dropped"),
            F.sum(F.when((~F.col("is_r2_near_dup")) & F.col("is_valid_speed"), 1).otherwise(0)).alias("rows_out"),
        )
        .orderBy("date_vn")
        .collect()
    )
    pre_r2_total = sum(int(r["pre_r2_rows"]) for r in r2_day_rows)
    assert pre_r2_total == rows_after_r1, f"Pre-R2 count mismatch: {pre_r2_total} != {rows_after_r1}"
    dropped_r2 = sum(int(r["r2_dropped"]) for r in r2_day_rows)
    rows_after_r2 = rows_after_r1 - dropped_r2
    dropped_speed = sum(int(r["spd_dropped"]) for r in r2_day_rows)
    rows_out = sum(int(r["rows_out"]) for r in r2_day_rows)
    assert rows_after_r2 - dropped_speed == rows_out
    r2_by_day_map = {str(r["date_vn"]): (int(r["pre_r2_rows"]), int(r["r2_dropped"])) for r in r2_day_rows}

    post_r1_r2_sub = (
        r2_read.filter(F.col("date_vn").isin(gate2_context_dates) & (~F.col("is_r2_near_dup")))
        .select("vehicle", "datetime", "date_vn", "lat", "lng")
    )
    post_pairs_df = (
        post_r1_r2_sub.withColumn("post_dt_prev", F.col("datetime") - F.lag("datetime").over(w_veh))
        .withColumn(
            "post_dist_prev_m",
            haversine_m_expr(F.col("lat"), F.col("lng"), F.lag("lat").over(w_veh), F.lag("lng").over(w_veh)),
        )
    )
    gate2_after = _compute_pair_metrics(
        post_pairs_df, gate2_dates, "post_dt_prev", "post_dist_prev_m", max_seg_dt, nd_max_dt, max_spd
    )
    timings["stage5b_gate2_after_s"] = round(time.time() - ts_stage, 2)
    print(f"  R2 dropped={dropped_r2:,} | speed_dropped={dropped_speed:,} -> rows_out={rows_out:,} [{timings['stage5b_r2_materialize_s']}s + {timings['stage5b_gate2_after_s']}s]")

    # ------------------------------------------------------------------
    # Write final cleaned pings lake partitioned by date_vn
    # ------------------------------------------------------------------
    ts_stage = time.time()
    print(f"[S2.1b] Writing final Parquet lake to {out_pings_dir} (partitioned by date_vn)...")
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
        "is_aux_stream_vd",
        "shard_id",
        "date_vn",
    ]
    final_df = r2_read.filter((~F.col("is_r2_near_dup")) & F.col("is_valid_speed")).select(*final_cols)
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
    print("[S2.1b] Verifying written Parquet lake on disk and computing Gate 3 & Gate 4...")
    disk_df = spark.read.parquet(str(out_pings_dir))
    daily_disk_rows = (
        disk_df.groupBy("date_vn")
        .agg(
            F.count("*").alias("rows_out"),
            F.countDistinct("vehicle").alias("active_vehicles"),
            F.sum(F.when(F.col("is_outage_slot"), 1).otherwise(0)).alias("outage_slot_pings"),
            F.sum(F.when(F.col("is_aux_stream_vd"), 1).otherwise(0)).alias("aux_stream_vd_pings"),
        )
        .orderBy("date_vn")
        .collect()
    )
    rows_out_on_disk = sum(int(r["rows_out"]) for r in daily_disk_rows)
    assert rows_out_on_disk == rows_out, f"Disk count {rows_out_on_disk} != expected {rows_out}"

    daily_summary_list: List[Dict[str, Any]] = []
    outage_pings_by_day: List[Dict[str, Any]] = []
    r1_r2_by_day: List[Dict[str, Any]] = []
    aux_vd_by_day: List[Dict[str, Any]] = []
    total_outage_slot_pings = 0
    total_aux_vd_pings = 0

    non_aux_r1_pcts: List[Tuple[str, float]] = []
    aux_days: List[str] = []
    for r in daily_disk_rows:
        d = str(r["date_vn"])
        c_out = int(r["rows_out"])
        c_veh = int(r["active_vehicles"])
        c_outage = int(r["outage_slot_pings"])
        c_aux_p = int(r["aux_stream_vd_pings"])
        dt_lbl = _day_type(d, holidays, comp_workdays)
        total_outage_slot_pings += c_outage
        total_aux_vd_pings += c_aux_p

        pre_r1_c, r1_drop_c = r1_by_day_map[d]
        pre_r2_c, r2_drop_c = r2_by_day_map[d]
        r1_pct = round(100.0 * r1_drop_c / pre_r1_c, 4) if pre_r1_c else 0.0
        r2_pct = round(100.0 * r2_drop_c / pre_r2_c, 4) if pre_r2_c else 0.0
        n_aux_vd = aux_vd_count_by_date.get(d, 0)
        n_tot_vd = total_vd_count_by_date.get(d, c_veh)
        is_aux_day = n_aux_vd >= aux_day_min_flagged_vd

        if is_aux_day:
            aux_days.append(d)
        else:
            non_aux_r1_pcts.append((d, r1_pct))

        r1_r2_by_day.append({
            "date_vn": d,
            "day_type": dt_lbl,
            "pre_r1_rows": pre_r1_c,
            "r1_dropped": r1_drop_c,
            "r1_dropped_pct": r1_pct,
            "r2_dropped": r2_drop_c,
            "r2_dropped_pct": r2_pct,
            "aux_stream_vehicle_days": n_aux_vd,
            "total_vehicle_days": n_tot_vd,
            "is_aux_day": is_aux_day,
        })
        aux_vd_by_day.append({
            "date_vn": d,
            "aux_stream_vehicle_days": n_aux_vd,
            "total_vehicle_days": n_tot_vd,
            "aux_stream_vd_pct": round(100.0 * n_aux_vd / n_tot_vd, 4) if n_tot_vd else 0.0,
            "aux_stream_vd_pings_out": c_aux_p,
        })
        daily_summary_list.append({
            "date_vn": d,
            "day_type": dt_lbl,
            "is_boundary_partial_day": d in boundary_dates,
            "rows_out": c_out,
            "active_vehicles": c_veh,
            "outage_slot_pings": c_outage,
            "aux_stream_vehicle_days": n_aux_vd,
        })
        if c_outage > 0:
            outage_pings_by_day.append({
                "date_vn": d,
                "outage_slot_pings": c_outage,
                "total_pings_out": c_out,
                "outage_slot_pct": round(100.0 * c_outage / c_out, 4) if c_out else 0.0,
            })

    parquet_files = list(out_pings_dir.rglob("*.parquet"))
    total_bytes = sum(p.stat().st_size for p in parquet_files)
    partition_dirs = sorted(p.name for p in out_pings_dir.glob("date_vn=*") if p.is_dir())
    timings["stage_verify_disk_s"] = round(time.time() - ts_stage, 2)

    spark.stop()
    total_runtime_s = round(time.time() - t0, 2)

    # Funnel steps accounting (with 5a R1 and 5b R2 separated)
    funnel_steps = [
        {
            "step": "1",
            "name": "exact_dedup",
            "rule": f"global deterministic dedup on (vehicle, datetime); round x/y={coord_round_dec}, max non-null, min shard_id",
            "rows_in": rows_in,
            "rows_dropped": dropped_exact_dedup,
            "rows_out": rows_after_exact_dedup,
            "dropped_pct_of_in": round(100.0 * dropped_exact_dedup / rows_in, 4),
        },
        {
            "step": "2",
            "name": "drop_absurd_coords",
            "rule": "drop null x/y or |x| > 180 or |y| > 90; normalize coords (std x=lng, y=lat)",
            "rows_in": rows_after_exact_dedup,
            "rows_dropped": dropped_absurd_coords,
            "rows_out": rows_after_absurd,
            "dropped_pct_of_in": round(100.0 * dropped_absurd_coords / rows_in, 6),
        },
        {
            "step": "3",
            "name": "drop_vehicle_days_outside_bbox",
            "rule": f"drop (vehicle, date_vn) with > {veh_day_max_out_pct}% pings outside HCMC bbox (pre-bbox filter)",
            "rows_in": rows_after_absurd,
            "rows_dropped": dropped_vd_rows,
            "rows_out": rows_after_vd,
            "dropped_pct_of_in": round(100.0 * dropped_vd_rows / rows_in, 4),
        },
        {
            "step": "4",
            "name": "filter_bbox",
            "rule": f"keep lat in [{lat_min}, {lat_max}] and lng in [{lng_min}, {lng_max}]",
            "rows_in": rows_after_vd,
            "rows_dropped": dropped_bbox_rows,
            "rows_out": rows_after_bbox,
            "dropped_pct_of_in": round(100.0 * dropped_bbox_rows / rows_in, 4),
        },
        {
            "step": "5a",
            "name": "drop_r1_moving_dup_fix",
            "rule": f"R1: group (vehicle, round(lat,{nd_round_dec}), round(lng,{nd_round_dec}), speed>0); drop ALL pings with another in group within <= {dup_fix_window_sec}s",
            "rows_in": rows_after_bbox,
            "rows_dropped": dropped_r1,
            "rows_out": rows_after_r1,
            "dropped_pct_of_in": round(100.0 * dropped_r1 / rows_in, 4),
        },
        {
            "step": "5b",
            "name": "drop_r2_near_dup",
            "rule": f"R2: on remaining pings ordered by (vehicle, datetime), drop if 0 < dt <= {nd_max_dt}s AND (round({nd_round_dec}) equal OR dist < {nd_max_dist_m}m)",
            "rows_in": rows_after_r1,
            "rows_dropped": dropped_r2,
            "rows_out": rows_after_r2,
            "dropped_pct_of_in": round(100.0 * dropped_r2 / rows_in, 4),
        },
        {
            "step": "6",
            "name": "filter_speed",
            "rule": f"protobuf3 coalesce (speed->0, ignition/door->False); keep speed_kmh in [{min_spd}, {max_spd}]",
            "rows_in": rows_after_r2,
            "rows_dropped": dropped_speed,
            "rows_out": rows_out,
            "dropped_pct_of_in": round(100.0 * dropped_speed / rows_in, 6),
        },
    ]

    total_dropped = sum(s["rows_dropped"] for s in funnel_steps)
    accounting_ok = (rows_in - total_dropped == rows_out) and (rows_out == rows_out_on_disk)
    assert accounting_ok, f"Funnel accounting failed: {rows_in} - {total_dropped} != {rows_out} (disk={rows_out_on_disk})"

    # Gate 2 pass evaluation (ALL aux_check_dates <= max_speed_gt85_pct_after & ref not increased)
    ref_before_pct = gate2_before[ref_normal_date]["pct_dt_1_60s_speed_gt_85"]
    ref_after_pct = gate2_after[ref_normal_date]["pct_dt_1_60s_speed_gt_85"]
    aux_checks_by_date = {
        d: gate2_after[d]["pct_dt_1_60s_speed_gt_85"] <= max_gt85_after_pct for d in aux_check_dates
    }
    all_aux_le_max = bool(aux_check_dates) and all(aux_checks_by_date.values())
    gate2_pass = (ref_after_pct <= ref_before_pct) and all_aux_le_max

    # Gate 3 pass evaluation (non-aux days must be non-empty AND all have R1 <= 2%)
    max_non_aux_r1 = max((p for _, p in non_aux_r1_pcts), default=0.0)
    non_aux_exceeding_2pct = [{"date_vn": d, "r1_dropped_pct": p} for d, p in non_aux_r1_pcts if p > 2.0]
    gate3_pass = (len(non_aux_r1_pcts) > 0) and (len(non_aux_exceeding_2pct) == 0)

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
        "gate_2_speed_gt85_before_after": {
            "reference_normal_date": ref_normal_date,
            "aux_check_dates": aux_check_dates,
            "max_speed_gt85_pct_after_threshold": max_gt85_after_pct,
            "before_r1_r2": gate2_before,
            "after_r1_r2": gate2_after,
            "checks": {
                "ref_date_not_increased": ref_after_pct <= ref_before_pct,
                "aux_check_dates_le_threshold": aux_checks_by_date,
                "all_aux_check_dates_le_threshold": all_aux_le_max,
                "gate_2_pass": gate2_pass,
            },
        },
        "gate_3_r1_drop_pct_by_date": {
            "aux_day_min_flagged_vd": aux_day_min_flagged_vd,
            "aux_days_count": len(aux_days),
            "aux_days": aux_days,
            "non_aux_days_count": len(non_aux_r1_pcts),
            "max_r1_pct_on_non_aux_days": max_non_aux_r1,
            "non_aux_days_exceeding_2pct": non_aux_exceeding_2pct,
            "gate_3_pass": gate3_pass,
            "by_date_vn": r1_r2_by_day,
        },
        "gate_4_outage_slot_pings_by_date": {
            "total_outage_slot_pings": total_outage_slot_pings,
            "total_outage_slot_pct_of_out": round(100.0 * total_outage_slot_pings / rows_out, 4) if rows_out else 0.0,
            "days_with_outage_pings": len(outage_pings_by_day),
            "by_date_vn": outage_pings_by_day,
        },
        "aux_stream_vehicle_days": {
            "r1_drop_threshold_pct": aux_vd_r1_pct,
            "aux_day_min_flagged_vd": aux_day_min_flagged_vd,
            "total_flagged_vehicle_days": len(aux_vd_keys),
            "total_flagged_pings_out": total_aux_vd_pings,
            "total_flagged_pings_pct_of_out": round(100.0 * total_aux_vd_pings / rows_out, 4) if rows_out else 0.0,
            "aux_days_count": len(aux_days),
            "aux_days": aux_days,
            "by_date_vn": aux_vd_by_day,
        },
        "dropped_vehicle_days_outside_bbox": {
            "threshold_pct": veh_day_max_out_pct,
            "count_vehicle_days": len(dropped_vehicle_days),
            "total_pings_dropped": dropped_vd_rows,
            "vehicle_days": dropped_vehicle_days,
        },
        "daily_output_summary_vn": daily_summary_list,
    }

    out_json = write_result(
        "02_etl_funnel.json",
        result_data,
        script="pipelines/batch/02_etl.py",
        input_ref=f"{cfg['paths']['lake_staging']} + results/01_outage_slots.csv",
        date_range=[cal["dataset_start_ict"][:10], cal["dataset_end_ict"][:10]],
        filters="exact_dedup -> drop_absurd -> drop_veh_day_gt50pct_out -> bbox -> R1(dup_fix_30s) -> R2(near_dup_9s) -> speed_0_85; attach is_outage_slot, is_aux_stream_vd",
        rows_in=rows_in,
        runtime_s=total_runtime_s,
    )
    print(f"[S2.1b] DONE in {total_runtime_s}s! Wrote {out_json}")
    print(f"  rows_in={rows_in:,} -> rows_out={rows_out:,} ({result_data['summary']['retained_pct']}%) | size={result_data['summary']['output_parquet_size_gb']} GB")
    print(f"  G1={accounting_ok} | G2={gate2_pass} | G3={gate3_pass}")


if __name__ == "__main__":
    main()
