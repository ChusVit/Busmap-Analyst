"""
Single-source-of-truth PySpark cleaning & segmentation rules (`PLAN.md` S2.1–S2.3).

Every rule has ONE Spark implementation here; `02_etl.py`, `02_segments.py`,
streaming jobs, and `tests/test_cleaning_and_etl.py` all import and call these
exact functions (no duplicate Python/Spark implementations, no inline copies).
"""
from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

from .config import load_config


def normalize_coords_cols(cfg: Dict[str, Any]):
    """
    Returns Spark SQL Column expressions `(is_absurd, is_std, is_swp, in_bbox, lat_col, lng_col)`.
    Standard raw orientation is `x = lng, y = lat`. Only swaps if `(x, y)` is truly reversed.
    """
    from pyspark.sql import functions as F

    sp = cfg["spatial"]
    lat_min, lat_max = float(sp["lat_min"]), float(sp["lat_max"])
    lng_min, lng_max = float(sp["lng_min"]), float(sp["lng_max"])

    is_absurd = (
        F.col("x").isNull()
        | F.col("y").isNull()
        | (F.abs(F.col("x")) > F.lit(180.0))
        | (F.abs(F.col("y")) > F.lit(90.0))
    )
    is_std = F.col("x").between(lng_min, lng_max) & F.col("y").between(lat_min, lat_max)
    is_swp = (~is_std) & F.col("x").between(lat_min, lat_max) & F.col("y").between(lng_min, lng_max)
    in_bbox = is_std | is_swp
    lat_col = F.when(is_swp, F.col("x")).otherwise(F.col("y"))
    lng_col = F.when(is_swp, F.col("y")).otherwise(F.col("x"))
    return is_absurd, is_std, is_swp, in_bbox, lat_col, lng_col


def haversine_m_expr(lat1_col, lng1_col, lat2_col, lng2_col):
    """Haversine distance in meters as a pure Spark SQL Column expression (no Python UDF)."""
    from pyspark.sql import functions as F

    lat1 = F.radians(lat1_col)
    lat2 = F.radians(lat2_col)
    dlat = lat2 - lat1
    dlng = F.radians(lng2_col - lng1_col)
    a = F.pow(F.sin(dlat / 2.0), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlng / 2.0), 2)
    return F.lit(6371000.0) * F.lit(2.0) * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))))


def cell_id_expr(lat_col, lng_col, cfg: Dict[str, Any]):
    """Maps `(lat_col, lng_col)` to a ~275m grid cell ID using `config/project.yaml` spatial bounds."""
    from pyspark.sql import functions as F

    sp = cfg["spatial"]
    lat_min = float(sp["lat_min"])
    lng_min = float(sp["lng_min"])
    grid_step = float(sp["grid_deg_step"])

    return F.concat(
        F.lit("hcmc_"),
        F.floor((lat_col - F.lit(lat_min)) / F.lit(grid_step)).cast("string"),
        F.lit("_"),
        F.floor((lng_col - F.lit(lng_min)) / F.lit(grid_step)).cast("string"),
    )


def slot_cols(cfg: Dict[str, Any]) -> Tuple[Any, Any]:
    """
    Returns `(slot_15m_col, slot_start_col)` Spark Column expressions computed from
    `hour_vn` and `minute_vn` using `temporal.window_minutes` from `cfg`.
    """
    from pyspark.sql import functions as F

    slot_min = int(cfg["temporal"]["window_minutes"])
    slots_per_hour = 60 // slot_min

    slot_15m_col = F.col("hour_vn") * F.lit(slots_per_hour) + F.floor(F.col("minute_vn") / F.lit(slot_min)).cast("int")
    slot_start_col = F.format_string(
        "%02d:%02d",
        F.col("hour_vn"),
        (F.floor(F.col("minute_vn") / F.lit(slot_min)) * F.lit(slot_min)).cast("int"),
    )
    return slot_15m_col, slot_start_col


def add_vn_time_cols(df, cfg: Dict[str, Any]):
    """
    Converts UTC Unix epoch `datetime` -> `Asia/Ho_Chi_Minh` (`date_vn`, `hour_vn`, `minute_vn`)
    and attaches `slot_15m`, `slot_start` via `slot_cols(cfg)`.
    """
    from pyspark.sql import functions as F

    tz_name = cfg["project"]["timezone"]
    slot_15m_col, slot_start_col = slot_cols(cfg)
    return (
        df.withColumn("_ts_utc", F.to_timestamp(F.from_unixtime(F.col("datetime"))))
        .withColumn("_ts_vn", F.from_utc_timestamp(F.col("_ts_utc"), tz_name))
        .withColumn("date_vn", F.date_format(F.col("_ts_vn"), "yyyy-MM-dd"))
        .withColumn("hour_vn", F.hour(F.col("_ts_vn")))
        .withColumn("minute_vn", F.minute(F.col("_ts_vn")))
        .withColumn("slot_15m", slot_15m_col)
        .withColumn("slot_start", slot_start_col)
        .drop("_ts_utc", "_ts_vn")
    )


def dedup_exact_global(df, coord_round_decimals: int = 6):
    """
    Deterministic global exact deduplication on `(vehicle, datetime)` per `PLAN.md` S2.1:
      1. Round `x`, `y` to `coord_round_decimals` (6)
      2. Prefer record with the most non-null payload fields
      3. Tie-break by smallest `shard_id` (then rounded x, y for complete determinism)
    """
    from pyspark.sql import Window, functions as F

    payload_cols = [
        c for c in ["driver", "speed", "heading", "ignition", "aircon", "door_up", "door_down", "sos", "working", "x", "y"]
        if c in df.columns
    ]
    non_null_score = sum(F.when(F.col(c).isNotNull(), 1).otherwise(0) for c in payload_cols)

    x_r = F.round(F.col("x"), coord_round_decimals)
    y_r = F.round(F.col("y"), coord_round_decimals)

    order_cols = [non_null_score.desc()]
    if "shard_id" in df.columns:
        order_cols.append(F.col("shard_id").asc_nulls_last())
    order_cols.extend([x_r.asc_nulls_last(), y_r.asc_nulls_last()])

    w = Window.partitionBy("vehicle", "datetime").orderBy(*order_cols)
    return (
        df.withColumn("x", x_r)
        .withColumn("y", y_r)
        .withColumn("_rn_dedup", F.row_number().over(w))
        .filter(F.col("_rn_dedup") == 1)
        .drop("_rn_dedup")
    )


def flag_r1_moving_dup_fix(df, cfg: Dict[str, Any]):
    """
    R1 (`PLAN.md` S2.1b): flag ALL copies of moving duplicate fixes (`speed_kmh > 0`)
    grouped by `(vehicle, round(lat, 5), round(lng, 5), speed_kmh)` within `<= cleaning.dup_fix_window_sec`.
    Does not touch stationary pings (`speed_kmh == 0`).
    """
    from pyspark.sql import Window, functions as F

    cl = cfg["cleaning"]
    dup_fix_window_sec = int(cl["dup_fix_window_sec"])
    round_decimals = int(cl["near_dup_round_decimals"])

    r1_lat = F.round(F.col("lat"), round_decimals)
    r1_lng = F.round(F.col("lng"), round_decimals)
    r1_zero_guard = F.when(F.col("speed_kmh") > F.lit(0.0), F.lit(0)).otherwise(F.col("datetime"))
    w_r1 = Window.partitionBy("vehicle", r1_lat, r1_lng, "speed_kmh", r1_zero_guard).orderBy("datetime")
    r1_prev_dt = F.lag("datetime").over(w_r1)
    r1_next_dt = F.lead("datetime").over(w_r1)
    is_r1 = (F.col("speed_kmh") > F.lit(0.0)) & (
        (r1_prev_dt.isNotNull() & ((F.col("datetime") - r1_prev_dt) <= F.lit(dup_fix_window_sec)))
        | (r1_next_dt.isNotNull() & ((r1_next_dt - F.col("datetime")) <= F.lit(dup_fix_window_sec)))
    )
    return df.withColumn("is_r1_dup_fix", is_r1)


def flag_r2_near_dup(df, cfg: Dict[str, Any]):
    """
    R2 (`PLAN.md` S2.1b): on pings ordered by `(vehicle, datetime)`, flag ping i if
    `0 < dt <= cleaning.near_dup_max_dt_sec` AND (`round(lat, lng, 5)` equal OR `haversine < cleaning.near_dup_max_dist_m`).
    """
    from pyspark.sql import Window, functions as F

    cl = cfg["cleaning"]
    max_dt_sec = int(cl["near_dup_max_dt_sec"])
    round_decimals = int(cl["near_dup_round_decimals"])
    max_dist_m = float(cl["near_dup_max_dist_m"])

    w_veh = Window.partitionBy("vehicle").orderBy("datetime")
    prev_dt = F.lag("datetime").over(w_veh)
    prev_lat = F.lag("lat").over(w_veh)
    prev_lng = F.lag("lng").over(w_veh)
    dt_prev = F.col("datetime") - prev_dt
    dist_prev_m = haversine_m_expr(F.col("lat"), F.col("lng"), prev_lat, prev_lng)
    same_pos = (
        (F.round(F.col("lat"), round_decimals) == F.round(prev_lat, round_decimals))
        & (F.round(F.col("lng"), round_decimals) == F.round(prev_lng, round_decimals))
    )
    is_r2 = (
        prev_dt.isNotNull()
        & (dt_prev > F.lit(0))
        & (dt_prev <= F.lit(max_dt_sec))
        & (same_pos | (dist_prev_m < F.lit(max_dist_m)))
    )
    return df.withColumn("is_r2_near_dup", is_r2)


def build_segments(pings_df, cfg: Dict[str, Any]):
    """
    S2.2 consecutive-ping segment builder (`Window.partitionBy(vehicle, date_vn).orderBy(datetime)`):
    Computes `start_ts`, `end_ts`, `dt_sec`, `dist_m`, `v_seg_kmh`, `is_valid_dt`, `is_valid_v`,
    `is_valid_seg` (`0 < dt <= cleaning.max_segment_dt_sec` and `v_seg_kmh <= cleaning.max_valid_speed_kmh`),
    plus start-ping attributes (`prev_lat`, `prev_lng`, `reported_speed_start`, `prev_ignition`,
    `prev_door_up`, `prev_door_down`, `prev_hour_vn`, `prev_slot_15m`, `prev_slot_start`, `prev_is_outage`).
    """
    from pyspark.sql import Window, functions as F

    cl = cfg["cleaning"]
    max_seg_dt = int(cl["max_segment_dt_sec"])
    max_spd = float(cl["max_valid_speed_kmh"])

    w_vd = Window.partitionBy("vehicle", "date_vn").orderBy("datetime")
    pairs = (
        pings_df.withColumn("start_ts", F.lag("datetime").over(w_vd))
        .withColumn("prev_lat", F.lag("lat").over(w_vd))
        .withColumn("prev_lng", F.lag("lng").over(w_vd))
        .withColumn("reported_speed_start", F.lag("speed_kmh").over(w_vd))
        .withColumn("prev_ignition", F.lag("ignition").over(w_vd))
        .withColumn("prev_door_up", F.lag("door_up").over(w_vd))
        .withColumn("prev_door_down", F.lag("door_down").over(w_vd))
        .withColumn("prev_hour_vn", F.lag("hour_vn").over(w_vd))
        .withColumn("prev_slot_15m", F.lag("slot_15m").over(w_vd))
        .withColumn("prev_slot_start", F.lag("slot_start").over(w_vd))
        .withColumn("prev_is_outage", F.lag("is_outage_slot").over(w_vd))
        .filter(F.col("start_ts").isNotNull())
        .withColumn("end_ts", F.col("datetime"))
        .withColumn("dt_sec", (F.col("end_ts") - F.col("start_ts")).cast("int"))
        .withColumn("dist_m", haversine_m_expr(F.col("prev_lat"), F.col("prev_lng"), F.col("lat"), F.col("lng")))
        .withColumn(
            "v_seg_kmh",
            F.when(F.col("dt_sec") > 0, (F.col("dist_m") / F.col("dt_sec")) * F.lit(3.6)),
        )
    )
    is_valid_dt = (F.col("dt_sec") > 0) & (F.col("dt_sec") <= F.lit(max_seg_dt))
    is_valid_v = F.col("v_seg_kmh") <= F.lit(max_spd)
    return (
        pairs.withColumn("is_valid_dt", is_valid_dt)
        .withColumn("is_valid_v", is_valid_v)
        .withColumn("is_valid_seg", is_valid_dt & is_valid_v)
    )


def flag_dwell_seg(df):
    """
    S2.2 dwell flag on consecutive ping pairs:
    `is_dwell_seg = True` if door is open at either end OR `ignition == False` at either end.
    Requires columns: `prev_ignition`, `ignition`, `prev_door_up`, `prev_door_down`, `door_up`, `door_down`.
    """
    from pyspark.sql import functions as F

    return df.withColumn(
        "is_dwell_seg",
        (~F.col("prev_ignition"))
        | (~F.col("ignition"))
        | F.col("prev_door_up")
        | F.col("prev_door_down")
        | F.col("door_up")
        | F.col("door_down"),
    )


def flag_layover(df, cfg: Dict[str, Any]):
    """
    S2.2 contiguous layover flag via islands-and-gaps on valid segments:
    `is_layover = True` for every segment in a contiguous slow run (`v_seg_kmh < cleaning.layover_speed_kmh`
    with `start_ts == prev_end_ts`) whose total duration exceeds `cleaning.layover_min_minutes * 60`.
    Requires columns: `vehicle`, `date_vn`, `start_ts`, `end_ts`, `dt_sec`, `v_seg_kmh`.
    """
    from pyspark.sql import Window, functions as F

    cl = cfg["cleaning"]
    layover_spd = float(cl["layover_speed_kmh"])
    layover_min_sec = int(cl["layover_min_minutes"]) * 60

    w_seg = Window.partitionBy("vehicle", "date_vn").orderBy("start_ts")
    w_run = Window.partitionBy("vehicle", "date_vn", "_run_id")

    return (
        df.withColumn("_is_slow", F.col("v_seg_kmh") < F.lit(layover_spd))
        .withColumn("_prev_is_slow", F.lag("_is_slow").over(w_seg))
        .withColumn("_prev_end_ts", F.lag("end_ts").over(w_seg))
        .withColumn(
            "_new_run",
            F.when(
                (~F.col("_is_slow"))
                | (~F.coalesce(F.col("_prev_is_slow"), F.lit(False)))
                | (F.col("start_ts") != F.col("_prev_end_ts"))
                | F.col("_prev_end_ts").isNull(),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
        .withColumn("_run_id", F.sum("_new_run").over(w_seg))
        .withColumn("_run_dur_sec", F.sum("dt_sec").over(w_run))
        .withColumn("is_layover", F.col("_is_slow") & (F.col("_run_dur_sec") > F.lit(layover_min_sec)))
        .drop("_is_slow", "_prev_is_slow", "_prev_end_ts", "_new_run", "_run_id", "_run_dur_sec")
    )


def apply_pyspark_cleaning(df, cfg: Optional[Dict[str, Any]] = None):
    """
    Vectorized PySpark cleaning transformation for Streaming reuse (Phase 7).
    Delegates to the exact single-source functions above.
    """
    from pyspark.sql import functions as F

    cfg = cfg or load_config()
    cl = cfg["cleaning"]
    round_dec = int(cfg["profiling"]["coord_round_decimals"])
    min_spd = float(cl["min_valid_speed_kmh"])
    max_spd = float(cl["max_valid_speed_kmh"])

    is_absurd, _, _, in_bbox, lat_col, lng_col = normalize_coords_cols(cfg)

    cleaned = (
        df.filter(F.col("vehicle").isNotNull() & F.col("datetime").isNotNull())
        .filter((~is_absurd) & in_bbox)
        .withColumn("lat", F.round(lat_col, round_dec))
        .withColumn("lng", F.round(lng_col, round_dec))
        .withColumn("speed_kmh", F.coalesce(F.col("speed").cast("double"), F.lit(0.0)))
        .withColumn("ignition_clean", F.coalesce(F.col("ignition"), F.lit(False)))
        .withColumn("door_up_clean", F.coalesce(F.col("door_up"), F.lit(False)))
        .withColumn("door_down_clean", F.coalesce(F.col("door_down"), F.lit(False)))
        .filter(F.col("speed_kmh").between(min_spd, max_spd))
    )
    cleaned = add_vn_time_cols(cleaned, cfg)
    return (
        cleaned.withColumn(
            "is_dwell",
            (~F.col("ignition_clean")) | F.col("door_up_clean") | F.col("door_down_clean"),
        )
        .withColumn("cell_id", cell_id_expr(F.col("lat"), F.col("lng"), cfg))
    )
