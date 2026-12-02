"""
Single-source-of-truth PySpark baseline computation (`PLAN.md` S3.2, REVIEW #2-P2c).

Anti-leakage guarantee:
  Every function asserts `max(date_vn) <= splits.train_end` before computing any statistic.

Definitions (`PLAN.md` S3.2):
  1. `v_ff(cell)` = P85 of `v_sm_kmh` (cell-slot space-mean speed, matching the numerator of `r = v_sm / v_ff`)
     on TRAIN, `weekday`, `hour_vn in temporal.free_flow_hours`, `NOT is_outage_slot`,
     and `total_dt_sec >= thresholds.min_cell_slot_dt_sec`.
     - If a cell has `< temporal.min_ff_cell_slots` slots -> fallback to ALL `day_type` and
       `hour_vn in temporal.free_flow_fallback_hours` (`[5, 6, 21, 22]`).
     - If still `< temporal.min_ff_cell_slots` -> `v_ff_kmh = null`, `ff_source = "none"`
       (NEVER filled with citywide median).
  2. Historical profile `(cell_id, day_type, slot_15m)` = median `v_sm_kmh` on TRAIN,
     `NOT is_outage_slot`, `total_dt_sec >= min_cell_slot_dt_sec`, with `n_days = countDistinct(date_vn)`.
     Groups with `n_days < temporal.min_profile_days` get `v_hist_median_kmh = null`.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple


def assert_train_only(df, train_end: str) -> Tuple[str, int, List[str]]:
    """
    Verifies that `df` contains ONLY dates `<= train_end` and is non-empty.
    Raises `AssertionError` if any date exceeds `train_end` or if `df` has 0 dates.
    Returns `(max_date, n_days, sorted_dates)`.
    """
    from pyspark.sql import functions as F

    dates = sorted(str(r["date_vn"]) for r in df.select("date_vn").distinct().collect() if r["date_vn"] is not None)
    assert len(dates) > 0, "Train DataFrame has 0 distinct dates!"
    max_date = dates[-1]
    assert max_date <= train_end, (
        f"DATA LEAKAGE DETECTED: max(date_vn)={max_date} > splits.train_end={train_end}!"
    )
    return max_date, len(dates), dates


def compute_free_flow(train_cs_df, cfg: Dict[str, Any], *, min_dist_m: Optional[float] = None):
    """
    Computes per-cell free-flow speed `v_ff_kmh` (exact P85 of cell-slot `v_sm_kmh`) on TRAIN only.
    Filters `NOT is_outage_slot` and `total_dist_m >= thresholds.min_cell_slot_dist_m` (speed-invariant).
    Returns DataFrame with columns: `cell_id`, `v_ff_kmh`, `ff_source`, `ff_n_slots`.
    """
    from pyspark.sql import functions as F

    train_end = str(cfg["splits"]["train_end"])
    assert_train_only(train_cs_df, train_end)

    temp = cfg["temporal"]
    th = cfg["thresholds"]
    ff_hours = [int(h) for h in temp["free_flow_hours"]]
    fb_hours = [int(h) for h in temp["free_flow_fallback_hours"]]
    ff_pct = float(temp["free_flow_percentile"])
    min_slots = int(temp["min_ff_cell_slots"])
    dist_thresh = float(th["min_cell_slot_dist_m"]) if min_dist_m is None else float(min_dist_m)

    all_cells = train_cs_df.select("cell_id").distinct()
    eligible = train_cs_df.filter((~F.col("is_outage_slot")) & (F.col("total_dist_m") >= F.lit(dist_thresh)))

    primary_df = (
        eligible.filter((F.col("day_type") == F.lit("weekday")) & F.col("hour_vn").isin(ff_hours))
        .groupBy("cell_id")
        .agg(
            F.count("*").cast("int").alias("_n_primary"),
            F.expr(f"percentile(v_sm_kmh, {ff_pct})").cast("double").alias("_v_primary"),
        )
    )

    fallback_df = (
        eligible.filter(F.col("hour_vn").isin(fb_hours))
        .groupBy("cell_id")
        .agg(
            F.count("*").cast("int").alias("_n_fallback"),
            F.expr(f"percentile(v_sm_kmh, {ff_pct})").cast("double").alias("_v_fallback"),
        )
    )

    return (
        all_cells.join(primary_df, on="cell_id", how="left")
        .join(fallback_df, on="cell_id", how="left")
        .withColumn("_np", F.coalesce(F.col("_n_primary"), F.lit(0)))
        .withColumn("_nf", F.coalesce(F.col("_n_fallback"), F.lit(0)))
        .withColumn(
            "ff_source",
            F.when(F.col("_np") >= F.lit(min_slots), F.lit("free_flow_hours"))
            .when(F.col("_nf") >= F.lit(min_slots), F.lit("fallback_hours"))
            .otherwise(F.lit("none")),
        )
        .withColumn(
            "v_ff_kmh",
            F.when(F.col("_np") >= F.lit(min_slots), F.col("_v_primary"))
            .when(F.col("_nf") >= F.lit(min_slots), F.col("_v_fallback"))
            .otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "ff_n_slots",
            F.when(F.col("_np") >= F.lit(min_slots), F.col("_np")).otherwise(F.col("_nf")),
        )
        .select("cell_id", "v_ff_kmh", "ff_source", "ff_n_slots")
    )


def compute_hist_profile(train_cs_df, cfg: Dict[str, Any], *, min_dist_m: Optional[float] = None):
    """
    Computes historical profile `(cell_id, day_type, slot_15m)` = exact median `v_sm_kmh` on TRAIN only,
    excluding outage slots and requiring `total_dist_m >= thresholds.min_cell_slot_dist_m`.
    Groups with `n_days < temporal.min_profile_days` receive `v_hist_median_kmh = null`.
    """
    from pyspark.sql import functions as F

    train_end = str(cfg["splits"]["train_end"])
    assert_train_only(train_cs_df, train_end)

    min_days = int(cfg["temporal"]["min_profile_days"])
    dist_thresh = float(cfg["thresholds"]["min_cell_slot_dist_m"]) if min_dist_m is None else float(min_dist_m)

    eligible = train_cs_df.filter((~F.col("is_outage_slot")) & (F.col("total_dist_m") >= F.lit(dist_thresh)))

    return (
        eligible.groupBy("cell_id", "day_type", "slot_15m")
        .agg(
            F.countDistinct("date_vn").cast("int").alias("n_days"),
            F.expr("percentile(v_sm_kmh, 0.5)").cast("double").alias("_raw_median"),
            F.avg("n_buses").cast("double").alias("mean_n_buses"),
        )
        .withColumn(
            "v_hist_median_kmh",
            F.when(F.col("n_days") >= F.lit(min_days), F.col("_raw_median")).otherwise(F.lit(None).cast("double")),
        )
        .select("cell_id", "day_type", "slot_15m", "v_hist_median_kmh", "n_days", "mean_n_buses")
    )
