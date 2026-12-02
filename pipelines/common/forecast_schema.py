"""Shared feature column schema for RQ2 Forecasting (S6.1b, S6.2, S6.3b)."""
from __future__ import annotations

from typing import List

# Note: `is_event` is intentionally omitted because train+val (2025-03-20..2025-04-17)
# contains 0 parade closure events, giving zero training signal.
BASE_FEATURE_COLS: List[str] = [
    "r_t",
    "r_lag1",
    "r_lag2",
    "r_t_missing",
    "lag1_missing",
    "lag2_missing",
    "n_buses_t",
    "nbr8_mean_r_t",
    "nbr8_missing",
    "hist_r_t",
    "v_ff_kmh",
    "hour_vn",
    "day_type_idx",
    "is_holiday",
]


def feature_cols_for_horizon(horizon_tag: str) -> List[str]:
    if horizon_tag == "h1_15m":
        return BASE_FEATURE_COLS + ["hist_r_h1", "hist_h1_fallback"]
    if horizon_tag == "h2_30m":
        return BASE_FEATURE_COLS + ["hist_r_h2", "hist_h2_fallback"]
    raise ValueError(f"Unknown horizon_tag: {horizon_tag}")


FEATURE_COLS = BASE_FEATURE_COLS + ["hist_r_h1", "hist_h1_fallback", "hist_r_h2", "hist_h2_fallback"]
