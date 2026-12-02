"""Shared feature column schema for RQ2 Forecasting (S6.1, S6.2, S6.3)."""
from __future__ import annotations

FEATURE_COLS = [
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
    "is_event",
]
