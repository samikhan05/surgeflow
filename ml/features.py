"""
SurgeFlow - features for the surge forecast model.

The SAME function is used for training (ml/train.py) and live prediction (ml/forecast_service.py),
so the model always sees features computed in exactly the same way.

Input: price records as published by the engine (one row per zone and window end).
Only information the live engine really has is used - no weather, no "event" flag.
"""

import os
import sys

import numpy as np
import pandas as pd

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
from config import ZONE_NAMES, ZONES  # noqa: E402

SLIDE_MS = 10_000          # the engine publishes a price every 10 s per zone
HORIZON_STEPS = 6          # predict 6 windows ahead = 60 s = 1 city hour
LAGS = (1, 3, 6)           # look back 10 s, 30 s and 60 s (= 10, 30, 60 city minutes)

ZONE_INDEX = {z: i for i, z in enumerate(ZONE_NAMES)}
ZONE_TYPE_INDEX = {"office": 0, "commercial": 1, "residential": 2}
BASE_COLS = ["requests", "available_drivers", "ratio", "target_multiplier", "smoothed_multiplier", "multiplier"]

FEATURES = (
    ["zone_id", "zone_type", "hour_sin", "hour_cos", "city_hour"]
    + BASE_COLS
    + [f"{c}_lag{k}" for k in LAGS for c in ("multiplier", "target_multiplier", "requests", "available_drivers")]
    + ["requests_trend", "drivers_trend", "target_mean6",
       "city_requests", "city_drivers", "city_mean_price", "city_surge_share", "city_requests_trend"]
)
CATEGORICAL = ["zone_id", "zone_type"]


def _clean(df):
    df = df.copy()
    df = df[df["zone"].isin(ZONE_NAMES)]
    df = df.drop_duplicates(subset=["zone", "window_end_ms"], keep="last")
    if "smoothed_multiplier" not in df:                     # older CSV files
        df["smoothed_multiplier"] = df["multiplier"]
    if "city_hour" not in df:
        df["city_hour"] = np.nan
    for c in BASE_COLS + ["city_hour", "window_end_ms"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def _shifted(df, cols, steps, suffix):
    """Values of `cols` from `steps` windows earlier (NaN if that window is missing)."""
    lag = df[["zone", "window_end_ms"] + cols].copy()
    lag["window_end_ms"] += steps * SLIDE_MS
    return lag.rename(columns={c: f"{c}{suffix}" for c in cols})


def build_features(prices, with_label=False, horizon_steps=HORIZON_STEPS):
    """prices: DataFrame of price records. Returns one row per (zone, window_end_ms) with FEATURES
    (+ label 'y' = shown price `horizon_steps` windows later, when with_label=True)."""
    df = _clean(prices)
    df["zone_id"] = df["zone"].map(ZONE_INDEX)
    df["zone_type"] = df["zone"].map(lambda z: ZONE_TYPE_INDEX[ZONES[z]["type"]])
    df["hour_sin"] = np.sin(2 * np.pi * df["city_hour"] / 24)
    df["hour_cos"] = np.cos(2 * np.pi * df["city_hour"] / 24)

    # city-wide picture of the same window (rain or a busy evening shows up in every zone)
    city = df.groupby("window_end_ms").agg(city_requests=("requests", "sum"),
                                           city_drivers=("available_drivers", "sum"),
                                           city_mean_price=("multiplier", "mean"),
                                           city_surge_share=("multiplier", lambda m: (m >= 1.8).mean()))
    city = city.reset_index()
    city_lag = city[["window_end_ms", "city_requests"]].copy()
    city_lag["window_end_ms"] += 6 * SLIDE_MS
    city = city.merge(city_lag.rename(columns={"city_requests": "city_requests_lag6"}), on="window_end_ms", how="left")
    city["city_requests_trend"] = city["city_requests"] - city["city_requests_lag6"]
    df = df.merge(city.drop(columns="city_requests_lag6"), on="window_end_ms", how="left")

    for k in LAGS:
        df = df.merge(_shifted(df, ["multiplier", "target_multiplier", "requests", "available_drivers"], k, f"_lag{k}"),
                      on=["zone", "window_end_ms"], how="left")
    df["requests_trend"] = df["requests"] - df["requests_lag6"]
    df["drivers_trend"] = df["available_drivers"] - df["available_drivers_lag6"]
    df["target_mean6"] = df[["target_multiplier", "target_multiplier_lag1", "target_multiplier_lag3",
                             "target_multiplier_lag6"]].mean(axis=1)

    if with_label:
        future = df[["zone", "window_end_ms", "multiplier"]].copy()
        future["window_end_ms"] -= horizon_steps * SLIDE_MS
        df = df.merge(future.rename(columns={"multiplier": "y"}), on=["zone", "window_end_ms"], how="left")
    return df.sort_values(["window_end_ms", "zone_id"]).reset_index(drop=True)


def status_of(m):
    return np.where(m < 1.2, "normal", np.where(m < 1.8, "busy", "surge"))
