"""Synthetic ETA label generator. NOT observed delivery data - the source has no delivery timestamps.
Calibrated to the product promise (10-minute grocery delivery): a typical dry order lands at ~6-10 min, rain/peak/queue push some over 10.
Rules (minutes): pick = 1 + 0.25*items + 0.04*qty + 0.15*queue*(complexity/3);  speed = 24 km/h * (1-min(0.35, 0.03*rain_mm)) * (0.9 in peak hours 12-14, 18-21);
travel = 60*(dist+rider_dist)/speed;  total = (pick + travel + 1) * lognormal(0, 0.10) noise.
rainfall_mm is current intensity (mm/h). Training ranges (customers 0.2-4 km from store, riders mostly <1.5 km) are narrower than the validated input ranges in spec.py."""
from __future__ import annotations
import numpy as np
import pandas as pd
from .spec import ETA_FEATURES


def true_eta_minutes(df: pd.DataFrame, rng=None, noise_sigma: float = 0.10) -> np.ndarray:
    pick = 1 + 0.25 * df.distinct_items + 0.04 * df.total_quantity + 0.15 * df.store_active_orders * (df.pick_complexity / 3)
    peak = df.order_hour.isin([12, 13, 14, 18, 19, 20, 21])
    speed = 24 * (1 - np.minimum(0.35, 0.03 * df.rainfall_mm)) * np.where(peak, 0.9, 1.0)
    total = pick + 60 * (df.distance_store_to_customer_km + df.rider_to_store_km) / speed + 1.0
    if rng is not None and noise_sigma > 0:
        total = total * rng.lognormal(0, noise_sigma, len(df))
    return np.asarray(total, float)


def generate_eta_dataset(n: int, seed: int) -> pd.DataFrame:
    """Rows are i.i.d. synthetic orders; the store queue is busier in peak hours and in rain."""
    rng = np.random.default_rng(seed)
    dist = np.clip(rng.gamma(2.5, 0.45, n), 0.2, 3.5)
    rider = np.where(rng.random(n) < 0.08, rng.uniform(1.5, 4.0, n), rng.uniform(0.1, 0.9, n))
    items = np.clip(1 + rng.poisson(2.5, n), 1, 40)
    qty = np.clip(items + rng.poisson(1.5, n), 1, 150)
    rain_day = rng.random(n) < 0.25
    hour = rng.choice(24, n, p=_hour_probs())
    peak = np.isin(hour, [12, 13, 14, 18, 19, 20, 21])
    busy = rng.random(n) < (0.12 + 0.25 * peak + 0.10 * rain_day)
    df = pd.DataFrame({
        "distance_store_to_customer_km": dist, "rider_to_store_km": rider,
        "distinct_items": items, "total_quantity": qty,
        "store_active_orders": np.clip(rng.poisson(np.where(busy, 7, 1.5)), 0, 60),
        "rainfall_mm": np.where(rain_day, rng.choice([1, 4, 12, 25, 50], n, p=[.35, .3, .2, .1, .05]), 0.0),
        "order_hour": hour, "day_of_week": rng.integers(0, 7, n),
        "pick_complexity": np.clip(1 + items / 10 + rng.normal(0, 0.6, n), 1, 5)})
    df["delivery_minutes"] = true_eta_minutes(df, rng)
    return df[ETA_FEATURES + ["delivery_minutes"]]


def _hour_probs():
    w = np.array([1, 1, 1, 1, 1, 2, 3, 4, 5, 5, 5, 6, 8, 8, 6, 5, 5, 6, 8, 9, 9, 8, 5, 2], float)
    return w / w.sum()
