"""ETA feature spec, validation, haversine helper, deterministic fallback formula."""
from __future__ import annotations
import math

# name: (min, max, unit, description)
ETA_SPEC = {
    "distance_store_to_customer_km": (0.0, 20.0, "km", "Straight-line store-to-customer distance"),
    "rider_to_store_km": (0.0, 15.0, "km", "Assigned/nearest rider to store distance (availability proxy)"),
    "distinct_items": (1, 50, "count", "Distinct SKUs in the basket"),
    "total_quantity": (1, 200, "units", "Total units in the basket"),
    "store_active_orders": (0, 100, "count", "Orders currently being picked/packed at the store"),
    "rainfall_mm": (0.0, 150.0, "mm/day", "Rainfall (daily mm or scenario value)"),
    "order_hour": (0, 23, "hour", "Hour of day order placed (0-23)"),
    "day_of_week": (0, 6, "index", "Monday=0 ... Sunday=6"),
    "pick_complexity": (1.0, 5.0, "score", "Picking/packing complexity 1 (easy) - 5 (hard)"),
}
ETA_FEATURES = list(ETA_SPEC)
FALLBACK_VERSION = "eta-fallback-formula-1.0.0"


def validate_features(features: dict) -> dict:
    if not isinstance(features, dict):
        raise TypeError("features must be a dict")
    missing = [k for k in ETA_FEATURES if k not in features]
    if missing:
        raise ValueError(f"missing ETA features: {missing}")
    clean = {}
    for k, (lo, hi, unit, _) in ETA_SPEC.items():
        v = features[k]
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            raise ValueError(f"{k} must be a finite number, got {v!r}")
        if not lo <= v <= hi:
            raise ValueError(f"{k}={v} outside allowed range [{lo}, {hi}] {unit}")
        clean[k] = float(v)
    return clean


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    r = 6371.0088
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def fallback_eta(f: dict) -> float:
    """Deterministic simple formula used if the trained model cannot load."""
    prep = 3 + 0.4 * f["distinct_items"] + 0.1 * f["total_quantity"] + 0.25 * f["store_active_orders"]
    travel = 3.0 * (f["distance_store_to_customer_km"] + f["rider_to_store_km"])
    return (prep + travel) * (1 + 0.01 * min(f["rainfall_mm"], 30)) + 2
