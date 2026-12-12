"""Public inference: forecast_demand(frame) and calculate_restock(...). No web API / Redis dependency."""
from __future__ import annotations
from functools import lru_cache
import joblib
import numpy as np
import pandas as pd
from ..common.config import ARTIFACT_DIR, HORIZON_MINUTES
from .features import FEATURES, MIN_ORIGIN_HOUR, build_features
from .history import History

OUT_COLS = ["forecast_time", "store_id", "sku_id", "horizon_minutes", "predicted_units", "model_version"]
FALLBACK_VERSION = "demand-fallback-ma7"
HISTORY_FILE = "demand_history.npz"


@lru_cache(maxsize=4)
def _load_history(path: str) -> History:
    return History.load(path)


@lru_cache(maxsize=4)
def _load_model(path: str):
    try:
        return joblib.load(path)
    except Exception:
        return None


def reload_models():
    _load_history.cache_clear(); _load_model.cache_clear()


def forecast_demand(frame: pd.DataFrame, history: History | None = None, model_path=None, history_path=None,
                    weather_override: dict | None = None) -> pd.DataFrame:
    """frame needs: forecast_time, store_id, sku_id.
    Features come from `history` (default: artifacts/demand_history.npz). If frame already contains every column in
    FEATURES, they are used directly (live-pipeline path, no history needed).
    weather_override e.g. {"precpt": 20, "rain_flag": 1} runs a what-if (rain) scenario.
    Falls back to the 7-day same-window moving average if the model file cannot be loaded."""
    if not isinstance(frame, pd.DataFrame):
        raise TypeError("frame must be a pandas DataFrame")
    need = {"forecast_time", "store_id", "sku_id"} - set(frame.columns)
    if need:
        raise ValueError(f"missing columns: {sorted(need)}")
    if frame.empty:
        return pd.DataFrame(columns=OUT_COLS)
    ft = pd.to_datetime(frame["forecast_time"], utc=False).dt.floor("h")
    if getattr(ft.dt, "tz", None) is not None:
        ft = ft.dt.tz_convert("UTC").dt.tz_localize(None)
    bundle = _load_model(str(model_path or ARTIFACT_DIR / "demand_model.joblib"))
    if set(FEATURES) <= set(frame.columns):
        X = frame[FEATURES].astype("float32")
        if X.isna().any().any():
            raise ValueError("feature columns contain NaN")
    else:
        if history is None:
            hp = str(history_path or ARTIFACT_DIR / HISTORY_FILE)
            try:
                history = _load_history(hp)
            except FileNotFoundError:
                raise FileNotFoundError(f"history file {hp} not found; run `python -m quickcart_ml.cli build-history`") from None
        p = history.pair_index(frame["store_id"], frame["sku_id"])
        t = ((ft - history.dates[0]) / pd.Timedelta(hours=1)).to_numpy().astype(np.int64)
        if t.min() < MIN_ORIGIN_HOUR or t.max() > history.T:
            lo = history.dates[0] + pd.Timedelta(hours=MIN_ORIGIN_HOUR); hi = history.dates[0] + pd.Timedelta(hours=history.T)
            raise ValueError(f"forecast_time must be between {lo} and {hi} for the loaded history")
        X = build_features(history, p, t, weather_override)
    if bundle is None:
        pred, version = X["same_window_7d_mean"].to_numpy(), FALLBACK_VERSION
    else:
        pred, version = bundle["model"].predict(X[bundle["features"]]), bundle["model_version"]
    return pd.DataFrame({"forecast_time": ft.to_numpy(), "store_id": frame["store_id"].to_numpy(), "sku_id": frame["sku_id"].to_numpy(),
                         "horizon_minutes": HORIZON_MINUTES, "predicted_units": np.round(np.clip(pred, 0, None), 4),
                         "model_version": version})[OUT_COLS]


def calculate_restock(forecast: pd.DataFrame, available_stock, safety_stock=0) -> pd.DataFrame:
    """recommended_restock_qty = max(0, ceil(predicted_units_4h + safety_stock - available_stock)).
    available_stock / safety_stock: scalar, or DataFrame with store_id, sku_id and an `available_stock` / `safety_stock` column."""
    for c in ("store_id", "sku_id", "predicted_units"):
        if c not in forecast.columns:
            raise ValueError(f"forecast missing column {c}")
    out = forecast.copy()

    def attach(val, col, required):
        if isinstance(val, pd.DataFrame):
            if not {"store_id", "sku_id", col} <= set(val.columns):
                raise ValueError(f"{col} frame needs store_id, sku_id, {col}")
            if val.duplicated(["store_id", "sku_id"]).any():
                raise ValueError(f"{col} frame has duplicate store_id/sku_id rows")
            m = out.merge(val[["store_id", "sku_id", col]], on=["store_id", "sku_id"], how="left", validate="m:1")
            if m[col].isna().any() and required:
                raise ValueError(f"{col} missing for some forecast rows")
            return m[col].fillna(0).to_numpy(float)
        v = float(val)
        if not np.isfinite(v):
            raise ValueError(f"{col} must be finite")
        return np.full(len(out), v)

    out["available_stock"] = attach(available_stock, "available_stock", True)
    out["safety_stock"] = attach(safety_stock, "safety_stock", False)
    if (out["available_stock"] < 0).any() or (out["safety_stock"] < 0).any():
        raise ValueError("stock values must be non-negative")
    raw = out["predicted_units"].to_numpy(float) + out["safety_stock"] - out["available_stock"]
    out["recommended_restock_qty"] = np.maximum(0, np.ceil(raw - 1e-9)).astype(int)
    return out
