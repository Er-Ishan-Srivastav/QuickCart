"""Leak-free features. A forecast made at hour index t may only use data from hours < t.
Day-level context (weather/festival/discount) for the forecast day is treated as known/planned in advance."""
from __future__ import annotations
import numpy as np
import pandas as pd
from ..common.config import HORIZON_HOURS
from .history import History

MIN_ORIGIN_HOUR = 168  # need 7 days of lags
FEATURES = ["hour", "dow", "weekend_flag", "precpt", "rain_flag", "avg_temperature", "festival_flag", "holiday_flag",
            "activity_flag", "discount", "max_on_hand", "safety_stock", "lag_1h", "last_4h", "last_24h",
            "same_window_1d", "same_window_7d_mean", "avg_4h_7d", "stockout_hours_last_4h", "stockout_hours_last_24h",
            "stockout_window_1d"]


def build_features(h: History, p: np.ndarray, t: np.ndarray, context_override: dict | None = None) -> pd.DataFrame:
    p = np.asarray(p, dtype=np.int64); t = np.asarray(t, dtype=np.int64)
    if t.size and (t.min() < MIN_ORIGIN_HOUR or t.max() > h.T):
        raise ValueError(f"forecast hour index must be in [{MIN_ORIGIN_HOUR}, {h.T}] (7 days of history needed, no future data)")
    C, S = h.cum_sales, h.cum_stock
    d = t // 24
    dates = h.dates[0] + pd.to_timedelta(d, unit="D")
    ctx = h.context_for(dates, context_override)
    win = lambda a: C[p, a + HORIZON_HOURS] - C[p, a]
    sw = np.stack([win(t - 24 * k) for k in range(1, 8)])
    f = pd.DataFrame({
        "hour": t % 24, "dow": dates.dayofweek.to_numpy(),
        "weekend_flag": ctx["weekend_flag"].to_numpy(), "precpt": ctx["precpt"].to_numpy(), "rain_flag": ctx["rain_flag"].to_numpy(),
        "avg_temperature": ctx["avg_temperature"].to_numpy(), "festival_flag": ctx["festival_flag"].to_numpy(),
        "holiday_flag": ctx["holiday_flag"].to_numpy(), "activity_flag": ctx["activity_flag"].to_numpy(),
        "discount": np.where(d < h.D, h.discount[p, np.minimum(d, h.D - 1)], 1.0),
        "max_on_hand": h.pairs.max_on_hand.to_numpy()[p], "safety_stock": h.pairs.safety_stock.to_numpy()[p],
        "lag_1h": h.sales[p, t - 1], "last_4h": C[p, t] - C[p, t - 4], "last_24h": C[p, t] - C[p, t - 24],
        "same_window_1d": sw[0], "same_window_7d_mean": sw.mean(axis=0), "avg_4h_7d": (C[p, t] - C[p, t - 168]) / 42.0,
        "stockout_hours_last_4h": S[p, t] - S[p, t - 4], "stockout_hours_last_24h": S[p, t] - S[p, t - 24],
        "stockout_window_1d": S[p, t - 24 + HORIZON_HOURS] - S[p, t - 24],
    })
    return f[FEATURES].astype("float32")


def build_target(h: History, p, t, recovered: bool = True) -> np.ndarray:
    """Units in the next 4h. recovered=True: stockout-corrected estimate (training target); False: observed (censored) sales."""
    p = np.asarray(p); t = np.asarray(t)
    if t.size and t.max() + HORIZON_HOURS > h.T:
        raise ValueError("target window extends past available history")
    C = h.cum_rec if recovered else h.cum_sales
    return (C[p, t + HORIZON_HOURS] - C[p, t]).astype(np.float32)
