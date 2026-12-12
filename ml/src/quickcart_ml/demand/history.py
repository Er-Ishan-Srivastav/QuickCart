"""Compact hourly history: sales/stock arrays [pairs, hours] built from the daily panel's hourly vectors."""
from __future__ import annotations
from pathlib import Path
import numpy as np
import pandas as pd
from ..data.loader import load_reference, panel_path, parse_hour_vectors

CONTEXT_COLS = ["precpt", "rain_flag", "avg_temperature", "festival_flag", "holiday_flag", "activity_flag", "weekend_flag"]


class History:
    def __init__(self, pairs, dates, sales, stock, discount, day_context, recovered=None):
        self.pairs = pairs.reset_index(drop=True)          # store_id, sku_id, max_on_hand, safety_stock
        self.dates = pd.DatetimeIndex(dates).normalize()
        self.sales = sales.astype(np.int16)                # [P, T] observed (stockout-censored) units
        self.stock = stock.astype(np.int8)                 # [P, T] 1 = out of stock
        self.discount = discount.astype(np.float32)        # [P, D]
        self.day_context = day_context.copy()
        self.day_context.index = pd.DatetimeIndex(self.day_context.index).normalize()
        self.P, self.T = self.sales.shape
        self.D = self.T // 24
        # recovered = observed sales + stockout-lost units spread over that day's out-of-stock hours (synthetic uncensored estimate)
        self.recovered = (self.sales.astype(np.float32) if recovered is None else np.asarray(recovered, np.float32))
        self.cum_rec = np.zeros((self.P, self.T + 1), np.float64)
        self.cum_rec[:, 1:] = np.cumsum(self.recovered, axis=1)
        self.cum_sales = np.zeros((self.P, self.T + 1), np.int32)
        self.cum_sales[:, 1:] = np.cumsum(self.sales, axis=1)
        self.cum_stock = np.zeros((self.P, self.T + 1), np.int32)
        self.cum_stock[:, 1:] = np.cumsum(self.stock, axis=1)
        self._idx = {(s, k): i for i, (s, k) in enumerate(zip(self.pairs.store_id, self.pairs.sku_id))}

    def pair_index(self, store_ids, sku_ids) -> np.ndarray:
        try:
            return np.array([self._idx[(s, k)] for s, k in zip(store_ids, sku_ids)], dtype=np.int64)
        except KeyError as e:
            raise ValueError(f"unknown store/sku pair: {e.args[0]}") from None

    def context_for(self, dates: pd.DatetimeIndex, override: dict | None = None) -> pd.DataFrame:
        dates = pd.DatetimeIndex(dates).normalize()
        ctx = self.day_context.reindex(dates)
        ctx.index = range(len(dates))
        defaults = {c: 0.0 for c in CONTEXT_COLS}
        defaults["avg_temperature"] = float(self.day_context["avg_temperature"].median())
        for c in CONTEXT_COLS:
            ctx[c] = ctx[c].astype(float).fillna(defaults[c])
        missing = ~dates.isin(self.day_context.index)
        ctx.loc[missing, "weekend_flag"] = (dates[missing].dayofweek >= 5).astype(float)
        for k, v in (override or {}).items():
            if k not in CONTEXT_COLS:
                raise ValueError(f"unknown weather/context override '{k}'")
            ctx[k] = float(v)
        return ctx

    def save(self, path):
        np.savez_compressed(path, store_id=np.asarray(self.pairs.store_id.tolist(), dtype="U8"), sku_id=np.asarray(self.pairs.sku_id.tolist(), dtype="U8"),
                            max_on_hand=self.pairs.max_on_hand.values, safety_stock=self.pairs.safety_stock.values,
                            dates=np.asarray(self.dates.strftime("%Y-%m-%d").tolist(), dtype="U10"), sales=self.sales, stock=self.stock,
                            discount=self.discount, recovered=self.recovered, ctx=self.day_context[CONTEXT_COLS].values.astype(np.float32))

    @classmethod
    def load(cls, path):
        z = np.load(path, allow_pickle=False)
        dates = pd.DatetimeIndex(pd.to_datetime(z["dates"]))
        pairs = pd.DataFrame({"store_id": z["store_id"], "sku_id": z["sku_id"], "max_on_hand": z["max_on_hand"], "safety_stock": z["safety_stock"]})
        ctx = pd.DataFrame(z["ctx"], index=dates, columns=CONTEXT_COLS)
        return cls(pairs, dates, z["sales"], z["stock"], z["discount"], ctx, z["recovered"] if "recovered" in z.files else None)


def build_history(base=None) -> History:
    ref = load_reference(base)
    df = pd.read_csv(panel_path(base), usecols=["store_id", "sku_id", "dt", "hours_sale", "hours_stock_status", "discount", "stockout_lost_units"])
    df["dt"] = pd.to_datetime(df["dt"])
    df = df.sort_values(["store_id", "sku_id", "dt"]).reset_index(drop=True)
    dates = pd.DatetimeIndex(sorted(df["dt"].unique()))
    D = len(dates)
    sizes = df.groupby(["store_id", "sku_id"]).size()
    if (sizes != D).any() or len(df) != len(sizes) * D:
        raise ValueError("panel is not rectangular: every store-SKU pair must have one row per date")
    P = len(sizes)
    sales = parse_hour_vectors(df["hours_sale"]).reshape(P, D * 24)
    stock = parse_hour_vectors(df["hours_stock_status"]).reshape(P, D * 24)
    lost = df["stockout_lost_units"].to_numpy(float).reshape(P, D)
    st3 = stock.reshape(P, D, 24).astype(float)
    n_out = st3.sum(axis=2, keepdims=True)
    alloc = np.where(n_out > 0, lost[:, :, None] * st3 / np.maximum(n_out, 1), 0.0)   # lost units spread evenly over out-of-stock hours
    recovered = sales + alloc.reshape(P, D * 24)
    pairs = df.iloc[::D][["store_id", "sku_id"]].astype(str).reset_index(drop=True)
    cap = ref["capacity"][["store_id", "sku_id", "max_on_hand_units", "safety_stock_units"]]
    pairs = pairs.merge(cap, on=["store_id", "sku_id"], how="left").rename(
        columns={"max_on_hand_units": "max_on_hand", "safety_stock_units": "safety_stock"})
    pairs[["max_on_hand", "safety_stock"]] = pairs[["max_on_hand", "safety_stock"]].fillna(0)
    ctx = ref["weather"].merge(ref["calendar"][["dt", "festival_flag", "holiday_flag", "activity_flag", "weekend_flag"]], on="dt", how="outer")
    ctx = ctx.set_index("dt").reindex(dates)[CONTEXT_COLS]
    return History(pairs, dates, sales, stock, df["discount"].to_numpy().reshape(P, D), ctx, recovered)
