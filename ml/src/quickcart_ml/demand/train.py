"""Train/evaluate the 4-hour demand model with a time-based, purged split."""
from __future__ import annotations
import json
import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from ..common.config import ARTIFACT_DIR, REPORT_DIR, HORIZON_HOURS, load_config
from .features import FEATURES, MIN_ORIGIN_HOUR, build_features, build_target
from .history import History

MODEL_VERSION = "demand-hgb-poisson-1.0.0"


def metrics(y, pred) -> dict:
    e = np.asarray(pred, float) - np.asarray(y, float)
    return {"MAE": round(float(np.abs(e).mean()), 5), "RMSE": round(float(np.sqrt((e ** 2).mean())), 5),
            "WAPE": round(float(np.abs(e).sum() / max(float(np.sum(y)), 1e-9)), 4),
            "bias_pred_over_actual": round(float(np.sum(pred) / max(float(np.sum(y)), 1e-9)), 4), "n": int(len(y))}


def sample_origins(h: History, t_lo: int, t_hi: int, n: int, rng) -> tuple:
    """Random (pair, origin hour) with origin in [t_lo, t_hi)."""
    return rng.integers(0, h.P, n), rng.integers(t_lo, t_hi, n)


def train_demand(h: History, cfg: dict | None = None, seed: int | None = None, save_path=None, report: bool = True) -> dict:
    full = load_config(); c = {**full["demand"], **(cfg or {})}; seed = full["seed"] if seed is None else seed
    rng = np.random.default_rng(seed)
    tr_end, va_end = c["train_last_day_exclusive"] * 24, c["val_last_day_exclusive"] * 24
    # Purge: a window starting at t uses hours t..t+3, so each split stops 4h before the next begins.
    # Days >= eval_last_day_exclusive are a synthetic 14-day replay (exact copies of days 36-45): excluded from train AND eval.
    ev_end = min(h.T, c["eval_last_day_exclusive"] * 24)
    ranges = {"train": (MIN_ORIGIN_HOUR, tr_end - HORIZON_HOURS), "val": (tr_end, va_end - HORIZON_HOURS),
              "test": (va_end, ev_end - HORIZON_HOURS)}
    data = {}
    for k, (lo, hi) in ranges.items():
        p, t = sample_origins(h, lo, hi, c[f"n_{k}"], rng)
        data[k] = (build_features(h, p, t), build_target(h, p, t), p)
    model = HistGradientBoostingRegressor(loss="poisson", max_iter=c["max_iter"], learning_rate=c["learning_rate"],
                                          max_leaf_nodes=c["max_leaf_nodes"], early_stopping=False, random_state=seed)
    model.fit(data["train"][0], data["train"][1])
    out = {"model_version": MODEL_VERSION, "features": FEATURES, "horizon_minutes": HORIZON_HOURS * 60,
           "target": "observed units sold in next 4 hours (stockout-censored)", "split_days": [c["train_last_day_exclusive"], c["val_last_day_exclusive"], c["eval_last_day_exclusive"]],
           "metrics": {}}
    for k in ("val", "test"):
        X, y, p = data[k]
        out["metrics"][k] = {"model": metrics(y, np.clip(model.predict(X), 0, None)),
                             "moving_average_7d": metrics(y, X["same_window_7d_mean"]),
                             "naive_same_window_yesterday": metrics(y, X["same_window_1d"]),
                             "pairs_covered": int(len(np.unique(p))), "pairs_total": int(h.P)}
    if report:
        REPORT_DIR.mkdir(exist_ok=True)
        X, y, p = data["test"]
        df = pd.DataFrame({"store_id": h.pairs.store_id.to_numpy()[p], "y": y, "pred": np.clip(model.predict(X), 0, None), "ma7": X["same_window_7d_mean"]})
        g = df.groupby("store_id").apply(lambda x: pd.Series({"n": len(x), "WAPE_model": np.abs(x.pred - x.y).sum() / max(x.y.sum(), 1e-9),
                                                           "WAPE_ma7": np.abs(x.ma7 - x.y).sum() / max(x.y.sum(), 1e-9)}), include_groups=False)
        g.round(4).to_csv(REPORT_DIR / "demand_metrics_by_store.csv")
    if save_path is not False:
        ARTIFACT_DIR.mkdir(exist_ok=True)
        joblib.dump({"model": model, **{k: out[k] for k in ("model_version", "features", "horizon_minutes")}, "metrics": out["metrics"]},
                    save_path or ARTIFACT_DIR / "demand_model.joblib")
    return out


def rain_effect_by_subcategory(h: History, skus: pd.DataFrame) -> pd.DataFrame:
    """Data-driven rain scenario: mean daily units on rain days vs dry days, by SKU subcategory."""
    daily = h.sales.reshape(h.P, h.D, 24).sum(axis=2).astype(float)
    rain = h.day_context["rain_flag"].reindex(h.dates).fillna(0).to_numpy() > 0
    if rain.sum() == 0 or (~rain).sum() == 0:
        raise ValueError("need both rain and dry days")
    df = pd.DataFrame({"sku_id": h.pairs.sku_id, "rain": daily[:, rain].mean(1), "dry": daily[:, ~rain].mean(1)})
    df = df.merge(skus[["sku_id", "category", "subcategory"]], on="sku_id", how="left")
    g = df.groupby(["category", "subcategory"])[["rain", "dry"]].mean()
    g["rain_uplift_ratio"] = (g["rain"] / g["dry"]).round(3)
    g["n_rain_days"], g["n_dry_days"] = int(rain.sum()), int((~rain).sum())
    return g.round(4).sort_values("rain_uplift_ratio", ascending=False).reset_index()
