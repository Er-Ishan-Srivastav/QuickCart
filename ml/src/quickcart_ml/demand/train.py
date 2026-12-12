"""Train/evaluate the 4-hour demand model with a time-based, purged split.
Training target = stockout-recovered demand (observed sales + lost units spread over out-of-stock hours; SYNTHETIC recovery).
Features only use observed data available at forecast time."""
from __future__ import annotations
import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_poisson_deviance
from ..common.config import ARTIFACT_DIR, REPORT_DIR, HORIZON_HOURS, load_config
from .features import FEATURES, MIN_ORIGIN_HOUR, build_features, build_target
from .history import History

MODEL_VERSION = "demand-hgb-poisson-1.2.0"
OP_HOURS = (6, 20)           # forecast origins 06:00-20:00 (4h windows end by midnight); the night has ~no demand and no operations
AGG_ORIGIN_HOURS = (6, 10, 14, 18)   # non-overlapping 4h windows covering 06:00-22:00


def metrics(y, pred) -> dict:
    y = np.asarray(y, float); pred = np.asarray(pred, float); e = pred - y
    return {"MAE": round(float(np.abs(e).mean()), 5), "RMSE": round(float(np.sqrt((e ** 2).mean())), 5),
            "PoissonDeviance": round(float(mean_poisson_deviance(y, np.clip(pred, 1e-6, None))), 5),
            "WAPE": round(float(np.abs(e).sum() / max(y.sum(), 1e-9)), 4),
            "bias_pred_over_actual": round(float(pred.sum() / max(y.sum(), 1e-9)), 4), "n": int(len(y))}


def _bundle(pred_model, X, y_rec, y_obs) -> dict:
    p = np.clip(pred_model.predict(X), 0, None)
    return {"vs_recovered_demand": {"model": metrics(y_rec, p), "zero_forecast": metrics(y_rec, np.zeros_like(y_rec)),
                                     "moving_average_7d": metrics(y_rec, X["same_window_7d_mean"]),
                                     "naive_same_window_yesterday": metrics(y_rec, X["same_window_1d"])},
            "vs_observed_sales": {"model": metrics(y_obs, p), "zero_forecast": metrics(y_obs, np.zeros_like(y_obs)),
                                  "moving_average_7d": metrics(y_obs, X["same_window_7d_mean"])}}


def aggregate_eval(h: History, model, skus: pd.DataFrame, t_lo: int, t_hi: int) -> dict:
    """Decision-level view: every pair, every aligned 4h window in [t_lo, t_hi); errors summed per store x subcategory x window."""
    ts = np.array([d * 24 + hh for d in range(t_lo // 24, t_hi // 24) for hh in AGG_ORIGIN_HOURS])
    p = np.tile(np.arange(h.P), len(ts)); t = np.repeat(ts, h.P)
    X = build_features(h, p, t)
    df = pd.DataFrame({"store_id": h.pairs.store_id.to_numpy()[p], "sku_id": h.pairs.sku_id.to_numpy()[p], "t": t,
                       "rec": build_target(h, p, t), "obs": build_target(h, p, t, recovered=False),
                       "model": np.clip(model.predict(X), 0, None), "ma7": X["same_window_7d_mean"].to_numpy()})
    df = df.merge(skus[["sku_id", "subcategory"]], on="sku_id", how="left")
    g = df.groupby(["store_id", "subcategory", "t"])[["rec", "obs", "model", "ma7"]].sum()
    out = {"groups": int(len(g)), "mean_units_per_group": round(float(g.rec.mean()), 3)}
    for name, col in (("model", "model"), ("moving_average_7d", "ma7")):
        out[name] = {"WAPE_vs_recovered": round(float((g[col] - g.rec).abs().sum() / g.rec.sum()), 4),
                     "WAPE_vs_observed": round(float((g[col] - g.obs).abs().sum() / g.obs.sum()), 4)}
    out["zero_forecast"] = {"WAPE_vs_recovered": 1.0, "WAPE_vs_observed": 1.0}
    return out


def train_demand(h: History, cfg: dict | None = None, seed: int | None = None, save_path=None, report: bool = True,
                 skus: pd.DataFrame | None = None) -> dict:
    full = load_config(); c = {**full["demand"], **(cfg or {})}; seed = full["seed"] if seed is None else seed
    rng = np.random.default_rng(seed)
    tr_end, va_end = c["train_last_day_exclusive"] * 24, c["val_last_day_exclusive"] * 24
    # Days >= eval_last_day_exclusive are a synthetic 14-day replay (exact copies of days 36-45): excluded from train AND eval.
    ev_end = min(h.T, c["eval_last_day_exclusive"] * 24)
    day_ranges = {"train": (MIN_ORIGIN_HOUR // 24, tr_end // 24), "val": (tr_end // 24, va_end // 24), "test": (va_end // 24, ev_end // 24)}
    data = {}
    for k, (d_lo, d_hi) in day_ranges.items():   # origin hour 06-20 => the 4h window never crosses into the next split's day
        n = c[f"n_{k}"]
        p = rng.integers(0, h.P, n); t = rng.integers(d_lo, d_hi, n) * 24 + rng.integers(OP_HOURS[0], OP_HOURS[1] + 1, n)
        data[k] = (build_features(h, p, t), build_target(h, p, t), build_target(h, p, t, recovered=False), p)
    model = HistGradientBoostingRegressor(loss="poisson", max_iter=c["max_iter"], learning_rate=c["learning_rate"],
                                          max_leaf_nodes=c["max_leaf_nodes"], early_stopping=False, random_state=seed)
    model.fit(data["train"][0], data["train"][1])
    out = {"model_version": MODEL_VERSION, "features": FEATURES, "horizon_minutes": HORIZON_HOURS * 60, "sklearn_version": sklearn.__version__,
           "target": "stockout-recovered units in next 4 hours (observed sales + lost units spread over out-of-stock hours; synthetic recovery)",
           "split_days": [c["train_last_day_exclusive"], c["val_last_day_exclusive"], c["eval_last_day_exclusive"]], "metrics": {}}
    for k in ("val", "test"):
        X, y_rec, y_obs, p = data[k]
        out["metrics"][k] = {**_bundle(model, X, y_rec, y_obs), "pairs_covered": int(len(np.unique(p))), "pairs_total": int(h.P)}
    if skus is not None:
        out["metrics"]["test_store_x_subcategory_x_4h_window"] = aggregate_eval(h, model, skus, va_end, ev_end)
    if report:
        REPORT_DIR.mkdir(exist_ok=True)
        X, y_rec, y_obs, p = data["test"]
        df = pd.DataFrame({"store_id": h.pairs.store_id.to_numpy()[p], "y": y_rec, "pred": np.clip(model.predict(X), 0, None), "ma7": X["same_window_7d_mean"]})
        df["ae_model"] = (df.pred - df.y).abs(); df["ae_ma7"] = (df.ma7 - df.y).abs()
        g = df.groupby("store_id").agg(n=("y", "size"), y_sum=("y", "sum"), ae_model=("ae_model", "sum"), ae_ma7=("ae_ma7", "sum"))
        g["WAPE_model"] = g.ae_model / g.y_sum.clip(lower=1e-9); g["WAPE_ma7"] = g.ae_ma7 / g.y_sum.clip(lower=1e-9)
        g[["n", "WAPE_model", "WAPE_ma7"]].round(4).to_csv(REPORT_DIR / "demand_metrics_by_store.csv")
    if save_path is not False:
        ARTIFACT_DIR.mkdir(exist_ok=True)
        joblib.dump({"model": model, **{k: out[k] for k in ("model_version", "features", "horizon_minutes", "sklearn_version")}, "metrics": out["metrics"]},
                    save_path or ARTIFACT_DIR / "demand_model.joblib")
    return out


def rain_effect_by_subcategory(h: History, skus: pd.DataFrame, last_day_exclusive: int = 50) -> pd.DataFrame:
    """Data-driven rain effect: mean daily units on rain days vs dry days, by SKU subcategory (observed sales).
    Only days < last_day_exclusive are used, so the replayed copy days do not count as extra dry/rain days."""
    D = min(h.D, last_day_exclusive)
    daily = h.sales.reshape(h.P, h.D, 24).sum(axis=2).astype(float)[:, :D]
    rain = h.day_context["rain_flag"].reindex(h.dates[:D]).fillna(0).to_numpy() > 0
    if rain.sum() == 0 or (~rain).sum() == 0:
        raise ValueError("need both rain and dry days")
    df = pd.DataFrame({"sku_id": h.pairs.sku_id, "rain": daily[:, rain].mean(1), "dry": daily[:, ~rain].mean(1)})
    df = df.merge(skus[["sku_id", "category", "subcategory"]], on="sku_id", how="left")
    g = df.groupby(["category", "subcategory"])[["rain", "dry"]].mean()
    g["rain_uplift_ratio"] = (g["rain"] / g["dry"]).round(3)
    g["n_rain_days"], g["n_dry_days"] = int(rain.sum()), int((~rain).sum())
    return g.round(4).sort_values("rain_uplift_ratio", ascending=False).reset_index()
