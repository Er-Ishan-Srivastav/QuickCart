from __future__ import annotations
import json
import joblib
import numpy as np
import sklearn
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.linear_model import LinearRegression
from ..common.config import ARTIFACT_DIR, REPORT_DIR, load_config
from .spec import ETA_FEATURES, fallback_eta
from .synthetic import generate_eta_dataset

MODEL_VERSION = "eta-hgb-1.0.0-synthetic"


def _m(y, p):
    e = np.asarray(p) - np.asarray(y)
    return {"MAE_min": round(float(np.abs(e).mean()), 3), "RMSE_min": round(float(np.sqrt((e ** 2).mean())), 3)}


def train_eta(n=None, seed=None, save_path=None, report=True) -> dict:
    cfg = load_config(); c = cfg["eta"]; seed = cfg["seed"] if seed is None else seed; n = n or c["n_samples"]
    df = generate_eta_dataset(n, seed)
    cut = int(len(df) * (1 - c["holdout_fraction"]))      # rows are i.i.d. synthetic; first part trains, rest is holdout
    tr, te = df.iloc[:cut], df.iloc[cut:]
    model = HistGradientBoostingRegressor(max_iter=c["max_iter"], learning_rate=0.08, random_state=seed).fit(tr[ETA_FEATURES].to_numpy(), tr.delivery_minutes)
    lin = LinearRegression().fit(tr[ETA_FEATURES], tr.delivery_minutes)
    y = te.delivery_minutes.to_numpy()
    metrics = {"note": "Metrics are on SYNTHETIC holdout labels, not real-world delivery accuracy.",
               "mean_baseline": _m(y, np.full(len(y), tr.delivery_minutes.mean())),
               "fallback_formula": _m(y, [fallback_eta(r) for r in te[ETA_FEATURES].to_dict("records")]),
               "linear_regression": _m(y, lin.predict(te[ETA_FEATURES])),
               "hist_gradient_boosting": _m(y, model.predict(te[ETA_FEATURES].to_numpy())),
               "n_train": len(tr), "n_holdout": len(te), "label_mean_min": round(float(y.mean()), 2),
               "share_labels_within_10min_dry": round(float((te.delivery_minutes[te.rainfall_mm == 0] <= 10).mean()), 3),
               "share_labels_within_10min_rain": round(float((te.delivery_minutes[te.rainfall_mm > 0] <= 10).mean()), 3),
               "sklearn_version": sklearn.__version__}
    bundle = {"sklearn_version": sklearn.__version__, "model": model, "features": ETA_FEATURES, "model_version": MODEL_VERSION, "metrics": metrics}
    if save_path is not False:
        ARTIFACT_DIR.mkdir(exist_ok=True)
        joblib.dump(bundle, save_path or ARTIFACT_DIR / "eta_model.joblib")
    if report:
        REPORT_DIR.mkdir(exist_ok=True)
        (REPORT_DIR / "eta_metrics.json").write_text(json.dumps(metrics, indent=2))
    return metrics
