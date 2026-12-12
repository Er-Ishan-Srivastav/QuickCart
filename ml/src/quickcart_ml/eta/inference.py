from __future__ import annotations
import time
import joblib
import numpy as np
from ..common.cache import ModelCache
from ..common.config import ARTIFACT_DIR
from .spec import ETA_FEATURES, FALLBACK_VERSION, fallback_eta, validate_features

_cache = ModelCache()


def _path(model_path):
    return str(model_path or ARTIFACT_DIR / "eta_model.joblib")


def reload_models():
    _cache.clear()


def warmup(model_path=None) -> bool:
    """Call once at service start so the first order does not pay the model-load cost. Returns True if the trained model loaded."""
    return _cache.get(_path(model_path), joblib.load) is not None


def predict_eta(features: dict, model_path=None) -> dict:
    """Returns {predicted_delivery_minutes, model_version, scoring_latency_ms, used_fallback}. Model is loaded once and cached.
    Accepts python or numpy numbers. Invalid input raises ValueError; a missing/unloadable model uses the deterministic fallback
    formula (and the load is retried every 30 s, so a model that appears later is picked up)."""
    t0 = time.perf_counter()
    f = validate_features(features)
    bundle = _cache.get(_path(model_path), joblib.load)
    if bundle is None:
        pred, version, fb = fallback_eta(f), FALLBACK_VERSION, True
    else:
        try:
            row = np.array([[f[k] for k in bundle["features"]]], dtype=np.float64)
            pred = float(bundle["model"].predict(row)[0]); version, fb = bundle["model_version"], False
        except Exception:
            pred, version, fb = fallback_eta(f), FALLBACK_VERSION, True
    return {"predicted_delivery_minutes": round(max(pred, 1.0), 2), "model_version": version,
            "scoring_latency_ms": round((time.perf_counter() - t0) * 1000, 3), "used_fallback": fb}
