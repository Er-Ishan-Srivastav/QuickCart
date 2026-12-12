from __future__ import annotations
import time
from functools import lru_cache
import joblib
import pandas as pd
from ..common.config import ARTIFACT_DIR
from .spec import ETA_FEATURES, FALLBACK_VERSION, fallback_eta, validate_features


@lru_cache(maxsize=4)
def _load(path: str):
    try:
        return joblib.load(path)
    except Exception:
        return None


def reload_models():
    _load.cache_clear()


def predict_eta(features: dict, model_path=None) -> dict:
    """Returns {predicted_delivery_minutes, model_version, scoring_latency_ms, used_fallback}. Model is loaded once and cached.
    Invalid input raises ValueError; a missing/unloadable model silently uses the deterministic fallback formula."""
    t0 = time.perf_counter()
    f = validate_features(features)
    bundle = _load(str(model_path or ARTIFACT_DIR / "eta_model.joblib"))
    if bundle is None:
        pred, version, fb = fallback_eta(f), FALLBACK_VERSION, True
    else:
        try:
            pred = float(bundle["model"].predict(pd.DataFrame([f])[bundle["features"]])[0]); version, fb = bundle["model_version"], False
        except Exception:
            pred, version, fb = fallback_eta(f), FALLBACK_VERSION, True
    return {"predicted_delivery_minutes": round(max(pred, 1.0), 2), "model_version": version,
            "scoring_latency_ms": round((time.perf_counter() - t0) * 1000, 3), "used_fallback": fb}
