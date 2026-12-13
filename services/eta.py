"""ETA model adapter with vectorized batch inference and deterministic fallback."""
from pathlib import Path
import time
import joblib
import numpy as np
from services.config import settings

FEATURE_KEYS = [
    "store_customer_distance_km",
    "rider_store_distance_km",
    "item_count",
    "total_quantity",
    "queue_length",
    "rainfall_mm",
    "hour",
]


class ETAPredictor:
    def __init__(self):
        self.model = None
        self.model_version = "heuristic-v1"
        self.path = Path(settings.model_dir) / "eta_model.joblib"
        self.loaded_mtime = None
        self._reload_if_changed()

    def _reload_if_changed(self):
        try:
            modified = self.path.stat().st_mtime
        except FileNotFoundError:
            self.model = None
            self.loaded_mtime = None
            self.model_version = "heuristic-v1"
            return
        if self.loaded_mtime != modified:
            try:
                self.model = joblib.load(self.path)
                self.loaded_mtime = modified
                self.model_version = "synthetic-hgb-v1"
            except Exception:
                self.model = None
                self.model_version = "heuristic-v1"

    def predict(self, features: dict) -> dict:
        self._reload_if_changed()
        start = time.perf_counter()
        vals = [float(features.get(k, 0) or 0) for k in FEATURE_KEYS]
        if self.model is not None:
            prediction = float(self.model.predict([vals])[0])
        else:
            prediction = 3.0 + vals[0] * 2.3 + vals[1] * 1.1 + vals[2] * 0.18 + vals[3] * 0.08 + vals[4] * 0.65 + vals[5] * 0.12
        prediction = max(3.0, min(45.0, prediction))
        return {
            "predicted_delivery_minutes": round(prediction, 1),
            "model_version": self.model_version,
            "scoring_latency_ms": round((time.perf_counter() - start) * 1000, 3),
        }

    def predict_batch(self, feature_rows: list[list[float]]) -> tuple[list[float], float]:
        """Vectorized ML inference for high-throughput Kafka stream batches."""
        self._reload_if_changed()
        if not feature_rows:
            return [], 0.0
        start = time.perf_counter()
        arr = np.asarray(feature_rows, dtype=np.float64)
        if self.model is not None:
            preds = self.model.predict(arr)
        else:
            preds = (
                3.0
                + arr[:, 0] * 2.3
                + arr[:, 1] * 1.1
                + arr[:, 2] * 0.18
                + arr[:, 3] * 0.08
                + arr[:, 4] * 0.65
                + arr[:, 5] * 0.12
            )
        preds = np.clip(preds, 3.0, 45.0)
        latency_ms = round((time.perf_counter() - start) * 1000, 3)
        return [round(float(x), 1) for x in preds], latency_ms


eta_predictor = ETAPredictor()
