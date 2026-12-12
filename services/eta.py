"""ETA model adapter with a deterministic fallback when no artifact exists."""
from pathlib import Path
import time
import joblib
from services.config import settings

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
        keys = ["store_customer_distance_km", "rider_store_distance_km", "item_count", "total_quantity", "queue_length", "rainfall_mm", "hour"]
        vals = [float(features.get(k, 0) or 0) for k in keys]
        if self.model is not None:
            prediction = float(self.model.predict([vals])[0])
        else:
            prediction = 3.0 + vals[0] * 2.3 + vals[1] * 1.1 + vals[2] * 0.18 + vals[3] * 0.08 + vals[4] * 0.65 + vals[5] * 0.12
        prediction = max(3.0, min(45.0, prediction))
        return {"predicted_delivery_minutes": round(prediction, 1), "model_version": self.model_version,
                "scoring_latency_ms": round((time.perf_counter() - start) * 1000, 3)}

eta_predictor = ETAPredictor()
