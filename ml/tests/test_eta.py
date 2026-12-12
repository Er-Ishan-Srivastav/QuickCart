import unittest, tempfile, os
from quickcart_ml.eta.inference import predict_eta, reload_models
from quickcart_ml.eta.spec import ETA_FEATURES, fallback_eta, haversine_km
from quickcart_ml.eta.synthetic import generate_eta_dataset
from quickcart_ml.eta.train import train_eta

REQ = {"distance_store_to_customer_km": 3.0, "rider_to_store_km": 1.0, "distinct_items": 5, "total_quantity": 8,
       "store_active_orders": 6, "rainfall_mm": 0, "order_hour": 13, "day_of_week": 2, "pick_complexity": 2.0}


class EtaTests(unittest.TestCase):
    def test_validation(self):
        for bad in ({**REQ, "rainfall_mm": -1}, {**REQ, "order_hour": 24}, {**REQ, "distinct_items": float("nan")}, {**REQ, "total_quantity": "5"}):
            with self.assertRaises(ValueError): predict_eta(bad, model_path="/nonexistent")
        miss = dict(REQ); miss.pop("rider_to_store_km")
        with self.assertRaises(ValueError): predict_eta(miss, model_path="/nonexistent")

    def test_fallback_schema_and_monotonic(self):
        r = predict_eta(REQ, model_path="/nonexistent")
        self.assertTrue(r["used_fallback"]); self.assertEqual(set(r), {"predicted_delivery_minutes", "model_version", "scoring_latency_ms", "used_fallback"})
        far = predict_eta({**REQ, "distance_store_to_customer_km": 9.0}, model_path="/nonexistent")
        self.assertGreater(far["predicted_delivery_minutes"], r["predicted_delivery_minutes"])
        self.assertGreater(r["predicted_delivery_minutes"], 0)

    def test_generator_reproducible_and_bounded(self):
        a, b = generate_eta_dataset(500, 7), generate_eta_dataset(500, 7)
        self.assertTrue(a.equals(b)); self.assertFalse(a.equals(generate_eta_dataset(500, 8)))
        self.assertTrue((a.delivery_minutes > 0).all()); self.assertEqual(list(a.columns[:-1]), ETA_FEATURES)

    def test_train_and_predict_model(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "m.joblib"); reload_models()
            m = train_eta(n=3000, seed=1, save_path=path, report=False)
            self.assertLess(m["hist_gradient_boosting"]["MAE_min"], m["mean_baseline"]["MAE_min"])
            r = predict_eta(REQ, model_path=path)
            self.assertFalse(r["used_fallback"]); self.assertGreater(r["predicted_delivery_minutes"], 0)

    def test_haversine(self):
        self.assertAlmostEqual(haversine_km(19.0, 72.8, 19.0, 72.8), 0.0)
        self.assertAlmostEqual(haversine_km(19.0, 72.8, 20.0, 72.8), 111.2, delta=0.5)


if __name__ == "__main__":
    unittest.main()
