import unittest, tempfile, os
import numpy as np, pandas as pd
from quickcart_ml.demand.features import FEATURES, build_features, build_target
from quickcart_ml.demand.forecast import forecast_demand, calculate_restock, OUT_COLS, reload_models
from quickcart_ml.demand.train import train_demand
from quickcart_ml.demand.history import History
from tests.helpers import tiny_history

SMALL = {"n_train": 3000, "n_val": 500, "n_test": 500, "max_iter": 5, "train_last_day_exclusive": 14, "val_last_day_exclusive": 17, "eval_last_day_exclusive": 21}


class DemandTests(unittest.TestCase):
    def setUp(self):
        self.h = tiny_history(); reload_models()

    def test_no_future_leakage(self):
        t = np.array([200, 250, 300]); p = np.array([0, 1, 2])
        base = build_features(self.h, p, t)
        h2 = tiny_history(); h2.sales[:, 250:] += 50; h2.stock[:, 250:] = 1  # change data at/after forecast times
        h2 = History(h2.pairs, h2.dates, h2.sales, h2.stock, h2.discount, h2.day_context)
        alt = build_features(h2, np.array([0]), np.array([200]))
        pd.testing.assert_frame_equal(base.iloc[[0]].reset_index(drop=True), alt.reset_index(drop=True))

    def test_target_is_next_4_hours(self):
        y = build_target(self.h, np.array([1]), np.array([200]))
        self.assertEqual(y[0], self.h.sales[1, 200:204].sum())

    def test_origin_bounds(self):
        with self.assertRaises(ValueError): build_features(self.h, np.array([0]), np.array([10]))
        with self.assertRaises(ValueError): build_features(self.h, np.array([0]), np.array([self.h.T + 1]))

    def test_forecast_schema_horizon_nonneg_fallback(self):
        fr = pd.DataFrame({"forecast_time": ["2026-10-25T10:20:00"] * 2, "store_id": ["DS001", "DS002"], "sku_id": ["SKU0001", "SKU0002"]})
        out = forecast_demand(fr, history=self.h, model_path="/nonexistent")
        self.assertEqual(list(out.columns), OUT_COLS); self.assertTrue((out.horizon_minutes == 240).all())
        self.assertTrue((out.predicted_units >= 0).all()); self.assertEqual(out.model_version[0], "demand-fallback-ma7")
        self.assertEqual(out.forecast_time[0], pd.Timestamp("2026-10-25 10:00"))

    def test_unknown_pair_and_missing_cols(self):
        with self.assertRaises(ValueError):
            forecast_demand(pd.DataFrame({"forecast_time": ["2026-10-25"], "store_id": ["DS999"], "sku_id": ["SKU0001"]}), history=self.h)
        with self.assertRaises(ValueError): forecast_demand(pd.DataFrame({"store_id": ["DS001"]}), history=self.h)

    def test_train_reproducible_and_feature_passthrough(self):
        with tempfile.TemporaryDirectory() as d:
            a = os.path.join(d, "a.joblib"); b = os.path.join(d, "b.joblib")
            ra = train_demand(self.h, SMALL, seed=3, save_path=a, report=False); rb = train_demand(self.h, SMALL, seed=3, save_path=b, report=False)
            self.assertEqual(ra["metrics"], rb["metrics"])
            fr = pd.DataFrame({"forecast_time": ["2026-10-25 10:00"] * 3, "store_id": ["DS001"] * 3, "sku_id": ["SKU0001"] * 3})
            o1 = forecast_demand(fr, history=self.h, model_path=a)
            X = build_features(self.h, np.zeros(3, int), np.full(3, 24 * 12 + 10))
            o2 = forecast_demand(pd.concat([fr, X], axis=1), model_path=a)   # live-feature path, no history
            np.testing.assert_allclose(o1.predicted_units, o2.predicted_units)
            rain = forecast_demand(fr, history=self.h, model_path=a, weather_override={"precpt": 30, "rain_flag": 1})
            self.assertEqual(len(rain), 3)
            with self.assertRaises(ValueError): forecast_demand(fr, history=self.h, model_path=a, weather_override={"bogus": 1})

    def test_history_roundtrip(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "h.npz"); self.h.save(p); h2 = History.load(p)
            np.testing.assert_array_equal(h2.sales, self.h.sales); self.assertEqual(list(h2.pairs.sku_id), list(self.h.pairs.sku_id))


class RestockTests(unittest.TestCase):
    F = pd.DataFrame({"store_id": ["A", "A", "B"], "sku_id": ["S1", "S2", "S1"], "predicted_units": [2.3, 0.2, 5.0]})

    def test_scalar_arithmetic(self):
        out = calculate_restock(self.F, 1, 2)   # 2.3+2-1=3.3->4 ; 0.2+2-1=1.2->2 ; 5+2-1=6
        self.assertEqual(out.recommended_restock_qty.tolist(), [4, 2, 6])

    def test_never_negative(self):
        self.assertTrue((calculate_restock(self.F, 100, 0).recommended_restock_qty == 0).all())

    def test_frame_inputs_and_validation(self):
        av = pd.DataFrame({"store_id": ["A", "A", "B"], "sku_id": ["S1", "S2", "S1"], "available_stock": [0, 5, 2]})
        ss = pd.DataFrame({"store_id": ["A", "A", "B"], "sku_id": ["S1", "S2", "S1"], "safety_stock": [1, 1, 0]})
        self.assertEqual(calculate_restock(self.F, av, ss).recommended_restock_qty.tolist(), [4, 0, 3])
        with self.assertRaises(ValueError): calculate_restock(self.F, av.iloc[:2], ss)
        with self.assertRaises(ValueError): calculate_restock(self.F, -1, 0)


if __name__ == "__main__":
    unittest.main()
