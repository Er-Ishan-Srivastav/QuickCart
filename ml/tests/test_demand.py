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
        """Overwrite data from the forecast hour onward (target window included): the features must not move."""
        t = np.array([200, 250, 300]); p = np.array([0, 1, 2])
        base = build_features(self.h, p, t)
        for i in range(3):
            h2 = tiny_history(); h2.sales[p[i], t[i]:] += 50; h2.stock[p[i], t[i]:] = 1
            h2 = History(h2.pairs, h2.dates, h2.sales, h2.stock, h2.discount, h2.day_context)
            self.assertNotEqual(build_target(h2, p[i:i + 1], t[i:i + 1])[0], build_target(self.h, p[i:i + 1], t[i:i + 1])[0])  # perturbation matters
            pd.testing.assert_frame_equal(base.iloc[[i]].reset_index(drop=True), build_features(h2, p[i:i + 1], t[i:i + 1]).reset_index(drop=True))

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

    def test_timezone_utc_converted_to_local(self):
        mk = lambda ts: pd.DataFrame({"forecast_time": [ts], "store_id": ["DS001"], "sku_id": ["SKU0001"]})
        utc = forecast_demand(mk("2026-10-25T12:30:00Z"), history=self.h, model_path="/nonexistent")   # 12:30Z = 18:00 IST
        local = forecast_demand(mk("2026-10-25 18:00:00"), history=self.h, model_path="/nonexistent")
        self.assertEqual(utc.forecast_time[0], pd.Timestamp("2026-10-25 18:00")); self.assertEqual(utc.predicted_units[0], local.predicted_units[0])

    def test_rain_scenario_layer(self):
        cfg = {"label": "rain-surge", "default_multiplier": 1.0, "multipliers": {"Tea & Coffee": 2.0, "Soft Drinks": 0.8}}
        sm = pd.DataFrame({"sku_id": ["SKU0001", "SKU0002"], "subcategory": ["Tea & Coffee", "Soft Drinks"]})
        fr = pd.DataFrame({"forecast_time": ["2026-10-25 18:00"] * 4, "store_id": ["DS001", "DS001", "DS002", "DS002"], "sku_id": ["SKU0001", "SKU0002"] * 2})
        base = forecast_demand(fr, history=self.h, model_path="/nonexistent")
        sc = forecast_demand(fr, history=self.h, model_path="/nonexistent", scenario=cfg, scenario_sku_map=sm)
        np.testing.assert_allclose(sc.predicted_units, base.predicted_units * np.array([2.0, 0.8, 2.0, 0.8]), atol=2e-4)
        self.assertEqual(sc.scenario_multiplier.tolist(), [2.0, 0.8, 2.0, 0.8]); self.assertTrue(sc.model_version.str.endswith("+rain-surge").all())
        half = forecast_demand(fr, history=self.h, model_path="/nonexistent", scenario=cfg, scenario_intensity=0.5, scenario_sku_map=sm)
        self.assertEqual(half.scenario_multiplier.tolist(), [1.5, 0.9, 1.5, 0.9])
        zero = forecast_demand(fr, history=self.h, model_path="/nonexistent", scenario=cfg, scenario_intensity=0, scenario_sku_map=sm)
        np.testing.assert_allclose(zero.predicted_units, base.predicted_units)
        with self.assertRaises(ValueError): forecast_demand(fr, history=self.h, model_path="/nonexistent", scenario=cfg, scenario_intensity=1.5, scenario_sku_map=sm)
        self.assertNotIn("scenario_multiplier", base.columns)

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
    COLS = ["store_id", "sku_id", "available_stock", "predicted_units_4h", "safety_stock", "recommended_restock_qty"]

    def test_scalar_arithmetic_and_contract_columns(self):
        out = calculate_restock(self.F, 1, 2)   # 3.3->3 ; 1.2->1 ; 6
        self.assertEqual(list(out.columns), self.COLS); self.assertEqual(out.recommended_restock_qty.tolist(), [3, 1, 6])

    def test_small_forecast_does_not_inflate(self):
        f = pd.DataFrame({"store_id": ["A"], "sku_id": ["S1"], "predicted_units": [0.08]})
        self.assertEqual(calculate_restock(f, 0, 1).recommended_restock_qty.tolist(), [1])   # 1.08 -> 1, not 2

    def test_never_negative_and_capacity_bound(self):
        self.assertTrue((calculate_restock(self.F, 100, 0).recommended_restock_qty == 0).all())
        capped = calculate_restock(self.F, 1, 2, max_on_hand=4)          # cap - available = 3
        self.assertEqual(capped.recommended_restock_qty.tolist(), [3, 1, 3])
        self.assertTrue((capped.recommended_restock_qty + capped.available_stock <= 4).all())

    def test_frame_inputs_and_validation(self):
        k = {"store_id": ["A", "A", "B"], "sku_id": ["S1", "S2", "S1"]}
        av = pd.DataFrame({**k, "available_stock": [0, 5, 2]}); ss = pd.DataFrame({**k, "safety_stock": [1, 1, 0]})
        self.assertEqual(calculate_restock(self.F, av, ss).recommended_restock_qty.tolist(), [3, 0, 3])
        with self.assertRaises(ValueError): calculate_restock(self.F, av.iloc[:2], ss)
        with self.assertRaises(ValueError): calculate_restock(self.F, -1, 0)
        with self.assertRaises(TypeError): calculate_restock(self.F, 1)   # safety_stock is required


class RecoveredTargetTests(unittest.TestCase):
    def test_recovered_vs_observed_target(self):
        h = tiny_history()
        rec = h.sales.astype("float32") + 0.5
        h2 = History(h.pairs, h.dates, h.sales, h.stock, h.discount, h.day_context, rec)
        obs = build_target(h2, np.array([0]), np.array([200]), recovered=False)[0]
        self.assertEqual(obs, h.sales[0, 200:204].sum())
        self.assertAlmostEqual(float(build_target(h2, np.array([0]), np.array([200]))[0]), obs + 2.0, places=4)

    def test_recovered_roundtrip(self):
        h = tiny_history(); h2 = History(h.pairs, h.dates, h.sales, h.stock, h.discount, h.day_context, h.sales + 0.25)
        with tempfile.TemporaryDirectory() as d:
            pth = os.path.join(d, "h.npz"); h2.save(pth)
            np.testing.assert_allclose(History.load(pth).recovered, h2.recovered)


if __name__ == "__main__":
    unittest.main()
