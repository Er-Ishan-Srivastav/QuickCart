"""python -m quickcart_ml.cli {train-eta|build-history|train-demand|train-all|sample}"""
from __future__ import annotations
import argparse, json
import numpy as np
import pandas as pd
from .common.config import ARTIFACT_DIR, REPORT_DIR
from .data.loader import load_reference
from .demand.forecast import HISTORY_FILE, forecast_demand, calculate_restock
from .demand.history import History, build_history
from .demand.train import rain_effect_by_subcategory, train_demand
from .eta.inference import predict_eta
from .eta.train import train_eta


def _history(rebuild=False) -> History:
    p = ARTIFACT_DIR / HISTORY_FILE
    if p.exists() and not rebuild:
        return History.load(p)
    ARTIFACT_DIR.mkdir(exist_ok=True)
    h = build_history(); h.save(p); return h


def cmd_sample():
    REPORT_DIR.mkdir(exist_ok=True)
    req = {"distance_store_to_customer_km": 3.2, "rider_to_store_km": 1.1, "distinct_items": 6, "total_quantity": 9,
           "store_active_orders": 7, "rainfall_mm": 12, "order_hour": 19, "day_of_week": 4, "pick_complexity": 2.5}
    resp = predict_eta(req)
    (REPORT_DIR / "sample_eta_response.json").write_text(json.dumps({"request": req, "response": resp}, indent=2))
    h = History.load(ARTIFACT_DIR / HISTORY_FILE)
    T = h.T; end = h.dates[0] + pd.Timedelta(hours=T)
    rng = np.random.default_rng(1); idx = rng.choice(h.P, 5, replace=False)
    frame = pd.DataFrame({"forecast_time": [end - pd.Timedelta(hours=6)] * 5, "store_id": h.pairs.store_id[idx].values, "sku_id": h.pairs.sku_id[idx].values})
    fc = forecast_demand(frame, history=h)
    avail = pd.DataFrame({"store_id": fc.store_id, "sku_id": fc.sku_id, "available_stock": [0, 1, 2, 5, 0]})
    out = calculate_restock(fc, avail, h.pairs.set_index(["store_id", "sku_id"]).loc[list(zip(fc.store_id, fc.sku_id)), "safety_stock"].reset_index().rename(columns={"safety_stock": "safety_stock"}))
    out.to_csv(REPORT_DIR / "sample_forecast_restock.csv", index=False)
    rain = forecast_demand(frame, history=h, weather_override={"precpt": 25.0, "rain_flag": 1})
    print(json.dumps(resp)); print(out.to_string(index=False)); print("rain scenario:", rain.predicted_units.tolist(), "vs base:", fc.predicted_units.tolist())


def main(argv=None):
    ap = argparse.ArgumentParser(prog="quickcart_ml")
    ap.add_argument("cmd", choices=["train-eta", "build-history", "train-demand", "train-all", "sample"])
    ap.add_argument("--rebuild-history", action="store_true")
    a = ap.parse_args(argv)
    if a.cmd in ("train-eta", "train-all"):
        print(json.dumps(train_eta(), indent=2))
    if a.cmd == "build-history":
        _history(True); print("history saved")
    if a.cmd in ("train-demand", "train-all"):
        h = _history(a.rebuild_history)
        res = train_demand(h); print(json.dumps(res["metrics"], indent=2))
        rain_effect_by_subcategory(h, load_reference()["skus"]).to_csv(REPORT_DIR / "rain_effect_by_subcategory.csv", index=False)
        (REPORT_DIR / "demand_metrics.json").write_text(json.dumps(res, indent=2))
    if a.cmd == "sample":
        cmd_sample()


if __name__ == "__main__":
    main()
