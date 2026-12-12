"""python -m quickcart_ml.cli {train-eta|build-history|train-demand|train-all|sample}"""
from __future__ import annotations
import argparse, json
import numpy as np
import pandas as pd
from .common.config import ARTIFACT_DIR, REPORT_DIR, load_config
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
    h = build_history(); h.save(p)
    load_reference()["skus"][["sku_id", "category", "subcategory"]].to_csv(ARTIFACT_DIR / "sku_subcategory.csv", index=False)
    return h


TYPICAL = {"distance_store_to_customer_km": 1.4, "rider_to_store_km": 0.6, "distinct_items": 4, "total_quantity": 6,
           "store_active_orders": 3, "rainfall_mm": 0, "order_hour": 19, "day_of_week": 4, "pick_complexity": 2.0}


def cmd_rain_demo(store="DS001", when="2026-12-11 18:00", fixture_fill=0.35):
    """Before/after rain story for the final presentation. available_stock is a FIXTURE (fixture_fill x max_on_hand), not real inventory."""
    from .demand.scenario import load_scenario
    REPORT_DIR.mkdir(exist_ok=True)
    cfg = load_scenario(); h = History.load(ARTIFACT_DIR / HISTORY_FILE); sku = pd.read_csv(ARTIFACT_DIR / "sku_subcategory.csv")
    pp = h.pairs[h.pairs.store_id == store].reset_index(drop=True)
    fr = pd.DataFrame({"forecast_time": pd.Timestamp(when), "store_id": store, "sku_id": pp.sku_id})
    base = forecast_demand(fr, history=h)
    rain = forecast_demand(fr, history=h, weather_override=cfg["rain_weather_override"], scenario="rain_surge")
    avail = pd.DataFrame({"store_id": store, "sku_id": pp.sku_id, "available_stock": np.round(pp.max_on_hand * fixture_fill)})
    kw = dict(available_stock=avail, safety_stock=pp[["store_id", "sku_id", "safety_stock"]], max_on_hand=pp[["store_id", "sku_id", "max_on_hand"]])
    rb, rr = calculate_restock(base, **kw), calculate_restock(rain, **kw)
    d = pd.DataFrame({"sku_id": pp.sku_id, "units_dry": base.predicted_units, "units_rain": rain.predicted_units,
                      "restock_dry": rb.recommended_restock_qty, "restock_rain": rr.recommended_restock_qty,
                      "multiplier": rain.scenario_multiplier}).merge(sku, on="sku_id")
    d.to_csv(REPORT_DIR / "rain_demo_by_sku.csv", index=False)
    g = d.groupby("subcategory").agg(skus=("sku_id", "size"), units_dry=("units_dry", "sum"), units_rain=("units_rain", "sum"),
                                     restock_dry=("restock_dry", "sum"), restock_rain=("restock_rain", "sum"), multiplier=("multiplier", "mean"))
    g["restock_added"] = g.restock_rain - g.restock_dry
    g = g.sort_values("restock_added", ascending=False).round(2); g.to_csv(REPORT_DIR / "rain_demo_by_subcategory.csv")
    eta_dry = predict_eta(TYPICAL); eta_rain = predict_eta({**TYPICAL, "rainfall_mm": 12, "store_active_orders": 5})
    summ = {"store": store, "forecast_time": when, "scenario": cfg["label"], "fixture_available_stock_fraction_of_max": fixture_fill,
            "total_restock_units_dry": int(rb.recommended_restock_qty.sum()), "total_restock_units_rain": int(rr.recommended_restock_qty.sum()),
            "skus_to_restock_dry": int((rb.recommended_restock_qty > 0).sum()), "skus_to_restock_rain": int((rr.recommended_restock_qty > 0).sum()),
            "eta_minutes_dry_queue3": eta_dry["predicted_delivery_minutes"], "eta_minutes_rain12mmh_queue5": eta_rain["predicted_delivery_minutes"],
            "note": "Rain surge multipliers are a labelled SCENARIO assumption (config/rain_scenario.json), not learned from data."}
    (REPORT_DIR / "rain_demo_summary.json").write_text(json.dumps(summ, indent=2))
    print(json.dumps(summ, indent=2)); print(g.head(8).to_string())


def cmd_bench_eta(n=5000, threads=8):
    """Single-thread and concurrent latency of predict_eta (model warmed first). Writes reports/eta_latency.json."""
    import time
    from concurrent.futures import ThreadPoolExecutor
    from .eta.inference import warmup
    REPORT_DIR.mkdir(exist_ok=True); warmup()
    def one(_):
        t0 = time.perf_counter(); predict_eta(TYPICAL); return (time.perf_counter() - t0) * 1000
    seq = [one(i) for i in range(n)]
    t0 = time.perf_counter()
    with ThreadPoolExecutor(threads) as ex:
        conc = list(ex.map(one, range(n)))
    wall = time.perf_counter() - t0
    q = lambda a: {"p50_ms": round(float(np.percentile(a, 50)), 3), "p95_ms": round(float(np.percentile(a, 95)), 3), "p99_ms": round(float(np.percentile(a, 99)), 3)}
    res = {"calls": n, "sequential": q(seq), f"concurrent_{threads}_threads": {**q(conc), "throughput_per_s": round(n / wall)}}
    (REPORT_DIR / "eta_latency.json").write_text(json.dumps(res, indent=2)); print(json.dumps(res, indent=2))


def cmd_sample():
    REPORT_DIR.mkdir(exist_ok=True)
    req = {**TYPICAL, "order_hour": 13}
    resp = predict_eta(req)
    (REPORT_DIR / "sample_eta_response.json").write_text(json.dumps({"request": req, "response": resp}, indent=2))
    h = History.load(ARTIFACT_DIR / HISTORY_FILE)
    T = h.T; end = h.dates[0] + pd.Timedelta(hours=T)
    rng = np.random.default_rng(1); idx = rng.choice(h.P, 5, replace=False)
    frame = pd.DataFrame({"forecast_time": [end - pd.Timedelta(hours=6)] * 5, "store_id": h.pairs.store_id[idx].values, "sku_id": h.pairs.sku_id[idx].values})
    fc = forecast_demand(frame, history=h)
    avail = pd.DataFrame({"store_id": fc.store_id, "sku_id": fc.sku_id, "available_stock": [0, 1, 2, 5, 0]})
    pp = h.pairs
    out = calculate_restock(fc, avail, pp[["store_id", "sku_id", "safety_stock"]], pp[["store_id", "sku_id", "max_on_hand"]])
    out.to_csv(REPORT_DIR / "sample_forecast_restock.csv", index=False)
    rain = forecast_demand(frame, history=h, weather_override={"precpt": 25.0, "rain_flag": 1})
    print(json.dumps(resp)); print(out.to_string(index=False)); print("rain what-if:", rain.predicted_units.tolist(), "vs base:", fc.predicted_units.tolist())


def main(argv=None):
    ap = argparse.ArgumentParser(prog="quickcart_ml")
    ap.add_argument("cmd", choices=["train-eta", "build-history", "train-demand", "train-all", "sample", "rain-demo", "bench-eta"])
    ap.add_argument("--rebuild-history", action="store_true")
    a = ap.parse_args(argv)
    if a.cmd in ("train-eta", "train-all"):
        print(json.dumps(train_eta(), indent=2))
    if a.cmd == "build-history":
        _history(True); print("history saved")
    if a.cmd in ("train-demand", "train-all"):
        h = _history(a.rebuild_history)
        res = train_demand(h, skus=load_reference()['skus']); print(json.dumps(res["metrics"], indent=2))
        rain_effect_by_subcategory(h, load_reference()["skus"], load_config()["demand"]["eval_last_day_exclusive"]).to_csv(REPORT_DIR / "rain_effect_by_subcategory.csv", index=False)
        (REPORT_DIR / "demand_metrics.json").write_text(json.dumps(res, indent=2))
    if a.cmd == "sample":
        cmd_sample()
    if a.cmd == "rain-demo":
        cmd_rain_demo()
    if a.cmd == "bench-eta":
        cmd_bench_eta()


if __name__ == "__main__":
    main()
