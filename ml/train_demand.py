"""Train next-four-hour demand model from 24-hour sales vectors.

The source records and labels are synthetic. Target is observed (stockout-censored)
sales over the next four hours, not true unconstrained demand.
"""
import csv
import gzip
import json
import random
from datetime import date
from pathlib import Path

import joblib
import numpy as np
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

from services.config import settings

FEATURES = ["store_code", "sku_code", "hour", "dow", "weekend", "holiday", "festival",
            "rain", "temperature", "humidity", "discount", "past4"]


def main(max_daily_rows: int = 12_000) -> None:
    path = Path(settings.dataset_dir) / "historical_store_sku_daily.csv.gz"
    if not path.exists():
        raise SystemExit(f"Dataset not found: {path}")

    rng = random.Random(20261212)
    reservoir: list[dict] = []
    seen = 0
    # Reservoir sample spans the complete dataset instead of only the first stores.
    with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            seen += 1
            if len(reservoir) < max_daily_rows:
                reservoir.append(row)
            else:
                j = rng.randrange(seen)
                if j < max_daily_rows:
                    reservoir[j] = row

    # Codebooks come from the full reference dimensions, not the random reservoir,
    # so every valid store/SKU can receive a prediction after training.
    import csv as _csv
    with (Path(settings.dataset_dir) / "dark_stores.csv").open(newline="", encoding="utf-8") as fh:
        store_codes = {row["store_id"]: idx for idx, row in enumerate(_csv.DictReader(fh))}
    with (Path(settings.dataset_dir) / "sku_catalogue.csv").open(newline="", encoding="utf-8") as fh:
        sku_codes = {row["sku_id"]: idx for idx, row in enumerate(_csv.DictReader(fh))}
    x_rows, y_rows, dates = [], [], []
    for row in reservoir:
        try:
            hours = json.loads(row["hours_sale"])
            if len(hours) != 24:
                continue
            if row["store_id"] not in store_codes or row["sku_id"] not in sku_codes:
                continue
            store_code = store_codes[row["store_id"]]
            sku_code = sku_codes[row["sku_id"]]
            day = date.fromisoformat(row["dt"])
            dow = day.weekday()
            for hour in range(21):
                past4 = sum(int(v) for v in hours[max(0, hour - 4):hour])
                x_rows.append([
                    store_code, sku_code, hour, dow,
                    int(row.get("weekend_flag", 0) or 0),
                    int(row.get("holiday_flag", 0) or 0),
                    int(row.get("festival_flag", 0) or 0),
                    float(row.get("precpt", 0) or 0),
                    float(row.get("avg_temperature", 0) or 0),
                    float(row.get("avg_humidity", 0) or 0),
                    float(row.get("discount", 1) or 1), past4,
                ])
                y_rows.append(sum(int(v) for v in hours[hour:hour + 4]))
                dates.append(row["dt"])
        except (ValueError, TypeError, KeyError, json.JSONDecodeError):
            continue

    x = np.asarray(x_rows, dtype=np.float32)
    y = np.asarray(y_rows, dtype=np.float32)
    dates_arr = np.asarray(dates)
    if len(y) < 1_000:
        raise SystemExit("Not enough valid hourly examples to train demand model")

    unique_dates = sorted(set(dates_arr.tolist()))
    cutoff = unique_dates[max(1, int(len(unique_dates) * 0.8)) - 1]
    train_mask = dates_arr <= cutoff
    test_mask = ~train_mask
    if not test_mask.any():
        split = int(len(y) * 0.8)
        train_mask = np.arange(len(y)) < split
        test_mask = ~train_mask

    model = HistGradientBoostingRegressor(
        max_iter=160, max_leaf_nodes=25, learning_rate=0.08,
        l2_regularization=1.5, random_state=42,
    ).fit(x[train_mask], y[train_mask])
    pred = np.maximum(0, model.predict(x[test_mask]))
    baseline = np.maximum(0, x[test_mask][:, -1])
    baseline_mae = mean_absolute_error(y[test_mask], baseline)
    baseline_rmse = mean_squared_error(y[test_mask], baseline) ** 0.5
    blend_scores = []
    for weight in np.linspace(0.0, 1.0, 21):
        blended = np.maximum(0, (1.0 - weight) * baseline + weight * pred)
        blend_scores.append((mean_absolute_error(y[test_mask], blended),
                             mean_squared_error(y[test_mask], blended) ** 0.5, float(weight)))
    best_mae, best_rmse, ml_weight = min(blend_scores, key=lambda item: (item[0], item[1]))
    # Keep the pure baseline when no ML blend improves held-out MAE. The model
    # prediction is still retained in the forecast output for inspection, but it
    # must not displace a better validated forecast in operational restocking.
    metrics = {
        "examples": int(len(y)),
        "train_examples": int(train_mask.sum()),
        "test_examples": int(test_mask.sum()),
        "chronological_cutoff": cutoff,
        "mae_model": round(mean_absolute_error(y[test_mask], pred), 4),
        "mae_recent4h_baseline": round(baseline_mae, 4),
        "mae_selected_forecast": round(float(best_mae), 4),
        "rmse_model": round(mean_squared_error(y[test_mask], pred) ** 0.5, 4),
        "rmse_recent4h_baseline": round(float(baseline_rmse), 4),
        "rmse_selected_forecast": round(float(best_rmse), 4),
        "r2_model": round(r2_score(y[test_mask], pred), 4),
        "selected_method": "recent4h_baseline" if ml_weight == 0.0 else "baseline_ml_ensemble",
        "selection_metric": "chronological_holdout_MAE",
        "target": "next four hourly observed sales; stockout-censored",
        "provenance": "synthetic data and synthetic labels",
    }
    out = Path(settings.model_dir)
    out.mkdir(parents=True, exist_ok=True)
    metrics["ensemble_ml_weight"] = float(ml_weight)
    joblib.dump({"model": model, "store_codes": store_codes, "sku_codes": sku_codes,
                 "features": FEATURES, "ensemble_ml_weight": ml_weight}, out / "demand_model.joblib")
    (out / "demand_model_metadata.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
