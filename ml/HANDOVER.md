# ML handover to Ishan

**Branch:** `feature/ankita-ml` | **Owner folder:** `ml/` only | **Latest commit:** run `git log -1 --oneline` after pushing and paste here
**Run:** `python -m quickcart_ml.cli train-all` | **Test:** `cd ml && PYTHONPATH=src:. python -m unittest discover -s tests -t .` (15 tests, pass)
**Outputs:** `ml/artifacts/` (models), `ml/reports/` (metrics, samples, data dictionaries)

## Public interfaces (`from quickcart_ml import ...`)
**1. `predict_eta(features: dict) -> dict`**
Request keys (all required, numeric): `distance_store_to_customer_km, rider_to_store_km, distinct_items, total_quantity, store_active_orders, rainfall_mm, order_hour, day_of_week, pick_complexity` (units/ranges: `reports/eta_data_dictionary.md`).
Response: `{"predicted_delivery_minutes": 30.71, "model_version": "eta-hgb-1.0.0-synthetic", "scoring_latency_ms": 4.8, "used_fallback": false}`
Invalid/missing input raises `ValueError`. If the model file cannot load, a deterministic formula is used (`model_version = eta-fallback-formula-1.0.0`, `used_fallback = true`). Model loads once (cached). Optional `haversine_km()` in `quickcart_ml.eta.spec`.

**2. `forecast_demand(frame, history=None, weather_override=None) -> DataFrame`**
Input columns: `forecast_time, store_id, sku_id` (time floored to the hour). Output columns: `forecast_time, store_id, sku_id, horizon_minutes (=240), predicted_units, model_version`.
- *History mode (default):* features are built from `ml/artifacts/demand_history.npz`. `forecast_time` must lie within the history window (2026-10-20 .. 2026-12-12 00:00).
- *Live mode (for integration):* if the frame already contains every column of `quickcart_ml.demand.features.FEATURES` (21 numeric columns, definitions in `reports/demand_data_dictionary.md`), those are used directly - no history file needed. **Ishan/Siddhi: compute these from the streaming aggregates.**
- `weather_override={"precpt": 25, "rain_flag": 1}` gives a rain what-if. Missing model -> 7-day moving-average fallback (`demand-fallback-ma7`).

**3. `calculate_restock(forecast, available_stock, safety_stock=0) -> DataFrame`**
`recommended_restock_qty = max(0, ceil(predicted_units + safety_stock - available_stock))` (integer units). `available_stock`/`safety_stock` can be a scalar or a DataFrame with `store_id, sku_id, available_stock|safety_stock`. Returns the forecast plus `available_stock, safety_stock, recommended_restock_qty`. Per-pair `safety_stock_units` is available in `store_sku_capacity.csv`.

## Metrics (read these honestly)
**ETA - SYNTHETIC holdout, not real delivery accuracy.** MAE/RMSE (min): mean baseline 6.43/8.49; fallback formula 2.35/3.26; linear 2.31/3.23; **HistGradientBoosting 2.02/2.69** (served). Label mean 24.6 min.
**Demand - time-based split** (train days 1-38, validation 39-44, test 45-50; windows purged at split edges; 400k random store-SKU-hour test origins covering all 24,000 pairs):

| Test | MAE | RMSE | WAPE | bias (pred/actual) |
|---|---|---|---|---|
| **HGB (Poisson)** | **0.229** | **0.434** | **1.27** | 0.98 |
| 7-day moving average | 0.239 | 0.467 | 1.32 | 1.05 |
| yesterday same window | 0.256 | 0.617 | 1.42 | 1.00 |

Gain over the moving average is modest (~4% MAE, ~7% RMSE). WAPE > 1 is expected: the average store-SKU sells only ~0.2 units per 4 h window, so errors on a single window are large relative to volume. Per-store breakdown: `reports/demand_metrics_by_store.csv`. The model is meaningful for ranking and aggregate restocking, not for exact single-SKU counts.

## Data findings and limitations
1. **The supplied data differs from the playbook:** it contains real (synthetic-generated) hourly sales and stock-status vectors, so hourly demand is used directly - no synthetic disaggregation. Target = next-4-hour sum directly (equivalent to summing four hourly predictions, not a separate hourly model).
2. **Days 51-60 are exact copies of days 37-46** (the README's "14-day replay"; verified 100% identical). They are excluded from training and evaluation to prevent leakage. Do not use them for any accuracy claims.
3. **Sales are stockout-censored** (~20% of store-SKU-days). Predictions estimate *observed* sales, so true demand in stockout-prone items is under-predicted; `latent_demand_units` (daily only) was not used. Safety stock partly compensates.
4. Only 5 rain days in 60: `reports/rain_effect_by_subcategory.csv` (uplift ratios ~1.0-1.08) is thin evidence. The rain what-if moves forecasts only slightly.
5. Weather/festival/discount for the forecast day are treated as known in advance. Beyond the history window they default to 0/median temperature.
6. Forecast origins are hour-aligned; windows are 4 consecutive hours, may cross midnight.
7. All data is synthetic; store coordinates are illustrative.

## Integration notes
- Final demo must feed live aggregates, not the history file. Use live mode with real features.
- Keep `quickcart_ml` pinned to scikit-learn >= 1.3 (models are joblib pickles; retrain if the sklearn major version changes).
- Do not commit `demand_history.npz`; regenerate with `python -m quickcart_ml.cli build-history`.
- Shared contract changes I would propose (not edited, per rules): none required.
