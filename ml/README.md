# ml/ - QuickCart Team 5 ML module (Ankita Rajendra Hiwale)

Two independently callable models. No imports from other team modules; no Redis/API needed.
- **Model A - ETA regression:** `predict_eta(features) -> dict` (synthetic labels, deterministic fallback)
- **Model B - 4-hour demand forecast:** `forecast_demand(frame) -> DataFrame`, plus `calculate_restock(...)`

## Setup (from repo root, Git Bash)
```bash
python -m venv .venv && source .venv/Scripts/activate
python -m pip install -r ml/requirements.txt
python -m pip install -e ./ml
# extract data/source/dark_store_custom_dataset.zip into data/raw/ (or: export QUICKCART_DATA_DIR=<folder with the CSVs>)
```
The loader reads `historical_store_sku_daily_clean.csv` (or `.csv.gz`), `dark_stores.csv`, `sku_catalogue.csv`, `store_sku_capacity.csv`, `weather_daily.csv`, `festival_calendar.csv`.

## Run
```bash
python -m quickcart_ml.cli train-all        # trains ETA + demand, writes ml/artifacts/ and ml/reports/ (~1 min)
python -m quickcart_ml.cli sample           # sample ETA response + forecast + restock
python -m quickcart_ml.cli rain-demo        # before/after rain story (restock + ETA) for the presentation
python -m quickcart_ml.cli bench-eta        # ETA latency p50/p95/p99
# or individually: train-eta | build-history | train-demand (add --rebuild-history to train-all after data changes)
```
## Test (unittest - runs with or without pytest)
```bash
cd ml && PYTHONPATH=src:. python -m unittest discover -s tests -t .
```
## Outputs
`ml/artifacts/eta_model.joblib` (0.7 MB), `demand_model.joblib` (1.8 MB) - commit these.
`ml/artifacts/demand_history.npz` (3 MB, regenerate with `build-history`; git-ignored via `ml/.gitignore`).
`ml/reports/`: `eta_metrics.json`, `demand_metrics.json`, `demand_metrics_by_store.csv`, `rain_effect_by_subcategory.csv`, `sample_*`, data dictionaries.

See `HANDOVER.md` for interfaces, metrics and limitations.
