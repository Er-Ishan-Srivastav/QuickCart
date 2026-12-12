# QuickCart dataset handoff — preferred FreshRetailNet-referenced archive

## Preferred source

Use the user-provided `quickcart_freshretailnet_reference_dataset.zip`. Extract it to:

```text
data/raw/quickcart_freshretailnet_reference_dataset/
```

The archive is intentionally not committed in the current code patch because it is approximately 37 MB. Each local runtime must have the archive extracted at the path above. The older `dark_store_custom_dataset.zip` is retained in the repository for reference but is not the preferred source for the hourly demand pipeline.

## Coverage

The archive is a synthetic QuickCart dataset inspired by the schema and modelling shape of FreshRetailNet-50K. No FreshRetailNet source rows are copied. The archive's own manifest and quality report state:

| Asset | Coverage |
|---|---:|
| Dark stores | 20 |
| SKU catalogue | 2,000 |
| Store-SKU capacity / assortment | 40,000 |
| Daily active store-SKU panel | 1,440,000 rows |
| Historical order headers | 379,980 |
| Historical order-item aggregates | 718,229 rows |
| Weather observations | 60 days |
| Festival/calendar observations | 60 days |
| Hourly sales vector | 24 values per daily panel row |
| Hourly stock-status vector | 24 values per daily panel row |
| Date range | 2026-10-13 to 2026-12-11 |

The manifest reports 1,636,921 observed units in both the daily panel and historical order-item aggregates. The local validation script confirms this exact match and confirms zero malformed 24-value hourly vectors.

## Files

- `dark_stores.csv` — 20 illustrative store records and coordinates.
- `sku_catalogue.csv` — product, category, brand, price and shelf-life reference data.
- `store_sku_capacity.csv` — all 40,000 store-SKU combinations, active assortment flags, max stock, reorder and safety levels.
- `historical_store_sku_daily.csv.gz` — 1.44M daily store-SKU records with 24-value `hours_sale` and `hours_stock_status`, observed units, latent daily demand and stockout losses.
- `historical_orders.csv.gz` — synthetic historical order buckets.
- `historical_order_items.csv.gz` — SKU-day aggregated sales lines.
- `weather_daily.csv` — synthetic daily weather.
- `festival_calendar.csv` — synthetic holiday, festival and weekend flags.
- `stream_event_sample.jsonl` — sample source events.
- `quickcart_event_schema.json` — sample schema for the archive's example producer.
- `kafka_load_generator.py` — optional reference load generator.
- `dataset_manifest.json`, `data_quality_report.json` — provenance and quality evidence.

## Semantics and modelling caveats

1. All records are synthetic. Store coordinates are illustrative and not verified operating locations.
2. `hours_sale` is a 24-value vector of observed sales. Its sum reconciles with `sale_amount`.
3. `hours_stock_status` is a 24-value vector where 1 means out of stock and 0 means available.
4. `latent_demand_units` and `stockout_lost_units` are daily totals. They are not supplied as hourly ground-truth vectors.
5. Observed hourly sales are stockout-censored; they are not identical to unconstrained demand.
6. `historical_order_items.csv.gz` has one aggregated SKU-day sales line per positive store-SKU-day. It is not a reconstruction of distinct customer baskets and must not be used as if it were authentic checkout-level baskets.
7. The live simulator must generate fresh customer baskets, rider-location events and inventory movements.
8. The daily panel represents active store-SKU combinations; inactive assortment pairs remain in the capacity file.
9. The sample generator's topic names (`quickcart.orders`, `quickcart.inventory`, `quickcart.weather`) are illustrative. The application uses the canonical project topics in `docs/INTEGRATION_CONTRACTS.md`: `order_event`, `inventory_event`, `rider_location`, `order_status`, and `quickcart_alerts`.

## Use in QuickCart

- Ishan: bootstrap stores, SKU dimension, active assortment and opening inventory.
- Siddhi: use valid assortment dimensions to constrain fresh simulated order baskets; publish live events using the canonical project topic/schema contract.
- Rutik: build historical Silver/Gold analytics from daily/hourly data and the aggregate historical order-item table; preserve provenance.
- Ankita: train on hourly vectors; document that the four-hour observed-sales target is stockout-censored and that intraday labels are synthetic/replayed, not real observed future demand.
- Harsh: read API responses and WebSocket events rather than loading CSVs directly in the frontend.
- Kshitij: test row counts, vector length, daily/order-item reconciliation, event count reconciliation, stock invariants and synthetic-label provenance.

## Extract (PowerShell)

```powershell
Expand-Archive -Path .\data\source\quickcart_freshretailnet_reference_dataset.zip -DestinationPath .\data\raw\quickcart_freshretailnet_reference_dataset -Force
```

## Extract (Git Bash)

```bash
mkdir -p data/raw/quickcart_freshretailnet_reference_dataset
unzip -o data/source/quickcart_freshretailnet_reference_dataset.zip -d data/raw/quickcart_freshretailnet_reference_dataset
```
