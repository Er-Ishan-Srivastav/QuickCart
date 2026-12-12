# QuickCart implementation notes

## Dataset selection

The FreshRetailNet-50K-referenced synthetic dataset is the preferred reference source because it includes 24-element hourly sales and stock-status vectors, `latent_demand_units`, `stockout_lost_units`, and 40,000 store-SKU capacity rows. It is synthetic and its coordinates are illustrative. The archive is not committed in this implementation patch because it is a 37 MB source asset; extract it under `data/raw/quickcart_freshretailnet_reference_dataset/` locally. The original dark-store archive remains in the repository for backward compatibility but does not contain these hourly vectors.

## Event topic contract

The application uses the repository's canonical topics: `order_event`, `inventory_event`, `rider_location`, `order_status`, and `quickcart_alerts`. The dataset archive's example generator defaults to `quickcart.orders`, `quickcart.inventory`, and `quickcart.weather`; those names are not used by the running application.

## Data semantics

- `hours_sale` is a 24-element vector of observed sales. Its sum equals `sale_amount`.
- `hours_stock_status` is a 24-element vector where 1 means out of stock.
- `latent_demand_units` is synthetic demand before stockout censoring.
- `historical_order_items.csv.gz` contains aggregated store-SKU-day sales lines, not reconstructed customer baskets. The live simulator generates fresh baskets independently.
- Four-hour demand forecasts must state whether the target is observed sales or latent demand. The current baseline forecast targets observed hourly sales; using latent demand for lost-sales recovery is a separate model choice.

## Operational invariants

1. `available = on_hand - reserved`.
2. A multi-SKU reservation is all-or-nothing.
3. API/order service owns stock reservations; Spark is read-only for operational inventory.
4. Inventory and rider Kafka consumers apply events idempotently using `event_id`.
5. Reservation/release/consume transitions must be idempotent.
6. Store proximity uses Haversine straight-line distance; it is not a road-route ETA.

## Run the platform

See README for environment and commands. Run reference bootstrap before placing orders. Use `docker compose -f infra/docker-compose.yml --profile batch run --rm spark-batch` for batch output. Start simulator only with the demo profile after Kafka topics, API, and Redis bootstrap are ready.


## Streaming and live Gold notes

- `streaming/bronze_stream.py` retains Kafka events to Bronze Parquet.
- `streaming/quickcart_aggregations.py` maintains 5-minute store/order, order-status funnel, store-SKU sales and inventory-adjustment windows in Redis. Each Spark microbatch is applied through a Redis transaction with a `batch_id` marker to prevent retry double-counting.
- The operational consumer owns inventory mutations and emits `stock_out` alerts when available stock reaches zero. Spark never mutates the operational stock balance.
- `batch/build_live_gold.py` produces live order/revenue by store/hour, SLA adherence from delivered status events, and stock-out SKU rate from explicit stock-out alerts. The historical source does not include actual delivery-completion timestamps, so live SLA Gold is based on the simulator/application order lifecycle.

## Model validation snapshot

The following are local training/holdout results for this implementation snapshot; they are not real-world delivery/demand accuracy claims.

- ETA: 96,000 synthetic training rows and 24,000 synthetic test rows; MAE 0.9623 minutes, RMSE 1.2046 minutes, R² 0.9507. These metrics measure recovery of the simulator's synthetic label function only.
- Four-hour demand: 252,000 examples with a chronological date split through 2026-11-29. The model MAE is 0.3062 units versus 0.2586 for the recent-four-hour baseline; model R² is 0.09. The operational forecast therefore selects the baseline for restocking (ML blend weight 0.0) while retaining the model prediction as a separately inspectable field. This is a deliberate validation-based fallback, not evidence that the current ML model is better than the baseline.
- Demand target is the next four hours of observed hourly sales and is stockout-censored. It is not true latent demand. `latent_demand_units` is daily, so the source does not provide hourly latent-demand ground truth.
