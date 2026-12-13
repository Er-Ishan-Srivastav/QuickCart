# QuickCart event simulator (Siddhi)

This module creates synthetic live Kafka events using the local dataset as reference data. It is independently runnable and does not call the order service, Redis, batch ETL, ML model or frontend.

## Data used

Read locally from data/raw/dark_store_custom_dataset/:

- dark_stores.csv: eligible store IDs and illustrative coordinates.
- sku_catalogue.csv: SKU IDs and unit prices when supplied.
- store_sku_capacity.csv: eligible store-SKU assortment pairs.

The simulator deliberately does not upload or commit source CSV files. The daily demand panel, historical orders, weather and festival flags are not required for the first live-event slice.

## Synthetic assumptions

- Customer IDs and customer coordinates are generated; the source has no customer-location history.
- Rider IDs and GPS telemetry are generated; the source has no rider master or GPS history.
- Customer points are small random offsets around illustrative store coordinates. Those coordinates are not verified premises.
- Each generated basket uses SKUs in the selected store's declared assortment.
- Each order produces one order_placed event and one inventory_event with reason sale for each line. A reservation is not emitted as a second physical stock deduction.
- The order payload follows the shared contract and therefore does not add store_id. The paired simulated sale movement includes the selected store. Ishan's service remains responsible for actual store selection and operational inventory.
- events-per-second means order batches per second. Each batch also produces one inventory record per basket line and a rider update every configured number of orders.

## Install

Run from the repository root:

~~~bash
python -m venv .venv
source .venv/Scripts/activate
python -m pip install -r simulator/requirements.txt
python -m pip install -e ./simulator
~~~

On Windows PowerShell, use .venv\Scripts\Activate.ps1 instead of the Git Bash activation command.

## Run

Start the local Kafka broker using streaming/dev/docker-compose.yml first. Then:

~~~bash
python -m quickcart_simulator.run --data-dir data/raw/dark_store_custom_dataset --brokers localhost:9094 --events-per-second 2 --duration-seconds 60
~~~

The simulator creates missing input topics with three partitions and replication factor one for local development. Existing topics with fewer than three partitions cause a clear error.

Use --seed for repeatable selection of stores, SKUs and quantities. Event IDs remain unique across runs.

See sample_events/ for representative payloads. The authoritative contract is docs/INTEGRATION_CONTRACTS.md.
