# QuickCart Structured Streaming (Siddhi)

This module independently consumes the three Siddhi-owned Kafka input topics and writes local Parquet outputs. It does not write Redis or change Ishan's operational inventory/order state.

## Local Kafka broker

The Compose file starts a single-node KRaft Kafka broker for development. It exposes localhost:9092 to tools running on Windows.

From the repository root:

~~~bash
docker compose -f streaming/dev/docker-compose.yml up -d
~~~

Wait until the broker is ready before starting the producer. The local broker is intentionally single-node with replication factor one. Three partitions per topic improve parallelism but do not provide broker redundancy or high availability.

## Install Spark dependencies

Use Java 17 and Python 3.10 or 3.11 for this local Spark 3.5.1 setup.

~~~bash
python -m pip install -r streaming/requirements.txt
~~~

The Kafka connector package is supplied to Spark at submit time.

## Run the stream job

From the repository root, start the job in one terminal:

~~~bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 streaming/jobs/quickcart_stream.py --brokers localhost:9092 --output-dir streaming/output
~~~

The job subscribes to order_event, inventory_event and rider_location. It starts from earliest offsets when no checkpoint exists. Keep this terminal running.

## Publish events

Open a second terminal, activate the same virtual environment, and run:

~~~bash
source .venv/Scripts/activate
python -m pip install -r simulator/requirements.txt
python -m pip install -e ./simulator
python -m quickcart_simulator.run --data-dir data/raw/dark_store_custom_dataset --brokers localhost:9092 --events-per-second 2 --duration-seconds 60
~~~

The simulator creates missing topics with at least three partitions before publishing. It uses the store, SKU and assortment reference files locally.

## Output layout

The job writes local Parquet datasets under streaming/output/:

| Output | Meaning |
|---|---|
| events/ | Parsed, valid, event-time stamped and deduplicated events |
| malformed/ | Raw records that fail JSON or required-field validation |
| orders_5m/ | Five-minute order count, gross order value and item-line count |
| sku_velocity_5m/ | Five-minute sale units by store and SKU |
| rider_status_5m/ | Five-minute rider status/location summaries |

Each streaming query has its own checkpoint under streaming/output/.checkpoints/. Do not delete checkpoints while a run is active. To deliberately replay from earliest offsets, stop the job and remove its checkpoint directory and output directory first.

## Stop

Stop Spark with Ctrl+C, then:

~~~bash
docker compose -f streaming/dev/docker-compose.yml down
~~~

Add -v only when you intentionally want to delete the local Kafka volume and all broker data.

## Limitations and integration handoff

- The simulator creates synthetic customers and rider GPS points; these are not observed histories.
- Store coordinates are illustrative, not verified premises.
- The order event follows the shared schema and does not add store_id. Ishan's order service remains responsible for real store selection.
- This first local Spark slice writes Parquet only. It does not mutate Redis. A Redis adapter can be added after Ishan confirms the agreed streaming metric write contract.
- Five-minute order metrics are global because the shared order payload has no store_id. Store/SKU velocity metrics use store_id and sku_id from inventory events.
- The local one-broker Compose stack is for development, not the official scale and resilience checkpoint.
