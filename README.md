# QuickCart — Team 5

Real-time grocery delivery prototype for the C-DAC PGCP-BDA Big Data Hackathon.

## Current implementation

This branch contains a working first implementation slice for:

- Redis reference-data bootstrap and inventory state.
- Haversine nearest eligible store selection.
- Atomic whole-basket inventory reservation using Redis Lua.
- Order status lifecycle and Redis outbox for Kafka publication.
- FastAPI endpoints and WebSocket event push.
- Kafka operational consumers for inventory and rider telemetry.
- Fresh customer-basket and rider event simulator.
- Spark Structured Streaming Bronze Parquet ingestion.
- PySpark batch Silver/Gold outputs.
- Synthetic ETA regression model and four-hour hourly-vector demand model.
- React customer checkout and store-operations dashboard.

### Model evidence and limitations

- ETA MAE is approximately 0.96 minutes on a held-out synthetic simulator-label set. This is not measured delivery accuracy.
- The current four-hour demand model has held-out MAE 0.306 units versus 0.259 for the recent-four-hour baseline. The operational restock output therefore selects the baseline (ML blend weight 0) and exposes the model prediction separately. The current demand model is not yet better than the baseline.
- Demand labels are the next four hours of observed, stockout-censored sales, not true latent demand.

The 5,000 events/sec, p95 latency and failure-recovery targets are NOT claimed as met until measured in the target environment.

## Dataset

Preferred source: `quickcart_freshretailnet_reference_dataset.zip` (user-provided, synthetic, FreshRetailNet schema-referenced). Extract to:

`data/raw/quickcart_freshretailnet_reference_dataset/`

Required files include `dark_stores.csv`, `sku_catalogue.csv`, `store_sku_capacity.csv`, `historical_store_sku_daily.csv.gz`, `historical_order_items.csv.gz`, `weather_daily.csv`, and `festival_calendar.csv`.

The new archive is intentionally not committed in this code patch because it is a 37 MB source asset. The repository's earlier `dark_store_custom_dataset.zip` is not a drop-in replacement for hourly forecast training; it lacks hourly vectors. See [implementation notes](docs/IMPLEMENTATION_NOTES.md).

## Local setup (recommended: Docker Compose)

1. Install Docker Desktop with WSL2 integration and Docker Compose v2.
2. Extract the preferred FreshRetailNet-referenced archive into:
   `data/raw/quickcart_freshretailnet_reference_dataset/`
3. Create a local `.env` from `.env.example` (the defaults target host-side commands):

   ```bash
   cp .env.example .env
   ```

   PowerShell: `Copy-Item .env.example .env`

4. Start Redis, the three Kafka brokers, topic initialization, API and operational workers:

   ```bash
   docker compose -f infra/docker-compose.yml up -d --build
   ```

5. Bootstrap reference stores, catalogue, assortments, reverse SKU-to-store availability index and opening inventory (run once on a fresh Redis volume). If you previously bootstrapped an older build, stop the simulator, complete/cancel all active orders, then use `--reset` to rebuild the new indexes:

   ```bash
   docker compose -f infra/docker-compose.yml --profile init run --rm bootstrap
   # For an existing Redis dataset from an older QuickCart build only:
   # docker compose -f infra/docker-compose.yml --profile init run --rm bootstrap python -m services.bootstrap --reset
   ```

6. Start Spark streaming, the simulator and UI in separate terminals/commands:

   ```bash
   docker compose -f infra/docker-compose.yml --profile streaming up -d --build spark-stream spark-aggregations
   docker compose -f infra/docker-compose.yml --profile ui up -d --build frontend
   docker compose -f infra/docker-compose.yml --profile demo up -d --build simulator
   ```

   The customer/ops UI is at `http://localhost:5173`; API docs are at `http://localhost:8000/docs`. The customer catalogue includes stock availability across active stores, while store operations shows stock coverage, low-stock alerts and live SLA countdowns. The streaming profile starts both Bronze ingestion and five-minute Redis aggregation jobs.

7. Run historical batch ETL and demand forecasting when desired:

   ```bash
   docker compose -f infra/docker-compose.yml --profile batch run --rm spark-batch
   python -m ml.train_eta
   python -m ml.train_demand
   python -m ml.write_forecasts
   ```

   For the Python commands, create and activate a virtual environment first and run `pip install -r requirements.txt`.

8. Check service state and health:

   ```bash
   docker compose -f infra/docker-compose.yml ps
   curl http://localhost:8000/health
   ```

   Use `docker compose -f infra/docker-compose.yml down` to stop services. Add `-v` only when you deliberately want to delete Redis/Kafka persistent volumes.

### Useful Make targets

`make up`, `make bootstrap`, `make stream`, `make simulator`, `make ui`, `make batch`, `make train`, `make test`, `make down`. Run `make help` to see the commands.

### Local Python mode

If not using containers for Python services, start Redis and Kafka with Docker Compose, then create a Python 3.11 virtual environment and install `requirements.txt`. The host-side `.env.example` endpoints (`localhost:6379` and Kafka ports 19092/29092/39092) are intended for this mode. Spark streaming still requires Java 17, PySpark 3.5.3 and the Spark-Kafka connector.

## Docker Compose notes

The Compose file defines three Kafka KRaft brokers with replication factor 3 and minimum in-sync replicas 2, plus Redis. Broker health checks gate topic initialization and consumers. Confirm that all three brokers are healthy before performing a broker-kill resilience test. The preferred dataset archive is a user-provided source asset and is deliberately not committed in this code update; the extracted dataset folder is mounted into the containers.


## API

- `GET /health`
- `GET /api/v1/stores`
- `GET /api/v1/products?q=apple`
- `GET /api/v1/stores/{store_id}/inventory`
- `POST /api/v1/orders`
- `GET /api/v1/orders/{order_id}`
- `PATCH /api/v1/orders/{order_id}/status`
- `GET /api/v1/ops/overview`
- `GET /api/v1/ops/restock`
- `GET /api/v1/ops/streaming`
- `WS /ws/v1/quickcart`

Example order:

```json
{
  "customer_lat": 19.076,
  "customer_lon": 72.877,
  "items": [{"sku_id":"SKU0001","quantity":2}],
  "cart_value": 63.78
}
```

## Important limitation

This is a first integrated implementation, not yet a validated production/hackathon-scale system. The following still require runtime verification in Docker: Kafka KRaft cluster startup, Spark connector execution, failure recovery, end-to-end p95 instrumentation, the 5k/sec sustained test, and the frontend production build. Redis/Kafka/Spark/Docker are not installed in the authoring runtime, so passing Python unit tests alone does not establish end-to-end performance. Do not claim any target is achieved until a measured run is recorded.
## Saarthi live telemetry and acceptance runs

QuickCart includes an opt-in Saarthi beacon. It sends the grader's `hack_beacon` payload every 10 seconds from a separate Compose service. The beacon reads measured counters and histograms; it never substitutes target values or marks a check passed locally.

1. In the Saarthi interface, create a beacon key and copy it immediately.
2. Put the generated key and the grader publishable `apikey` into the local `.env` as `SAARTHI_BEACON_KEY` and `SAARTHI_API_KEY`. Never commit either value. Keep `SAARTHI_HACK=1` and `SAARTHI_TEAM=5`.
3. Start the normal QuickCart core services, Spark streaming, UI and batch outputs. Run `make batch` after Bronze data exists to populate actual Gold row and data-quality counters.
4. Start telemetry with `make beacon`. Inspect beacon state at `GET /api/v1/ops/saarthi` or with `docker compose -f infra/docker-compose.yml --profile grading logs -f saarthi-beacon`.

### Beacon metric definitions

- `sim_eps`: rate of simulator records acknowledged by Kafka (API-mode accepted orders are counted as simulator-generated events; their Kafka ACK is counted separately in `produced_total`).
- `kafka_eps`: broker-acknowledged event rate across the outbox publisher and simulator producers.
- `partitions`: minimum actual partition count across the five required topics.
- `stream_eps`: rate of valid, deduplicated events handled by the Spark aggregation microbatches and written to the Redis hot store.
- `lag`: operational Kafka consumer-group lag reported by the consumer.
- `hot_writes_ps`: Redis mutating command invocations/sec from INFO commandstats; each Lua EVAL/EVALSHA is counted as one command invocation.
- `ai_scored_ps` and `ai_p95_ms`: successful order ETA scoring count rate and nearest-rank P95 from the API's rolling latency sample.
- `e2e_p95_ms`: rolling P95 of Spark microbatch event-time-to-Redis-write latency estimates. This is based on event timestamps and batch observations, not browser display latency.
- `ws_clients`: active WebSocket clients tracked in Redis with expiry.
- `gold_rows` and `dq_checks`: persisted Gold output row totals and passed data-quality checks from the historical/live batch jobs.
- `produced_total` and `processed_total`: cumulative broker-acknowledged produced records and Spark Bronze records written.

### Event simulator modes

- `api`: exercises order orchestration, inventory reservation, and ETA scoring.
- `kafka`: publishes canonical `order_event`, `inventory_event`, and `rider_location` messages directly for stream-throughput acceptance. It supports late events (default 2%, up to 10 minutes), duplicate sends (default 1%), and harmless measurement-noise fields (default 2%). Late events are kept within the configured 15-minute Spark watermark by default.

Run the stages only after Redis, Kafka, Spark streaming and the beacon are up:

```bash
make sim100
make sim1000
# Run only after checking machine capacity; this is a 10-minute load test.
make sim5000
```

The 100 EPS, 1,000 EPS, and 5,000 EPS commands are load tests, not pre-filled success claims. A stage is achieved only when the beacon reports sustained measured rates and the relevant latency, lag, and recovery criteria pass. The 5,000 EPS test can saturate local Docker resources; monitor broker, Spark and Redis health. Run broker/worker failure injection separately and verify produced event IDs against processed/hot-store records before claiming no-loss recovery.


### Scheduled ETL, dedicated frontend views, and fault recovery

The scheduled Gold ETL service runs historical and live Gold jobs at startup and
then at the configured cadence. Start it with:

~~~bash
make schedule
~~~

Set BATCH_INTERVAL_SECONDS in .env to change the interval (default 86400 seconds).
The single React frontend exposes dedicated customer and operations views at
http://localhost:5173/customer and http://localhost:5173/ops; the root route
retains the combined overview. WebSocket events refresh order/inventory state
and rider positions, with a slower 60-second polling fallback.

The recovery acceptance script can be run with:

~~~bash
make recovery
~~~

See docs/SAARTHI_LIVE_CHECKS.md for exact metric provenance, beacon setup,
staged throughput runs, and the limits on what each acceptance test proves.
The API exposes the most recent beacon state at GET /api/v1/ops/saarthi.
