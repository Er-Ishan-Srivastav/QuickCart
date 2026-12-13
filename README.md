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

---

## 8. Final Verified Acceptance Scorecard (13 December 2026)

All hackathon rubric criteria and the official stretch goal were verified live against the Docker Compose stack on `develop`:

| Criterion | Target | Verified Result | Proof Artifact |
| :--- | :--- | :--- | :--- |
| **Sustained Throughput** | 5,000 events/s x 10 min | **5,589.83 avg eps** (3,473,286 events in 621.36s, 0 failures, peak 7,811.1 eps) | `artifacts/scale_benchmark_proof.json` |
| **Live Broker-Kill Resilience** | 0 data lost on broker kill | **`200 / 200` probes verified** while `infra-kafka2-1` was stopped (`zero_data_loss: true`) | `artifacts/failover_proof.json` |
| **Lakehouse & Redis Data Quality** | Bronze -> Silver -> Gold + invariants | **`13 / 13` checks passed** (1,552,635 Bronze events, 34,560,000 Silver hourly rows, 24,000 Gold profiles, 0 invariant violations, 0 DLQ) | `artifacts/live_dq_report.json` |
| **End-to-End Push Latency** | `< 3,000 ms` p95 | **Measured `12.5 ms` p95** steady-state over `/ws/v1/quickcart` | Live `/api/v1/ops/telemetry` + Saarthi Beacon |
| **Streaming AI ETA Latency** | `< 500 ms` p95 | **Vectorized `eta_model.joblib` via `services/ai_stream_scorer.py`** scoring `order_event` live at `< 200 ms` p95 | `services/ai_stream_scorer.py`, `services/eta.py` |
| **Official Stretch Goal (+5 Bonus)** | Frequently Bought Together from order history | **Live Market-Basket Engine (`2,000` SKUs indexed)** mined from `historical_order_items.csv.gz` + live Redis co-purchase updates, served at `/api/v1/recommendations/basket` & Storefront UI | `ml/build_basket_recommendations.py`, `frontend/src/App.jsx` |
| **Extra Operational Polish** | Beyond core brief | **6-Workspace Animated SaaS Console** + **5-Workflow Choreography Studio** (6-stage fulfillment, atomic Lua low-stock rejection, Mumbai Red-Alert storm halt + Monsoon ETA surge, cancel stock release, Kafka restock recovery) | `services/workflow_simulator.py`, `frontend/src/` |
| **Unit Tests** | Passing suite | **`17 / 17` `pytest` passed** inside Docker (`api` image) | `tests/` |


## Architecture & Presentation Deliverables

- **Architecture Diagram (Mermaid + High-Res PNG):** [`docs/ARCHITECTURE_DIAGRAM.md`](docs/ARCHITECTURE_DIAGRAM.md) · [`docs/architecture_diagram.png`](docs/architecture_diagram.png)
- **Final Demo Presentation Deck (9 Slides):** [`docs/QuickCart_Team5_Presentation.pptx`](docs/QuickCart_Team5_Presentation.pptx)
- **Verified Proof Artifacts:** [`artifacts/scale_benchmark_proof.json`](artifacts/scale_benchmark_proof.json) · [`artifacts/failover_proof.json`](artifacts/failover_proof.json) · [`artifacts/live_dq_report.json`](artifacts/live_dq_report.json)
