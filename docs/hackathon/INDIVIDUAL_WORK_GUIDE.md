# QuickCart Team 5 — Individual Work & Integration Guide

**Project:** QuickCart — 10-minute grocery delivery  
**Team:** 5  
**Team lead:** Ishan Srivastav  
**Purpose:** Tell every member what to build, how to approach it, where to put it, what to hand off, and how the work is integrated.

This guide follows the agreed ownership:

| Member | Role | Branch |
|---|---|---|
| Ishan Srivastav | Team Lead / Platform & Order Orchestration | `feature/ishan-platform-order` |
| Siddhi Sandip Patil | Data Engineer — Streaming | `feature/siddhi-streaming` |
| Rutik Bhupal Dhere | Data Engineer — Batch | `feature/rutik-batch-etl` |
| Ankita Rajendra Hiwale | ML Engineer | `feature/ankita-ml` |
| Harshavardhan Tarachand Dhole (Harsh) | Full-stack Developer | `feature/harsh-fullstack` |
| Kshitij Dhiraj Jaiswal | QA & Reliability Engineer | `feature/kshitij-qa` |

> **Important:** Paths below are the agreed target locations inside the repository. Create the files in your own feature branch. Keep business logic in the module owner’s area; do not duplicate another member’s implementation.

---

## 1. Start here — every member

### 1.1 Open the project

Open the repository root (`QuickCart-Team5`) in VS Code. Do not open only an individual subfolder. The root contains shared documentation, configuration and module boundaries.

Read these files before coding:

1. `README.md` — project objective and repository map.
2. `docs/OWNERSHIP.md` — who owns each component.
3. `docs/INTEGRATION_CONTRACTS.md` — event, Redis, API, ML and Parquet interfaces.
4. `docs/GIT_WORKFLOW.md` — branch and pull-request rules.
5. `docs/DATASET_HANDOFF.md` — source data and known data-quality issues.

### 1.2 Clone and enter your assigned branch

```bash
git clone https://github.com/<OWNER>/QuickCart-Team5.git
cd QuickCart-Team5
git fetch origin
```

Use the branch assigned in the team table. Example for Siddhi:

```bash
git switch --track origin/feature/siddhi-streaming
```

Set your Git identity once:

```bash
git config user.name "Your Full Name"
git config user.email "your-github-email"
```

Confirm the branch before editing:

```bash
git status --short --branch
```

### 1.3 Standard work cycle

```bash
# Before starting a new work slice
git fetch origin
git rebase origin/develop

# After implementing a small, runnable slice
git add <your-owned-paths>
git diff --cached
git commit -m "feat(scope): describe the change"
git push -u origin HEAD
```

Open a Pull Request with **base = `develop`** and **compare = your feature branch**. The component owner explains the implementation; Kshitij checks relevant tests; Ishan coordinates shared-contract review and merges. Do not push directly to `develop` or `main`.

### 1.4 Repository map — where work belongs

```text
QuickCart-Team5/
├── api/                  # Harsh: FastAPI request/response schemas and routes
├── frontend/             # Harsh: customer app and store-ops dashboard
├── services/             # Ishan: order, store-selection and inventory services
├── simulator/             # Siddhi: order, inventory and rider event generators
├── streaming/             # Siddhi: Kafka topics/consumers and Spark streaming
├── batch/                 # Rutik: source validation and Bronze/Silver/Gold ETL
├── ml/                    # Ankita: ETA and demand forecasting code
├── artifacts/models/      # Ankita: small model artifacts needed to run the demo
├── tests/                 # Kshitij: unit, integration, performance and resilience tests
├── infra/                 # Ishan: Docker Compose and platform configuration
├── scripts/               # Shared run/bootstrap/test helper scripts (coordinate first)
├── data/source/           # Versioned compressed source dataset
├── data/raw/              # Extracted CSVs locally; do not commit
├── data/processed/        # Cleaned local data; do not commit generated bulk data
├── data/lake/             # Bronze/Silver/Gold Parquet locally; do not commit
└── docs/                  # Shared contracts, handoffs and architecture documentation
```

### 1.5 Rules that prevent integration conflicts

- The common event envelope and field names are governed by `docs/INTEGRATION_CONTRACTS.md`.
- Ishan owns transactional Redis inventory and order state. Other modules must not directly decrement or reserve inventory.
- Siddhi owns event production and streaming-derived metrics. Spark must not independently mutate operational stock.
- Rutik owns the Parquet lake and Gold analytical tables.
- Ankita owns model training, inference interfaces and forecast outputs.
- Harsh owns the HTTP/WebSocket gateway and UI; the browser must not connect directly to Redis or Kafka.
- Kshitij owns test coverage and reliability evidence, not the implementation of other people’s production modules.
- Shared files such as `docs/INTEGRATION_CONTRACTS.md`, dependency manifests, `.env.example` and `infra/*` require coordination with Ishan before changes.
- Never commit `.env`, credentials, extracted CSVs, generated Parquet, local databases, caches or large temporary load-test files.

---

## 2. Ishan Srivastav — Team Lead / Platform & Order Orchestration

**Branch:** `feature/ishan-platform-order`  
**Primary folders:** `services/`, `infra/`, selected `scripts/`, `docs/`  
**Mission:** Make a customer's basket route to the nearest store that can fulfil every line, reserve the whole basket safely, and expose a stable operational service for Harsh’s API.

### What you own

- Overall architecture, shared contracts and integration coordination.
- Docker Compose/platform configuration and environment settings.
- Loading store, SKU and eligible store-SKU reference data.
- Redis operational state for stores, inventory and orders.
- Store selection and order orchestration.
- Atomic all-or-nothing basket reservation and reservation release.
- Order lifecycle transitions and publication of `order_status` events.
- Service interfaces consumed by Harsh and integrated with Ankita’s ETA inference.

### Where to create files

| Target path | Responsibility |
|---|---|
| `infra/docker-compose.yml` | Local services and network configuration; coordinate service additions with the team |
| `services/redis_state.py` | Redis connection and operational-state access |
| `services/reference_data.py` | Load stores, catalogue and active store-SKU assortment |
| `services/inventory_service.py` | On-hand, reserved and available quantities; atomic reservation/release |
| `services/store_selector.py` | Candidate stores, proximity ordering and full-basket eligibility |
| `services/order_orchestrator.py` | Order validation, store selection, reservation, ETA call and status transitions |
| `services/rider_state.py` | Operational rider availability/location projection from the agreed rider feed |
| `scripts/bootstrap_reference_data.py` | Initialise Redis from validated reference data |

### How to do it

1. Read `docs/INTEGRATION_CONTRACTS.md` and freeze the event and Redis fields with Siddhi and Harsh before implementation.
2. Use `dark_stores.csv`, `sku_catalogue.csv` and `store_sku_capacity.csv` to initialise reference state. Only active store-SKU combinations are eligible for live fulfilment.
3. Define inventory as `available = on_hand - reserved`. Keep `on_hand`, `reserved` and `capacity` separately.
4. Implement atomic basket reservation: every requested SKU is checked and reserved as one logical operation. If any line fails, reserve none.
5. Make reservation idempotent. Replayed order IDs or event IDs must not reserve stock twice. Cancellation releases a reservation only once.
6. Find stores by proximity, then verify that each candidate has every requested SKU in sufficient available quantity. Continue to the next candidate when it does not.
7. Call Ankita’s agreed ETA inference interface; do not import training scripts or load the model separately for every order.
8. Publish status transitions using the agreed `order_status` contract. Harsh’s API should call your service rather than reimplement the routing rules.
9. Add configuration and health checks to the Compose stack. Ensure a fresh clone can start the platform using documented commands.

### Inputs and outputs

**Inputs:** customer basket and coordinates; store master; SKU catalogue; eligible assortment/capacity; live inventory; rider location/availability; ETA inference response.  
**Outputs:** selected store or clear failure reason; inventory reservation result; order state; predicted minutes; status events; read operations for API/UI.

### Handoffs

- To Harsh: callable order-service interface, request/response fields, error conditions and inventory read methods.
- To Siddhi: agreed topics/keys and the rule that operational stock is not mutated by Spark analytics.
- To Kshitij: a testable reservation API and deterministic fixtures for stock and store selection.
- To Ankita: exact ETA feature payload and the inference call contract.

### Acceptance tests

- A basket with all items available at the nearest store selects that store.
- If one item is missing, that store is skipped and the next eligible store is checked.
- A SKU absent from a store’s active assortment is never fulfilled there.
- Two concurrent orders competing for the final unit cannot both reserve it.
- Replaying the same order does not decrement stock twice.
- Cancelling an order releases the reservation exactly once.
- If no store can fulfil the complete basket, the service returns a clear unavailable response.

### First PR should contain

A runnable Redis state adapter, reference-data bootstrap skeleton, documented service signatures and a small unit-testable store/inventory interface. Do not wait until the full order lifecycle is complete.

---

## 3. Siddhi Sandip Patil — Data Engineer, Streaming

**Branch:** `feature/siddhi-streaming`  
**Primary folders:** `simulator/`, `streaming/`  
**Mission:** Produce realistic order, inventory and rider events into Kafka, then process them with Spark Structured Streaming into live operational analytics.

### What you own

- Python event generators for orders, inventory movements and rider locations.
- Kafka topic creation/configuration, partition keys and producer behaviour.
- Common event envelope and payload validation at the producer boundary.
- Spark Structured Streaming ingestion and transformations.
- Five-minute order-funnel and store/SKU velocity windows.
- Streaming-derived Redis metrics under the `stream:*` namespace.
- Stream health and processing-rate metrics.

### Where to create files

| Target path | Responsibility |
|---|---|
| `simulator/event_factory.py` | Common event envelope and deterministic IDs/timestamps |
| `simulator/generate_orders.py` | Valid baskets, customer coordinates and order events |
| `simulator/generate_inventory.py` | Restock, sale, damage and return movements |
| `simulator/generate_riders.py` | Rider master/location/status events |
| `simulator/run.py` | Start/stop controls, rate controls and scenario selection |
| `streaming/topic_admin.py` | Create topics with at least three partitions |
| `streaming/kafka_producer.py` | Reusable producer configuration and publishing |
| `streaming/spark_job.py` | Structured Streaming entry point |
| `streaming/transformations.py` | Validation, deduplication and windowed aggregations |
| `streaming/redis_metrics_sink.py` | Write streaming metrics to agreed `stream:*` keys only |

### How to do it

1. Read the common event envelope and payload examples in `docs/INTEGRATION_CONTRACTS.md`. Do not rename fields independently.
2. Load the reference stores and eligible store-SKU assortment so the live simulator does not generate impossible store-SKU baskets.
3. Generate orders with realistic basket size, quantity, customer coordinates and timestamps. Keep the seed and event rate configurable.
4. Generate inventory events as separate movements. Define whether a reservation is an inventory state transition or only an order state; do not accidentally count reservation and sale as two physical deductions.
5. Generate rider locations with stable rider IDs, coordinates, speed and availability status. Use a controlled route or movement pattern rather than random teleportation.
6. Create `order_event`, `inventory_event` and `rider_location` with at least three partitions. Use stable keys: `order_id`, `store_id:sku_id` and `rider_id` respectively.
7. Include `event_id`, `event_time`, `schema_version`, `producer`, `entity_id` and `payload` in every message.
8. Implement Spark parsing, schema validation, deduplication and event-time windows. Use watermarks where late events can arrive.
9. Write streaming aggregates under the agreed `stream:*` Redis keys. Do not write to Ishan’s `inv:*` or `order:*` operational keys.
10. Keep raw input available for Rutik’s Bronze layer and communicate the exact topic/Parquet source and event-time semantics.

### Inputs and outputs

**Inputs:** validated store/SKU reference data; agreed schema; rate/seed/scenario configuration.  
**Outputs:** Kafka topics and sample events; Spark window metrics; store order funnel; store-SKU sales velocity; throughput and lag evidence.

### Handoffs

- To Ishan: event payloads, sample messages, topic names, keys and rider feed semantics.
- To Rutik: stable event source/format, event-time fields and raw retention location.
- To Harsh: streaming metric names and definitions for live dashboard tiles.
- To Kshitij: repeatable simulator command, configurable event rate and a deterministic low-volume fixture mode.

### Acceptance tests

- All three input topics exist with at least three partitions.
- Producer messages validate against the agreed envelope.
- Event keys distribute consistently and preserve per-entity ordering within a partition.
- Simulator rate can be changed without source edits.
- Spark consumes all required streams and produces the expected five-minute aggregates.
- Duplicate and late-event behaviour is documented and tested.
- Streaming metrics do not mutate operational inventory/order keys.

### First PR should contain

Topic setup, common event envelope, one valid sample message per stream and a minimal producer/consumer smoke test. Add the full scenario generator and Spark windows in subsequent small PRs.

---

## 4. Rutik Bhupal Dhere — Data Engineer, Batch

**Branch:** `feature/rutik-batch-etl`  
**Primary folder:** `batch/`  
**Local data folders:** `data/raw/`, `data/processed/`, `data/lake/`  
**Mission:** Validate the supplied historical dataset and build reproducible Bronze → Silver → Gold Parquet processing for QuickCart analytics.

### What you own

- Source profiling and data-quality checks.
- Store-SKU assortment exception handling.
- Historical data cleaning and standardisation.
- Bronze raw event retention, Silver curated data and Gold aggregates.
- Parquet partitioning and reproducible batch execution.
- Required Gold outputs: orders/revenue by store and hour, stock-out rate and SLA adherence.

### Where to create files

| Target path | Responsibility |
|---|---|
| `batch/profile_source.py` | File sizes, columns, nulls, duplicate keys and row counts |
| `batch/validate_source.py` | Referential, order-total and demand reconciliation checks |
| `batch/build_exceptions.py` | Explicit invalid store-SKU and taxonomy exception outputs |
| `batch/bronze_ingest.py` | Raw source/event ingestion into Bronze Parquet |
| `batch/silver_transform.py` | Clean, typed, deduplicated and enriched datasets |
| `batch/gold_aggregates.py` | Business-level store/hour and SLA metrics |
| `batch/run_pipeline.py` | Reproducible pipeline entry point |
| `batch/schemas.py` | Documented column/type definitions |

### How to do it

1. Extract the archive locally from `data/source/dark_store_custom_dataset.zip` into `data/raw/`. Do not commit extracted CSVs.
2. Profile every CSV and record row counts, types, nulls, unique keys and date coverage.
3. Validate orders and order items: unique order IDs, valid references, line counts and cart-value reconciliation.
4. Reconcile `daily_store_sku_demand.csv` against transaction-item aggregates by date/store/SKU.
5. Treat store-SKU assortment conflicts as explicit quality exceptions. Do not silently discard or rewrite history. The provided capacity table declares 600 active SKUs per store, but historical order items contain many combinations outside that assortment.
6. Keep the source order timestamp limitation visible: timestamps are daily/midnight values, not genuine intraday order times. Do not derive hourly ground truth from those timestamps.
7. Write Bronze data in a replayable layout. Keep source payloads and ingestion metadata where available.
8. Build Silver data with consistent identifiers, timestamps, numeric types and exception flags. Clean category mappings only where the correction is defensible and documented.
9. Build Gold tables for orders and revenue by store/hour, stock-out rate and SLA adherence. For live simulator events, use actual event timestamps. Historical synthetic hourly allocation must be labelled as derived/synthetic, not observed.
10. Publish the Gold table schema and refresh cadence before Harsh builds dashboard charts against it.

### Suggested lake layout

```text
data/lake/bronze/<source-or-topic>/event_date=YYYY-MM-DD/
data/lake/silver/<entity>/event_date=YYYY-MM-DD/
data/lake/gold/orders_by_store_hour/
data/lake/gold/revenue_by_store_hour/
data/lake/gold/stockout_rate_by_store_day/
data/lake/gold/sla_adherence_by_store_day/
```

### Inputs and outputs

**Inputs:** source ZIP/CSVs; Kafka raw events or retained event files; Siddhi’s event-time definitions.  
**Outputs:** validation report; quality exceptions; Bronze/Silver/Gold Parquet; Gold schema and aggregate definitions.

### Handoffs

- To Ankita: clean historical daily demand, weather and festival features, including provenance/limitations.
- To Harsh: Gold table paths, column names, aggregate definitions and refresh cadence.
- To Kshitij: deterministic validation commands and expected reconciliation counts.
- To Ishan: reliable cleaned store/SKU/assortment reference inputs if bootstrap needs them.

### Acceptance tests

- All source files are discoverable and load with expected schemas.
- Invalid references and store-SKU exceptions are flagged and counted.
- Order header/item totals and daily-demand reconciliation are checked.
- Bronze can be rebuilt from source; Silver and Gold can be rerun.
- Required Gold tables are non-empty and their metrics reconcile to source/live events.
- Historical synthetic hourly data is clearly distinguished from observed hourly events.

### First PR should contain

A source profiling/validation command and a compact data-quality report. Follow with Bronze ingestion, then Silver and Gold; do not build all stages in one unreviewable commit.

---

## 5. Ankita Rajendra Hiwale — ML Engineer

**Branch:** `feature/ankita-ml`  
**Primary folder:** `ml/`  
**Model output folder:** `artifacts/models/`  
**Mission:** Deliver the two required AI components: order-level delivery-time prediction and store-SKU demand forecast for the next four hours, with actionable replenishment quantities.

### What you own

- ETA synthetic label generation and feature engineering.
- ETA training, evaluation, serialization and inference interface.
- Four-hour store-SKU demand feature construction and forecasting.
- Model metrics and inference latency measurement.
- Restock quantity calculations based on forecast and available stock.
- Documentation of synthetic assumptions and model limitations.

### Where to create files

| Target path | Responsibility |
|---|---|
| `ml/eta/prepare_training.py` | Build synthetic labelled delivery examples |
| `ml/eta/train.py` | Train and evaluate delivery-time regression |
| `ml/eta/inference.py` | Load-once model and callable prediction interface |
| `ml/demand/prepare_features.py` | Build store-SKU demand features |
| `ml/demand/train.py` | Train and compare demand baseline/model |
| `ml/demand/forecast.py` | Generate next-four-hour predictions |
| `ml/demand/restock.py` | Convert forecast and stock into reorder quantity |
| `ml/README.md` | Feature definitions, label provenance, metrics and run commands |
| `artifacts/models/` | Small model artifacts required to run the demo |

### How to do it

1. Start with the available history: daily store-SKU demand, weather and festival flags. Coordinate with Rutik on the cleaned feature tables and their column names.
2. For ETA, create synthetic labelled examples during the hackathon using the same operational assumptions as the simulator: store/customer distance, order item count, store queue, time/weather and rider availability/distance where available.
3. Do not claim that the supplied history contains actual delivery durations; it does not include delivery-completion labels. Clearly mark synthetic ETA labels as synthetic.
4. Split training and validation data. Train a simple baseline first, then a compact regression model such as Random Forest or gradient boosting if time and environment permit.
5. Report MAE and RMSE on held-out examples. Compare the model against a simple baseline; do not assume a complex model is better.
6. Expose a stable inference function that accepts the agreed feature object and returns `predicted_delivery_minutes`, `model_version` and `scoring_latency_ms`.
7. Load the model once when the serving process starts. Do not retrain or reload it per order. Include a deterministic fallback ETA when scoring fails.
8. For demand forecasting, the source history is daily, not genuinely hourly. Create and document an intraday allocation/profile for synthetic four-hour examples; do not describe those labels as observed historical hourly demand.
9. Generate one forecast per eligible store-SKU with `horizon_minutes = 240` and `predicted_units`.
10. Calculate restock quantity from forecast demand, available stock and safety stock. Publish the forecast and restock output schema to Ishan and Harsh.
11. Measure the inference p95 under realistic request concurrency and keep the inference path lightweight enough for the 500 ms target.

### Required interface outputs

ETA output:

```json
{
  "predicted_delivery_minutes": 8.4,
  "model_version": "eta-v1",
  "scoring_latency_ms": 12.5
}
```

Demand forecast fields: `forecast_time`, `store_id`, `sku_id`, `horizon_minutes`, `predicted_units`, `model_version`.  
Restock fields: `store_id`, `sku_id`, `available_stock`, `predicted_units_4h`, `safety_stock`, `recommended_restock_qty`.

### Handoffs

- To Ishan: callable ETA inference interface, input feature names, output schema and fallback behaviour.
- To Rutik: required clean feature columns and synthetic intraday assumptions.
- To Harsh: ETA response field and forecast/restock output schema for display.
- To Kshitij: saved model location, inference test command, held-out metrics and latency benchmark script.

### Acceptance tests

- Training is reproducible from documented inputs and seed.
- Evaluation metrics are reported on held-out data.
- Inference loads the model once and returns valid numeric ETA output.
- A fallback path works if model loading/scoring fails.
- Four-hour forecasts cover eligible store-SKU pairs and use a 240-minute horizon.
- Restock quantity is never negative and is bounded by the documented replenishment/capacity assumptions.
- Synthetic ETA/hourly labels are clearly labelled and not misrepresented as observed history.
- AI scoring p95 is measured, not guessed.

### First PR should contain

The feature schema, synthetic label provenance note, an inference function signature and a baseline training/evaluation entry point. Add model quality improvements only after the integration interface is working.

---

## 6. Harshavardhan Tarachand Dhole (Harsh) — Full-stack Developer

**Branch:** `feature/harsh-fullstack`  
**Primary folders:** `api/`, `frontend/`  
**Mission:** Give customers and store operators working interfaces driven by real backend state and pushed live updates.

### What you own

- FastAPI app and HTTP endpoints.
- WebSocket (or agreed SSE) gateway for live updates.
- Customer-facing browse/cart/order/tracking interface.
- Store-operations dashboard for inventory, orders, SLA and restock.
- Frontend state handling and visualisation of service outputs.
- API/UI error, loading and empty states.

### Where to create files

| Target path | Responsibility |
|---|---|
| `api/main.py` | FastAPI application and router registration |
| `api/routes/orders.py` | Place order and fetch order endpoints |
| `api/routes/stores.py` | Store and inventory read endpoints |
| `api/routes/ops.py` | Overview and restock endpoints |
| `api/websocket.py` | WebSocket connection and message fan-out |
| `api/schemas/` | Pydantic request/response models |
| `frontend/src/pages/` or `frontend/src/app/` | Customer and operations screens, depending on chosen React setup |
| `frontend/src/components/` | Order cards, inventory table, SLA timer, alerts and charts |
| `frontend/src/lib/api.ts` | HTTP client and typed API contracts |
| `frontend/src/lib/socket.ts` | WebSocket/SSE client |

### How to do it

1. Agree the endpoint and message contracts with Ishan before implementing the order endpoint. The API gateway must call Ishan’s order service; it must not contain a second copy of routing or inventory logic.
2. Implement `POST /api/v1/orders`, `GET /api/v1/orders/{order_id}`, `GET /api/v1/stores`, `GET /api/v1/stores/{store_id}/inventory`, `GET /api/v1/ops/overview` and `GET /api/v1/ops/restock` as specified in the shared contract.
3. Implement `/ws/v1/quickcart` and push event messages such as `order.updated`, `inventory.updated`, `rider.location`, `alert.created`, `metrics.snapshot` and `forecast.updated`.
4. Build a customer workflow: browse catalogue, view availability, add to basket, submit order, see selected store/ETA and track status.
5. Build an operations workflow: active orders, store stock/heatmap, low-stock alerts, SLA timers, rider status and recommended restock.
6. Use actual API responses and WebSocket messages. Static fixtures may be used for isolated component development and automated tests only.
7. Handle disconnections and reconnects. On reconnect, fetch a fresh snapshot over HTTP before applying subsequent pushed events.
8. Keep chart refresh and UI update frequency manageable. Do not attempt to repaint the entire dashboard for every raw telemetry message.
9. Provide local run instructions, required environment variables and a screenshot/short clip in the PR.

### Inputs and outputs

**Inputs:** Ishan’s order-service interface; Siddhi’s live metric names; Ankita’s ETA and forecast fields; Rutik’s Gold table definitions.  
**Outputs:** HTTP endpoints; WebSocket messages; customer app; store-ops dashboard; documented run commands.

### Handoffs

- To Ishan: API request/response requirements and errors that the order service must expose.
- To Siddhi: exact live metrics and event names needed on dashboards.
- To Rutik: Gold schema and refresh cadence required for analytics charts.
- To Ankita: ETA and restock field names and precision/units.
- To Kshitij: endpoint list, sample requests, expected responses and UI smoke-test steps.

### Acceptance tests

- Customer can submit a real simulator-backed order.
- API returns selected store, order ID, ETA and status or a clear failure reason.
- Order state changes appear without manual page refresh.
- Inventory decreases/reservation state reflects the backend’s transactional result.
- Operations dashboard shows active order/SLA/stock alerts and restock outputs.
- UI handles WebSocket reconnect and refreshes its snapshot.
- No frontend code connects directly to Redis or Kafka.

### First PR should contain

FastAPI app startup, typed request/response schemas, endpoint skeletons with documented service dependencies and a WebSocket message handler skeleton. Then add the two workflows incrementally.

---

## 7. Kshitij Dhiraj Jaiswal — QA & Reliability Engineer

**Branch:** `feature/kshitij-qa`  
**Primary folders:** `tests/`, selected `scripts/`  
**Mission:** Prove that the system is functionally correct, handles concurrent inventory requests, meets measured performance targets and recovers from one broker or stream-worker failure.

### What you own

- Test strategy and acceptance checklist.
- Unit and integration tests across module contracts.
- Concurrent order and stock reservation tests.
- Event count/reconciliation and duplicate-effect tests.
- Throughput, consumer lag and p95 latency benchmarks.
- Broker/worker failure injection and recovery evidence.
- Demo and submission verification.

### Where to create files

| Target path | Responsibility |
|---|---|
| `tests/conftest.py` | Shared fixtures and test configuration |
| `tests/unit/test_store_selection.py` | Nearest eligible store behaviour |
| `tests/unit/test_inventory_reservation.py` | Atomic reservation, idempotency and release |
| `tests/integration/test_order_flow.py` | End-to-end order workflow |
| `tests/integration/test_streaming_pipeline.py` | Kafka-to-Spark-to-sink checks |
| `tests/integration/test_api_contracts.py` | HTTP and WebSocket contract tests |
| `tests/performance/` | Load/throughput/latency test scripts and result notes |
| `tests/resilience/` | Broker/worker failure and recovery tests |
| `tests/README.md` | Exact test commands, prerequisites and interpretation |
| `scripts/` | Only agreed test/benchmark launchers; coordinate shared scripts |

### How to do it

1. Read the contracts first and turn each interface into a testable expected behaviour. Write the acceptance checklist before implementation is complete.
2. Create fixtures for stores, active assortment, inventory, orders, riders and deterministic timestamps. Keep fixtures small and generated by test code; do not commit bulk generated datasets.
3. Test store selection against nearest eligible and ineligible stores.
4. Test inventory reservation with two or more concurrent requests for the final unit. Assert that only one reservation succeeds and inventory never becomes negative.
5. Test duplicate event/order replay and cancellation release. Assert no duplicate business effect.
6. Test the end-to-end flow: event generated, Kafka received, order processed, state updated, ETA returned, API/WebSocket updated and event retained for batch.
7. Reconcile generated, Kafka-consumed, Spark-processed and persisted event IDs/counts. Account for intentional rejects and dead-lettered messages explicitly.
8. Increase load progressively (for example 100, 500, 1,000 and then higher rates) and record throughput, consumer lag, AI p95 and end-to-end p95. The official target is 5,000 combined events/sec for ten minutes; do not claim it until measured.
9. Coordinate a controlled failure test with Ishan/Siddhi: kill one broker or stream worker, observe recovery, then reconcile event IDs and business state.
10. Keep a result log with machine resources, test duration, producer rate, processed rate, p95 and known limitations. A benchmark without its conditions is not useful evidence.
11. Rehearse the demo from a clean start and confirm repository, slides/video and final submission artifacts are present.

### Inputs and outputs

**Inputs:** module run commands; agreed contracts; deterministic fixtures; deployment setup; event counters and latency instrumentation.  
**Outputs:** passing test suite; load-test evidence; reconciliation report; failure-recovery evidence; demo readiness checklist.

### Handoffs

- To every owner: failing test and exact reproduction steps, not a vague defect description.
- To Ishan: integration blockers and a concise release-readiness report.
- To judges/demo team: measured throughput, latency, failure and reconciliation evidence.

### Acceptance tests

- Unit and integration test commands are documented and repeatable.
- Concurrent reservation test proves no overselling.
- Duplicate/replay tests prove idempotent business effects.
- Event reconciliation explains generated, processed, rejected and persisted counts.
- Load-test report includes p95 and consumer lag at each rate.
- Failure test demonstrates recovery and post-recovery reconciliation.
- Demo can be started from the repository instructions without relying on a developer’s private machine state.

### First PR should contain

A test plan, shared fixtures, the inventory concurrency test outline and a smoke-test command. Add tests alongside each newly integrated module, not only at the end.

---

## 8. Integration order — who needs whom

| Order | Provider | Consumer | Required handoff |
|---|---|---|---|
| 1 | Ishan | Everyone | Frozen event, Redis, API, ML and Gold contracts; runnable platform skeleton |
| 2 | Siddhi | Ishan / Rutik | Kafka topics, sample events, event-time semantics and simulator controls |
| 3 | Ishan | Harsh | Callable order service, inventory reads, response/error schema |
| 4 | Rutik | Ankita | Clean demand/weather/festival feature tables and quality notes |
| 5 | Ankita | Ishan / Harsh | ETA callable interface and forecast/restock schema |
| 6 | Rutik | Harsh | Gold table names, fields, definitions and refresh cadence |
| 7 | All | Kshitij | Runnable commands, expected results, test fixtures and health metrics |

### Minimum integration milestones

**Milestone A — Contract freeze**
- Every member can clone and check out their branch.
- Topic names, payloads, partition keys, Redis ownership and API/model/Gold schemas are agreed.
- Every module has a first runnable skeleton.

**Milestone B — First vertical slice**
- One simulator order enters Kafka.
- Ishan’s service chooses an eligible store and atomically reserves the basket.
- ETA is returned.
- Harsh’s API/UI shows the order.
- The event is retained for batch processing.

**Milestone C — Complete business workflow**
- Rider assignment and tracking work.
- Inventory updates and alerts work.
- Four-hour forecasts and restock outputs are visible.
- Required Gold analytics are generated.

**Milestone D — Scale and resilience**
- 1,000 events/sec end-to-end checkpoint is demonstrated.
- System is tested towards 5,000 events/sec for ten minutes.
- End-to-end p95 and AI p95 are measured against targets.
- One broker or stream worker is killed and recovery/reconciliation is shown.

---

## 9. Definition of done — for every member and every PR

A task is **not done** merely because a file exists. It is done when:

- The owner can run it using documented commands.
- Input and output match the shared interface.
- Relevant tests pass, or a precise blocker is recorded.
- Logs/errors are understandable and do not leak secrets.
- No generated bulk data or local credentials are committed.
- The owner can explain the design and trade-offs.
- The PR is reviewed and merged into `develop`.
- The integrated `develop` branch remains runnable.

### Pull request checklist

- [ ] Purpose and scope explained.
- [ ] Files are within the owner's agreed area (or shared-file changes are coordinated).
- [ ] Run commands and environment requirements documented.
- [ ] Tests executed and results included.
- [ ] Event/API/Redis/ML/Gold contract changes called out.
- [ ] Known limitations documented.
- [ ] No `.env`, secrets, extracted CSVs, Parquet output or caches committed.
- [ ] Relevant owner and Kshitij have reviewed; Ishan has reviewed integration/shared-contract impact.

### Final team rule

Keep every branch small and runnable. Push the first interface skeleton early, integrate frequently, and treat `develop` as the single shared integration point. Build the smallest complete order workflow first; then add scale, forecast depth, dashboard polish and resilience proof.
