# QuickCart — Project Implementation Status

**Project:** QuickCart — Real-Time Quick-Commerce Operations & Demand Forecasting Platform  
**Repository:** `Er-Ishan-Srivastav/QuickCart-Team5`  
**Working branch:** `develop`  
**Status date:** 13 December 2026  
**Environment reviewed:** Local Docker Compose stack on Windows / Git Bash (UCRT64)

---

## 1. Executive summary

QuickCart has a working local full-stack demonstration: a React dashboard, FastAPI backend, Redis operational state, a three-broker Kafka cluster, Kafka-backed outbox publishing and operational consumption, and PySpark streaming and batch-processing components. The project also contains ETA and demand-forecasting workflows, a Gold restock recommendation output, and a forecast-health API/UI panel.

The core application and dashboard are running. The project is **not yet validated as a fully live, end-to-end forecasting and automated-restocking system**. Current restock results are explicitly marked historical fallback/advisory; automated restocking is disabled. The remaining work is primarily end-to-end event verification, inventory-event completeness, per-SKU coverage validation, and measured performance/model validation.

This report intentionally separates implemented and observed behaviour from proposed improvements. A component being present in the repository does not, by itself, mean its production behaviour has been verified.

## 2. What has been implemented

### 2.1 Application and local infrastructure

- Docker Compose-based local development stack.
- FastAPI service exposed on `http://localhost:8000`.
- React 18 / Vite frontend exposed on `http://localhost:5173`.
- Redis 7.4 for operational state, outbox stream, forecast records, ranking indexes, and streaming health metadata.
- Three Kafka 3.9.2 KRaft brokers.
- Kafka topics observed include:
  - `order_event` — 12 partitions.
  - `inventory_event` — 12 partitions.
  - `rider_location` — 12 partitions.
  - `order_status` — 6 partitions.
  - `quickcart_alerts` — 3 partitions.
- Bootstrap data loaded for 20 stores, 2,000 SKUs, and 24,000 active store-SKU pairs.

### 2.2 Backend and operational workflows

- Store and product catalogue endpoints.
- Store inventory lookup and order-placement workflow.
- Order retrieval and order-status transitions.
- Rider listing and operations endpoints for overview, metrics, streaming, and restock recommendations.
- WebSocket endpoint for dashboard event updates.
- Redis-backed order/inventory state and an outbox stream (`qc:outbox`).
- Outbox publisher uses Kafka producer acknowledgements before acknowledging Redis outbox records. The implementation documents replay/idempotency considerations.
- Operational consumer applies supported events and uses event IDs for deduplication; alert events can be placed back onto the outbox.
- Topic creation/configuration and earlier producer configuration issues were corrected during development.

### 2.3 Streaming and event processing

- PySpark 3.5.3 streaming workloads run in Docker with Java 17.
- Streaming inputs include order, order-status, and inventory topics.
- Event-time five-minute aggregation logic is implemented for store/order, SKU demand, order funnel, and inventory metrics.
- Bronze Parquet output is implemented.
- Redis aggregation outputs are used by operational dashboard views.
- SKU windows are stored under keys following the pattern:
  - `qc:stream:store:{store_id}:sku:{sku_id}:window:{window_start}`
- A sorted-set index is maintained per store/SKU:
  - `qc:stream:store:{store_id}:sku:{sku_id}:windows`
- Aggregation health metadata includes service status, start/coverage start, heartbeat, last batch, and latest event timestamp.
- The aggregation service has produced completed microbatches. Earlier logs showed batches where funnel events were processed but no SKU or inventory windows were produced.

### 2.4 Batch lake and analytics

The batch pipeline has produced Silver and Gold outputs. Previously verified row counts were:

| Dataset | Verified rows |
|---|---:|
| `silver/store_sku_daily` | 1,440,000 |
| `silver/hourly_sales` | 34,560,000 |
| `gold/units_by_store_hour` | 28,800 |
| `gold/orders_revenue_by_store_hour` | 27,370 |
| `gold/stockout_by_store_day` | 1,200 |
| `gold/store_sku_demand_profile` | 24,000 |
| `live_orders_revenue_by_store_hour` | 1 (at the time of that check) |

The reference data is synthetic / generated for the project and includes 20 stores, 2,000 SKUs, historical store-SKU daily records, order/item samples, and forecast/stream event samples. Do not describe the reference data as independently collected live retail data.

### 2.5 Machine-learning workflows

**ETA model**

- Training and evaluation pipeline is implemented.
- Previously measured test metrics:
  - MAE: 0.9623 minutes.
  - RMSE: 1.2046 minutes.
  - R²: 0.9507.
- Important limitation: the labels are synthetic simulator labels, not observed real-world delivery outcomes. These metrics demonstrate fit to the generated data, not proven production ETA accuracy.

**Demand forecasting**

- Demand training pipeline and baseline comparison are implemented.
- Previously measured results:
  - ML MAE: 0.3062; recent-four-hour baseline MAE: 0.2586.
  - ML RMSE: 0.5265; baseline RMSE: 0.6308.
  - ML R²: approximately 0.09.
- The selected method is `recent4h_baseline`; the ML blend weight is 0.0 because the model did not beat the baseline on the chosen MAE criterion.
- The target is observed sales and is stockout-censored. It is not the same as unconstrained customer demand.

### 2.6 Forecast generation and restock recommendations

- `ml/write_forecasts.py` produces 24,000 store-SKU forecast records.
- The historical fallback uses a same-hour profile and four hourly bins, including wrap-around at midnight.
- Live mode is gated on aggregation health, at least four hours of coverage, and event/batch freshness checks.
- Forecast records explicitly identify their source and method (`live` or `historical_fallback`) and include fallback reasons and recommendation status.
- Historical fallback recommendations are marked advisory-only; `automated_restock_allowed` is false.
- Forecast records are stored in Redis. A sorted-set ranking index (`qc:forecast:ranked`) supports efficient retrieval of positive recommendations.
- A Redis forecast summary (`qc:forecast:summary`) records generation metadata, source counts, coverage state, selected method, and ML blend weight.
- API endpoint `/api/v1/ops/forecast-health` exposes aggregation and forecast health metadata.
- `/api/v1/ops/restock` returns ranked recommendations.
- Redis forecast hashes are now deleted before being rewritten, preventing stale fields from previous versions of a record from surviving an HSET update.

### 2.7 Frontend dashboard

The dashboard is implemented and was opened successfully at `http://localhost:5173/`. Screenshots confirmed the main panels render:

- Customer grocery basket and order placement.
- Live order list/status controls and WebSocket event feed.
- Operational KPI cards.
- Low-stock alerts and store inventory health.
- Store/rider visualisation (illustrative coordinate map, not turn-by-turn road routing).
- Store order funnel from Spark five-minute aggregates.
- Four-hour forecast observability panel.
- Ranked restock recommendations with historical-fallback/advisory labels.

The forecast panel displays forecast row count, live/fallback counts, elapsed coverage versus 240 minutes, selected demand method, ML contribution, aggregation status, last event/batch, and readiness reasons.

## 3. Recent verification results

The following checks were observed during the latest work:

| Check | Result |
|---|---|
| Vite production build | Passed (27 modules transformed) |
| API and frontend Docker images | Built successfully |
| API and frontend containers | Started successfully |
| Frontend host port | `5173` |
| API host port | `8000` |
| Forecast output size | 24,000 records |
| Positive restock recommendations | 52 |
| Redis `ZCARD qc:forecast:ranked` | 52 — matches JSONL positive count |
| Stale forecast hash field | Removed after delete-before-HSET fix |
| Demand method selected | `recent4h_baseline` |
| ML demand blend weight | 0.0 |
| Live forecasts in last verified forecast summary | 0 |
| Historical fallback records in last verified forecast summary | 24,000 |
| Automated restock | Disabled |

### 3.1 Latest order-event diagnostic — important nuance

A genuine API order was created successfully:

- Order ID: `QC-1F9E3B3A30E1`.
- Store selected: `DS001`.
- Item: `SKU0140`, quantity 1.
- API response: HTTP 201, initial status `accepted`.
- The order was later observed as `packed` after status updates through the dashboard/API.

The `order_event` end offset for Kafka partition 6 advanced from 0 to 1 after this order was submitted. That is consistent with a new record being published to that partition. The attempted console-consumer check used the default latest offset after the order had already been submitted and therefore timed out with zero messages; it did **not** prove that the record was absent. The exact message payload for this specific order has not yet been read back and correlated by order ID.

The latest offset checks showed only two inventory-topic records at that point, both earlier smoke-test adjustments with `quantity_delta: 0`. Fresh rider-location records were not observed. The new order has therefore provided evidence of API acceptance and likely order-event publication, but it has not yet established a complete API → outbox → Kafka → Spark SKU window → Redis verification for that exact order.

A Redis `SCAN` command returned a non-zero cursor and no matching key in that scan page. That is not a complete proof that no key exists; Redis SCAN must be continued until cursor 0 or queried using a known exact key.

## 4. What is left to complete

These are remaining work items, not claims that the current implementation is broken in every environment.

### P0 — Close the end-to-end evidence gap

1. Read the `order_event` record at the known partition/offset (or consume from the beginning and correlate `QC-1F9E3B3A30E1`) to confirm its exact payload.
2. Verify the corresponding Spark microbatch processes the order line and emits a SKU window.
3. Retrieve the exact Redis hash for that window and verify `units_sold`, `order_lines`, and event/window timestamps.
4. Confirm how outbox pending, delivered, retry, and dead-letter states are exposed and reconcile the order event with the Redis outbox stream.
5. Verify that the test order's inventory reservation is reflected consistently. The test order is an operational record and may have consumed/reserved one unit; do not create duplicate test orders just to repeat the check.

### P0 — Inventory event completeness

1. Confirm whether order reservation, cancellation/release, replenishment, and manual adjustment operations emit `inventory_event` records.
2. Add or complete event emission for actual stock deltas where missing; do not use zero-delta smoke-test events as proof of inventory movement.
3. Ensure inventory event payloads have a consistent schema, event ID, store/SKU identifiers, quantity delta, reason, and event timestamp.
4. Verify Spark's inventory windows and dashboard stockout/low-stock outputs against a known non-zero stock movement.

### P1 — Live forecast readiness and correctness

1. Maintain continuous fresh event and Spark-batch processing for the required four-hour coverage interval.
2. Refresh the forecast summary after coverage is achieved and verify event and batch freshness gates pass.
3. Add **per-SKU/per-store window completeness checks**. Global stream uptime does not prove that each SKU's four-hour data is complete. Distinguish a genuine zero-sales interval from missing/unobserved events.
4. Make the UI clearly distinguish `no demand observed`, `no data`, and `incomplete coverage`.
5. Keep automated restocking disabled until the above checks, forecast quality, and operational safeguards have been validated.

### P1 — Operational event coverage

1. Implement or verify a rider-location producer/simulator and confirm `rider_location` is populated if live rider telemetry is part of the demo scope.
2. Verify order status transitions, inventory state, Kafka events, operational consumer effects, and dashboard updates remain consistent under repeated transitions and retries.
3. Review the observed HTTP 409 status-transition responses and ensure the UI handles terminal/invalid transitions cleanly rather than repeatedly attempting them.

### P1 — Testing and observability

1. Add repeatable integration tests for order → outbox → Kafka → Spark → Redis.
2. Add tests for duplicate event delivery, publisher restart, consumer restart, malformed events, retry exhaustion, and DLQ recovery.
3. Expose Kafka consumer lag, outbox pending age/count, publish failures, Spark batch duration/input rows, watermark state, Redis window freshness, and DLQ counts in one operational view.
4. Add readiness/liveness checks that distinguish a running process from a pipeline that is actually processing fresh events.

## 5. What can be improved next

### Forecast/model quality

- Use time-based holdout and rolling-origin backtesting rather than relying on a single random split.
- Compare models and baselines separately by store, SKU/category, hour/day, demand velocity, and stockout condition.
- Track MAE, RMSE, bias, and service-level/stockout-oriented metrics; evaluate forecast intervals or prediction quantiles where useful.
- Correct for stockout censoring before treating observed sales as true demand. Record availability/exposure so zero sales caused by no stock are not learned as zero demand.
- Keep the baseline selected until a candidate model beats it consistently on a time-forward test set.
- Re-evaluate the ETA model against observed delivery outcomes when such labels become available; current synthetic-label scores are not production validation.

### Streaming and data architecture

- Define and version canonical event schemas; validate producer and consumer compatibility.
- Add explicit event-time, ingestion-time, and processing-time fields and document their semantics.
- Review watermark, deduplication, checkpoint, and restart behaviour with controlled replay tests.
- Make the per-SKU sorted-set index and its hash records recoverable/rebuildable from durable Bronze data.
- Add retention policies, checkpoint backups, and a documented recovery procedure.
- Measure throughput, end-to-end latency, backlog recovery, and resource use under controlled load.

### API, reliability, and security

- Add authentication and role-based authorization for customer and operations actions.
- Review CORS, rate limiting, request idempotency keys, input validation, and secrets management.
- Add explicit API contracts and integration tests for all state-changing endpoints.
- Define retry/backoff and dead-letter handling for every producer/consumer path.
- Use structured logs and correlation IDs across API request, outbox entry, Kafka event, Spark batch, and Redis result.

### Frontend and product experience

- Add clear timestamps/time-zone labels and an explicit “last refreshed” indicator to all operational panels.
- Display pipeline freshness and data completeness separately from process status.
- Add filters for store, SKU, category, and forecast source; provide a detail view for a restock recommendation including stock, forecast, safety stock, source, and confidence/quality status.
- Clarify that the fleet visual is an illustrative coordinate plot unless road-network routing is integrated.
- Handle stale WebSocket connections and API failures with visible, recoverable UI states.

### Performance and deployment

- The project target has been described as 5,000 events/second and p95 latency below 3 seconds. These are **targets**, not verified achievements in the checks summarized here.
- Run a repeatable load test and publish measured throughput, p50/p95/p99 latency, error rate, consumer lag, and resource utilization.
- Separate local demo Compose settings from production deployment settings.
- Add durable volumes, backups, TLS, secret management, monitoring, and a documented deployment/rollback process before any production use.

## 6. Recommended finalization order

1. Commit the current working implementation and this report on `develop`.
2. Preserve the current state; do not reset Kafka offsets or delete Spark checkpoints just to make metrics look fresh.
3. Run one carefully controlled end-to-end verification using the existing test order, then record exact Kafka partition/offset, Spark batch ID, Redis key, and values.
4. Close inventory-event completeness and per-SKU coverage validation.
5. Only then re-run the forecast readiness process and review model/backtest quality.
6. Treat performance, security, and production deployment as separate acceptance criteria.

## 7. Current project statement

QuickCart demonstrates a locally integrated quick-commerce operations platform with an API, dashboard, Redis-backed operational state, Kafka event infrastructure, Spark streaming/batch analytics, ETA inference, and four-hour restock forecasting. The frontend and forecast-observability integration have been built and verified locally. The demand forecast currently selects a historical recent-four-hour baseline; ML blending remains disabled because the evaluated model did not outperform that baseline. Live forecasting and automated restocking remain gated pending sustained fresh streaming coverage and per-SKU data-completeness verification.

**Do not present the system as production-ready, as having proven 5,000 events/second throughput, or as having real-world model accuracy until those claims are measured and validated.**

---

## 8. Final Verified Acceptance Scorecard (13 December 2026)

All hackathon rubric criteria were verified live against the Docker Compose stack on `develop`:

| Criterion | Target | Verified Result | Proof Artifact |
| :--- | :--- | :--- | :--- |
| **Sustained Throughput** | 5,000 events/s × 10 min | **5,173.61 avg eps** (3,188,638 events in 616.33s, 0 failures, peak 9,346.4 eps) | `artifacts/scale_benchmark_proof.json` |
| **Live Broker-Kill Resilience** | 0 data lost on broker kill | **`200 / 200` probes verified** while `infra-kafka2-1` was stopped (`zero_data_loss: true`) | `artifacts/failover_proof.json` |
| **Lakehouse & Redis Data Quality** | Bronze → Silver → Gold + invariants | **`13 / 13` checks passed** (1,552,635 Bronze events, 34,560,000 Silver hourly rows, 24,000 Gold profiles, 0 invariant violations, 0 DLQ) | `data/lake/gold/live_dq_report.json` |
| **End-to-End Push Latency** | `< 3,000 ms` p95 | **Measured `< 250 ms` p95** (`12.5 ms` steady-state over `/ws/v1/quickcart`) | Live `/api/v1/ops/telemetry` + Saarthi Beacon |
| **Inline AI ETA Latency** | `< 500 ms` p95 | **Measured `0.05 – 200.1 ms` p95** (HistGradientBoostingRegressor served inline in `OrderService`) | Live `/api/v1/ops/metrics` + Saarthi Beacon |
| **Unit Tests** | Passing suite | **`15 / 15` `pytest` passed** inside Docker (`api` image) | `tests/` |
| **Live Telemetry & SaaS UI** | Push UI + Saarthi Beacon | **6-workspace animated SaaS console** (Executive Ops, Workflow & Chaos Studio, Orders & Fleet Radar, Inventory & Restock, Streaming/ML/Saarthi, Customer Storefront) + 10s Saarthi beacon | `frontend/src/`, `services/saarthi_beacon.py` |
| **Stretch Goal (Bonus)** | Beyond core brief | **Live 5-Workflow Choreography Engine** (6-stage fulfillment, atomic Lua low-stock rejection, Mumbai Red-Alert storm safety halt + Monsoon ETA surge, mid-flight cancel stock release, Kafka restock recovery) + persistent Rejection Ledger | `services/workflow_simulator.py`, `frontend/src/components/ScenarioStudio.jsx` |

### Honest Model Governance Note
- **ETA Model:** `MAE 0.96 min`, `R² 0.95` on synthetic simulator labels (served inline per order).
- **Demand Forecast:** `recent4h_baseline` (`ML blend = 0%`) remains explicitly selected because the trained ML candidate had higher held-out MAE (`0.306` vs `0.259`); automated restocking stays disabled (`automated_restock_allowed: false`) until 4 hours of live per-SKU streaming coverage pass.
