# Ownership and work boundaries

| Owner | Role | Owns | Must hand off |
|---|---|---|---|
| Ishan Srivastav | Team Lead / Platform & Order Orchestration | Architecture, platform configuration, reference bootstrap, operational Redis keys, store selection, atomic stock reservation, integration | Runnable order orchestration interface and documented operational key contract |
| Siddhi Sandip Patil | Streaming Data Engineer | Order/inventory/rider simulators, Kafka topics and partitions, Spark streaming, event-time windows, live analytics | Published topic schemas, sample events, processing outputs and stream health metrics |
| Rutik Bhupal Dhere | Batch Data Engineer | Source profiling, validation/exception flags, Bronze/Silver/Gold ETL, Parquet, business aggregations | Reproducible ETL entry point, data-quality report and documented Gold schemas |
| Ankita Rajendra Hiwale | ML Engineer | Synthetic ETA training labels, ETA model, four-hour store-SKU forecast, evaluation, restock quantities | Stable inference functions, model metrics, model artifact/availability instructions and forecast schema |
| Harshavardhan Tarachand Dhole (Harsh) | Full-stack Developer | FastAPI, WebSocket/SSE gateway, customer UI, operations dashboard | API contract implementation, live UI and local run instructions |
| Kshitij Dhiraj Jaiswal | QA & Reliability Engineer | Test plan, functional/integration tests, concurrency, event reconciliation, load/latency and fault injection | Repeatable test commands, measured results and failure-recovery evidence |

## Boundary rules

- Ishan owns transactional inventory/order state. No other module directly mutates operational stock keys.
- Siddhi owns event production and streaming-derived metrics. Spark analytics must not independently decrement operational stock.
- Rutik owns Parquet Bronze/Silver/Gold processing and data-quality treatment.
- Ankita owns model training/inference and forecast output. Model code must expose the agreed interface rather than require callers to import training notebooks.
- Harsh owns HTTP/WebSocket presentation. The frontend must call the service/API contracts rather than write Redis directly.
- Kshitij validates contracts but does not become the default developer for another owner's component.

## Required handoffs

1. Ishan publishes event, Redis, order-service and API boundary contracts.
2. Siddhi implements producers and Spark outputs against the event contract.
3. Rutik consumes the agreed raw/bronze data layout and produces documented Gold tables.
4. Ankita publishes ETA and demand forecast interfaces; Ishan/Harsh integrate them through those interfaces.
5. Harsh integrates UI via HTTP and WebSocket messages.
6. Kshitij adds automated checks as each contract becomes runnable and runs end-to-end/load/failure tests.
