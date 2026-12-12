# QuickCart integration contracts (v1)

This document is the shared boundary between modules. Change it deliberately and communicate any change before implementation diverges.

## 1. Common event envelope

All Kafka messages use JSON with this envelope:

```json
{
  "event_id": "unique-event-id",
  "event_type": "order_placed",
  "schema_version": 1,
  "event_time": "2026-12-12T12:30:00Z",
  "producer": "quickcart-simulator",
  "entity_id": "ORD-10001",
  "payload": {}
}
```

Rules:

- `event_id` is globally unique for that event and is used for deduplication/reconciliation.
- `event_time` is an ISO-8601 UTC timestamp.
- Keep `event_time` distinct from ingestion/processing time.
- Use numeric values for quantities, prices, latitude/longitude and duration fields.
- Unknown/optional values should be null or omitted consistently, not encoded as strings such as `"NA"`.
- Do not rename fields without coordinating all producers and consumers.

## 2. Kafka topics

| Topic | Key | Owner | Purpose |
|---|---|---|---|
| `order_event` | `order_id` | Siddhi | Order placed/cancelled and other source order events |
| `inventory_event` | `store_id:sku_id` | Siddhi | Sale, restock, damage, return and reservation-related movement events |
| `rider_location` | `rider_id` | Siddhi | Rider GPS and availability telemetry |
| `order_status` | `order_id` | Ishan/service; published via agreed producer | Accepted, picking, packed, rider assigned, picked up, delivered, cancelled |
| `quickcart_alerts` | `store_id` or `order_id` | Streaming/service | Low stock and SLA alerts |

Create at least three partitions per required input topic. Use the same key consistently so events for an entity are ordered within a partition. Configure replication/failure handling in the platform setup; partitions alone are not broker redundancy.

## 3. Input payloads

### `order_event` payload

```json
{
  "order_id": "ORD-10001",
  "customer_id": "CUS-0101",
  "customer_lat": 19.076,
  "customer_lon": 72.877,
  "items": [
    {"sku_id": "SKU0001", "quantity": 2},
    {"sku_id": "SKU0025", "quantity": 1}
  ],
  "cart_value": 540.5,
  "requested_at": "2026-12-12T12:30:00Z"
}
```

### `inventory_event` payload

```json
{
  "store_id": "DS017",
  "sku_id": "SKU0001",
  "quantity_delta": -2,
  "reason": "sale",
  "order_id": "ORD-10001"
}
```

Allowed reason values should be agreed and validated (initial examples: `sale`, `restock`, `damage`, `return`, `adjustment`). Avoid counting a reservation and a sale as two physical stock deductions. The operational state model must define the transition precisely.

### `rider_location` payload

```json
{
  "rider_id": "RDR001",
  "lat": 19.078,
  "lon": 72.879,
  "speed_kmph": 24.5,
  "status": "available"
}
```

## 4. Transactional state ownership (Redis)

Ishan owns the operational inventory/order state. Other modules must not directly mutate these keys.

| Key pattern | Meaning | Write owner |
|---|---|---|
| `inv:{store_id}:{sku_id}` | `on_hand`, `reserved`, `capacity` | Ishan's inventory service |
| `order:{order_id}` | Selected store, status, ETA, rider, timestamps | Ishan's order service |
| `stores:geo` | Store location index | Ishan bootstrap |
| `riders:geo` / `rider:{rider_id}` | Rider location and status | Ishan/service integration from rider events |
| `stream:store:{store_id}:orders_5m` | Streaming order-window metrics | Siddhi |
| `stream:store:{store_id}:sku:{sku_id}` | Streaming SKU demand/velocity metrics | Siddhi |
| `forecast:{store_id}:{sku_id}` | Next-four-hour demand output | Ankita |
| `alerts:active` | Active alert projection | Agreed alert publisher; no competing writers |

Inventory invariant:

`available = on_hand - reserved`

Reservations must be atomic for the complete basket: reserve all requested lines or reserve none. A duplicate `event_id` or repeated order request must not decrement inventory twice. Cancellation must release reservations once.

## 5. Service/API contract (Harsh implements gateway; Ishan owns business operation)

| Method | Route | Purpose |
|---|---|---|
| `POST` | `/api/v1/orders` | Submit a basket; invoke Ishan's order service |
| `GET` | `/api/v1/orders/{order_id}` | Read order state and ETA |
| `GET` | `/api/v1/stores` | Store locations/basic information |
| `GET` | `/api/v1/stores/{store_id}/inventory` | Read current store inventory |
| `GET` | `/api/v1/ops/overview` | Operations KPIs and active orders |
| `GET` | `/api/v1/ops/restock` | Forecast-driven restock recommendations |
| `GET` | `/ws/v1/quickcart` | WebSocket connection for live updates |

Suggested order response fields:

`order_id`, `status`, `selected_store_id`, `predicted_delivery_minutes`, `promised_by`, `assigned_rider_id` (nullable), `reason` (for rejected/unfulfilled requests).

Suggested WebSocket message envelope:

```json
{
  "type": "order.updated",
  "event_time": "2026-12-12T12:31:00Z",
  "data": {"order_id": "ORD-10001", "status": "picking"}
}
```

Initial message types: `order.updated`, `inventory.updated`, `rider.location`, `alert.created`, `metrics.snapshot`, `forecast.updated`.

The UI must render server-pushed data. Mock fixtures may be used for component development/tests but must not be used as the live demonstration data source.

## 6. ML interface (Ankita owns)

ETA inference contract:

- Input: one feature object describing order size, eligible store/customer distance, queue load, weather/time features and rider availability/distance where available.
- Output: `predicted_delivery_minutes`, `model_version`, `scoring_latency_ms`.
- The model is loaded once by the serving process; do not retrain/reload it for every request.
- Include a documented fallback if model loading/scoring fails.

Demand forecast output columns:

`forecast_time`, `store_id`, `sku_id`, `horizon_minutes` (240), `predicted_units`, `model_version`.

Restock output columns:

`store_id`, `sku_id`, `available_stock`, `predicted_units_4h`, `safety_stock`, `recommended_restock_qty`.

Because the supplied historical order timestamps are daily/midnight rather than genuine intraday labels, document any synthetic hourly profile used to create four-hour training examples. Do not describe synthetic intraday labels as observed historical data.

## 7. Batch data contract (Rutik owns)

Suggested lake layout:

```text
data/lake/bronze/<topic>/event_date=YYYY-MM-DD/
data/lake/silver/<entity>/event_date=YYYY-MM-DD/
data/lake/gold/orders_by_store_hour/
data/lake/gold/revenue_by_store_hour/
data/lake/gold/stockout_rate_by_store_day/
data/lake/gold/sla_adherence_by_store_day/
```

Required Gold outputs from the problem brief:

- Orders and revenue by store and hour.
- Stock-out rate.
- SLA adherence.

Publish schema and refresh cadence before Harsh builds charts against them.

## 8. Integration handoff

| Producer/owner | Consumer | Handoff artifact |
|---|---|---|
| Siddhi | Ishan | Validated order/inventory/rider event schemas and sample messages |
| Siddhi | Rutik | Stable raw/Bronze event layout and event-time semantics |
| Ishan | Harsh | Order service call/response, inventory read and error contract |
| Ankita | Ishan/Harsh | ETA inference and forecast output contract |
| Ankita | Rutik | Forecast training/validation source assumptions and feature schema |
| Rutik | Harsh | Gold table names, columns and refresh cadence |
| All | Kshitij | Runnable commands, expected outputs and test data/fixtures |
