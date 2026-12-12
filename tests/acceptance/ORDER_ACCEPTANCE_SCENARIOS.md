# QuickCart order acceptance scenarios

**Owner:** Kshitij — QA & Reliability  
**Execution status:** Specification prepared independently; live execution requires Ishan's integrated order service and an agreed test environment.

These are black-box scenarios. Do not import or modify another member's implementation to make them pass. Capture request, response, before/after inventory, event IDs, timestamps and logs as evidence when the service becomes available.

| ID | Scenario | Setup / action | Expected result | First-phase status |
|---|---|---|---|---|
| QA-ORD-001 | Complete basket available | Submit a basket where one eligible store has every requested SKU and enough available quantity. | Order is accepted; one eligible store is selected; the complete basket is reserved. | SPEC ONLY |
| QA-ORD-002 | One SKU unavailable at nearest store | Nearest store lacks one requested SKU; another store can fulfil the complete basket. | First store is not partially reserved; next eligible store is considered; selected store fulfils the full basket. | SPEC ONLY |
| QA-ORD-003 | Store outside assortment | Submit a basket containing a SKU absent from a store's active assortment. | That store is never considered eligible for the basket. | SPEC ONLY |
| QA-ORD-004 | No store can fulfil basket | Every store is missing at least one requested SKU or lacks sufficient available quantity. | Order is rejected/unfulfilled with a reason; no partial reservation is left behind. | SPEC ONLY |
| QA-ORD-005 | Concurrent requests for final unit | Make N concurrent requests that all require the final available unit. | At most one request reserves that unit; stock never becomes negative; rejected requests do not leave reservations. | SPEC ONLY — run with controlled concurrency |
| QA-ORD-006 | Duplicate order request | Submit the same logical order/request again using the agreed idempotency key. | Duplicate request does not decrement inventory twice or create duplicate order effects. | SPEC ONLY — idempotency key contract to confirm |
| QA-ORD-007 | No rider available | Submit an otherwise fulfillable order while no rider is available. | System follows the rider-unavailable policy agreed by Ishan; it must not invent an assigned rider. | SPEC ONLY — policy decision required |
| QA-ORD-008 | Cancellation releases stock | Reserve stock, cancel the order, then query inventory. | Reservation is released once; available stock is restored consistently. | SPEC ONLY |
| QA-ORD-009 | Repeated cancellation | Cancel the same order more than once. | A reservation is not released more than once; inventory is not incremented twice. | SPEC ONLY |
| QA-ORD-010 | Order older than ten minutes | Submit or inspect an order older than ten minutes. | Apply the documented stale-order/SLA policy. | SPEC ONLY — exact expected behaviour is not defined in the shared contract |

## Evidence checklist for each executed scenario

- [ ] Environment, API base URL and build/commit recorded.
- [ ] Request payload and correlation/idempotency identifier saved (remove secrets/customer PII).
- [ ] Initial and final `on_hand`, `reserved`, and calculated `available = on_hand - reserved` captured.
- [ ] HTTP response and order status captured.
- [ ] Relevant Kafka event IDs and event times captured, where applicable.
- [ ] PASS / FAIL / SKIP / NOT RUN assigned with evidence and timestamp.

## Contract decisions to confirm before final execution

1. What exact field/header is the idempotency key for duplicate order submission?
2. What should happen when no rider is available: queue, accepted-but-unassigned, or reject?
3. What is the stale-order policy for an order older than ten minutes?
4. What is the exact API response schema for rejected/unfulfilled orders and inventory reads?

Until the owner confirms these points, keep the relevant scenarios as `SPEC ONLY`; do not invent expected business behaviour.
