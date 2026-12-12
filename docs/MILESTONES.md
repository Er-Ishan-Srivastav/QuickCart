# Integration milestones and definition of done

## Milestone A — Contract freeze

- Topic names, keys and payload schemas agreed.
- Redis operational-state ownership agreed.
- API routes and response fields agreed.
- ML input/output and Gold-table schemas agreed.
- Every member has a branch and a runnable module skeleton.

## Milestone B — First vertical slice

One simulated order must travel through the system:

1. Simulator publishes an order event.
2. Kafka receives it.
3. Order service validates store assortment and inventory.
4. Complete basket is reserved atomically.
5. ETA prediction is returned.
6. Order state reaches the API and live frontend.
7. Event is retained for batch processing.

## Milestone C — Complete QuickCart workflow

- Inventory movement and low-stock alerts work.
- Rider location and assignment work.
- Order status progresses through the lifecycle.
- SLA breach alerts work.
- Four-hour SKU forecast and restock list are visible.
- Gold analytics are generated and validated.

## Milestone D — Scale and resilience

- Demonstrate 1,000 events/sec end to end at the official checkpoint.
- Test towards 5,000 combined events/sec for ten minutes.
- Measure end-to-end p95 under 3 seconds and AI scoring p95 under 500 ms.
- Kill one Kafka broker or stream worker and verify recovery/reconciliation.

## Definition of done for any PR

- Code is runnable and owned by the PR author.
- Interface/schema changes are documented.
- Relevant tests pass or a specific blocker is documented.
- No secrets or generated bulk data are committed.
- The feature is integrated into `develop` and can be demonstrated.
