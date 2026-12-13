# QuickCart milestones — independent delivery followed by integration

## Phase 1 — five independent module handoffs

Each member builds and tests their module on their own feature branch, using local fixtures or mock adapters where another member's component is not yet available. No module may import or require another member's code/process during this phase.

- Siddhi: simulator, Kafka topics/producers and Spark streaming output.
- Rutik: source validation, Bronze/Silver/Gold ETL and Parquet outputs.
- Ankita: ETA model, four-hour demand model, metrics and callable inference functions.
- Harsh: FastAPI, WebSocket, customer UI and operations UI using a replaceable mock adapter.
- Kshitij: source/schema tests, acceptance scenarios, load-test harness and resilience runbook.

**Exit gate:** all five feature branches are pushed with READMEs, setup/run/test commands, outputs/evidence, interface descriptions and known limitations.

## Phase 2 — Ishan platform and first vertical slice

After the five handoffs, Ishan reviews and integrates the modules, implements shared infrastructure and order orchestration, and replaces development mocks with live adapters. The first integrated order must travel through the system:

1. Simulator publishes a valid order event.
2. Kafka receives it.
3. Order service validates full-basket store assortment and inventory.
4. Complete basket is reserved atomically or not at all.
5. ETA prediction is returned.
6. Order state reaches the API and live frontend.
7. Event is retained for batch processing.

## Phase 3 — complete QuickCart workflow

- Inventory movement and low-stock alerts work.
- Rider location and assignment work.
- Order status progresses through the lifecycle.
- SLA breach alerts work.
- Four-hour SKU forecast and restock list are visible.
- Gold analytics are generated and validated.

## Phase 4 — scale and resilience

- Demonstrate 1,000 events/sec end to end at the official checkpoint.
- Test towards 5,000 combined events/sec for ten minutes.
- Measure end-to-end p95 under 3 seconds and AI scoring p95 under 500 ms.
- Kill one Kafka broker or stream worker and verify recovery/reconciliation.

## Definition of done for an independent branch

- Code is runnable without another member's branch/process.
- Setup, run and test commands are documented.
- Interface/schema changes and output formats are documented.
- Relevant local tests pass; tests needing the integrated platform are marked pending/skipped honestly.
- No secrets or generated bulk data are committed.
- The latest commit is pushed to the correct feature branch and a handoff note is sent to Ishan.

## Definition of done for an integrated PR

- The feature is reviewed and merged into `develop` by Ishan.
- Live adapters are wired to the agreed interfaces.
- Relevant end-to-end tests pass or blockers are documented.
- The integrated system remains runnable and demonstrable.
