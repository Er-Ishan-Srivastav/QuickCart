# QuickCart Finalization Plan — 13 December 2026

Working baseline: `develop` at `96a3825fa2462a8365c79cb34e74f29e85299f37`.
Audit branch: `feature/finalization-audit-20261213`.

This plan is intentionally separate from the operational status report. It converts the reported gaps into measurable acceptance gates. A source file existing is not proof that a live path works.

## Release objective

Demonstrate a reproducible customer-to-operations workflow with traceable order events, correct inventory state, durable stream processing, honest forecasts, and acceptance evidence. Do not claim production readiness or the 5,000 events/sec / p95 under 3 seconds targets without measured runs.

## Workstream A — Preserve baseline and environment

- [ ] Capture branch/commit SHA and working-tree status.
- [ ] Capture Docker Compose service state, container health, image build results and logs.
- [ ] Record Redis bootstrap marker, active order IDs, outbox stream length/pending entries, dead-letter count and forecast summary.
- [ ] Record Kafka topic partition counts, consumer-group offsets/lag, and relevant order event partition/offset.
- [ ] Record Spark query health, checkpoint locations, last successful batch IDs and Bronze output.
- [ ] Preserve existing order records, Kafka offsets, and Spark checkpoints. No reset/rebootstrap during diagnosis.

Acceptance: baseline snapshot committed as an evidence artifact; no destructive state changes.

## Workstream B — Order event trace (P0)

Use the already-created known order from `QUICKCART_PROJECT_STATUS.md`; do not create duplicates unnecessarily.

- [ ] Correlate exact `order_id` and `event_id` from order hash and Redis outbox.
- [ ] Verify publisher acknowledgement and Kafka topic/partition/offset for the same `event_id`.
- [ ] Verify operational consumer does not consume order_event as an inventory mutation (it should not).
- [ ] Verify Spark aggregation reads the order_event and emits the correct store order and SKU windows.
- [ ] Verify Redis keys contain exact `store_id`, `sku_id`, `units_sold`, `order_lines`, and window boundaries.
- [ ] Verify Bronze has matching raw event, Kafka coordinates and event/ingestion timestamps.

Acceptance: one trace record linking every stage, exact identifiers, values, and timestamps.

## Workstream C — Inventory movement contract (P0)

Ownership rule: Redis/order service owns operational stock. Kafka inventory events are an auditable projection/input for external adjustments; Spark is analytics-only.

- [ ] Document semantics for reservation, release on cancellation, physical consumption on delivery, restock, damage, return and manual adjustment.
- [ ] Ensure reservation does not reduce `on_hand`; it increases `reserved`.
- [ ] Ensure cancellation releases reservation once and leaves `on_hand` unchanged.
- [ ] Ensure delivery consumes reservation once and reduces `on_hand` once.
- [ ] Emit uniquely identified ledger events for state-changing transitions, with `store_id`, `sku_id`, quantity, reason, order ID, event time and schema version.
- [ ] Decide and enforce whether a ledger event is informational or a command to mutate operational stock. Never apply a delivered-sale delta a second time to Redis.
- [ ] Validate non-zero restock and adjustment events through outbox/Kafka/consumer/Spark; reject negative available stock and cap overflow explicitly.
- [ ] Test idempotent replay, concurrent delivery/cancel, duplicate event IDs and reserved-stock invariants.

Acceptance: on-hand/reserved balances and the inventory movement ledger reconcile before and after each lifecycle transition with no double deduction.

## Workstream D — Streaming correctness and recovery (P1)

- [ ] Confirm starting-offset policy is deliberate and documented (latest for live demo, earliest/replay mode for recovery); do not reset checkpoints to make a demo appear fresh.
- [ ] Validate event-time parsing, UTC semantics, watermark behaviour and late-event policy.
- [ ] Verify batch marker and Redis transaction atomicity across retries.
- [ ] Test duplicate event delivery and Spark driver restart with checkpoint retention.
- [ ] Verify Bronze write replay behaviour and avoid overwriting unrelated prior batch output.
- [ ] Expose processing freshness separately from process heartbeat and global throughput.
- [ ] Add dead-letter replay/reconciliation procedure and metrics.

Acceptance: deterministic replay does not double count; restart resumes from durable offsets/checkpoints; Bronze and Redis aggregates reconcile.

## Workstream E — Forecast validity (P1)

- [ ] Require four hours of continuous, fresh aggregation coverage.
- [ ] Add per-store/SKU observed-window coverage and distinguish zero sales from absent windows.
- [ ] Include inventory availability/stockout exposure in forecasting interpretation.
- [ ] Retain recent-four-hour baseline as selected method until a time-forward holdout demonstrates a better candidate.
- [ ] Validate forecast horizon, stock/safety-stock arithmetic, fallback provenance and recommendation statuses.
- [ ] Keep `automated_restock_allowed=false` until coverage, model and operational safeguards pass.

Acceptance: all forecast rows expose source, horizon, completeness and fallback reasons; live rows only appear for SKUs meeting completeness criteria.

## Workstream F — Lifecycle, UI and product acceptance (P1)

- [ ] Run checkout → accepted → picking → packed → rider_assigned → picked_up → delivered.
- [ ] Run cancellation from each permitted state and verify reservations release once.
- [ ] Test no eligible store, insufficient basket stock, no available rider and invalid/terminal transitions.
- [ ] Verify rider positions reach Redis and the UI; distinguish illustrative coordinate display from road routing.
- [ ] Verify WebSocket reconnect, API unavailable, stale data and status transition 409 handling.
- [ ] Verify the dashboard labels forecast fallback/live state and data freshness correctly.

Acceptance: one complete customer and one operations workflow demonstrated without manual Redis edits.

## Workstream G — QA, performance, security and release (P2)

- [ ] Add CI workflow for Python tests, compile checks and frontend production build.
- [ ] Add isolated Redis/Kafka integration tests and optional Docker end-to-end acceptance profile.
- [ ] Run load tests at staged rates, reporting throughput, p50/p95/p99 latency, errors, lag and resource usage.
- [ ] Test broker/consumer/stream worker restart and reconciliation.
- [ ] Add authentication/authorization for operations endpoints, tighten CORS, validate inputs, rate-limit sensitive operations and review secrets.
- [ ] Produce architecture, data dictionary, runbook, demo script, known limitations and evidence pack.

Acceptance: reproducible green tests and explicit measured results. Production claims remain out of scope until security and deployment controls are implemented.

## Known verified limitations from the develop status report

- The demand model MAE (0.3062) is worse than the recent-four-hour baseline (0.2586); the baseline remains selected.
- The latest forecast summary had 0 live rows and 24,000 historical fallback rows.
- Automated restocking is disabled.
- ETA metrics are measured against synthetic simulator labels.
- 5,000 events/sec and p95 below 3 seconds are targets, not verified results.
- The known order has API acceptance and likely Kafka publication evidence, but the exact event-to-Spark-to-Redis correlation is not yet recorded.

## Branch and merge policy

- Keep `develop` as the integration branch.
- Work on feature branches, run focused tests, and open reviewable PRs.
- Do not overwrite or reset live demo state without an explicit recovery plan.
- Merge only after the relevant acceptance criteria are evidenced.
