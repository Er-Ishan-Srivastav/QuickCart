# QuickCart resilience test runbook

**Owner:** Kshitij — QA & Reliability  
**Status before integration:** Runbook prepared; failure injection is **NOT RUN**.

## Safety preconditions

1. Obtain explicit approval from Ishan and use only an isolated local/staging stack that the team owns.
2. Record the deployed commit, environment, broker topology, replication factor, Spark worker count, checkpoint path, sink type and test time.
3. Confirm no teammate is using the target stack for development or a demo.
4. Confirm the platform owner has supplied the exact failure-injection command and rollback/recovery command.
5. Capture baseline producer rate, consumer lag, processed counts, checkpoint state and sink reconciliation before injection.
6. Define a stop condition and a maximum test duration before starting.

**Never kill a broker, container, worker or process that you did not start or do not own. Do not invent a failure command.**

## Scenario R-001 — Kafka broker failure

**Status:** NOT RUN until the platform owner publishes a replicated broker setup and an approved injection command.

- Preconditions: broker replication configured; topic replication/ISR state recorded; producer and consumer healthy; test event IDs recorded; a recovery command is available.
- Injection: use only the command supplied by Ishan. Record the exact command and the broker that was stopped.
- Observe: producer errors/retries, broker availability, under-replicated partitions, ISR changes, consumer lag, time to recover and whether messages are lost or duplicated.
- Verify after recovery: all expected event IDs are present or accounted for; duplicate handling is correct; stream aggregates reconcile to the input event set; no silent data loss is observed.
- Evidence: timestamps, command, before/after broker status, producer logs, consumer lag, event-ID reconciliation and final status.

## Scenario R-002 — Spark stream-worker failure

**Status:** NOT RUN until the platform owner publishes the Spark deployment and an approved worker failure command.

- Preconditions: checkpointing enabled at a persistent path; restart policy understood; output sink's idempotency behaviour documented; input event IDs and pre-failure progress captured.
- Injection: use only the command supplied by Ishan to stop one designated worker/executor/process.
- Observe: job status, restart time, checkpoint recovery, input offsets, watermark/state restoration, processing lag and sink write errors.
- Verify after recovery: processing resumes from the expected checkpoint/offset; no duplicate side effects occur; aggregates reconcile; no event is silently lost.
- Evidence: checkpoint location and metadata (do not modify it manually), job logs, offsets, lag timeline and output reconciliation.

## Result recording template

| Field | Value |
|---|---|
| Scenario ID | R-001 / R-002 |
| Environment / commit | NOT RECORDED |
| Approved by | NOT RECORDED |
| Injection command source | Must be supplied by Ishan |
| Start/end timestamp | NOT RUN |
| Baseline lag / throughput | NOT RUN |
| Recovery time | NOT RUN |
| Event loss / duplicates | NOT RUN |
| Reconciliation result | NOT RUN |
| Final status | NOT RUN |
| Evidence location | tests/reports/ (generated locally) |

## Pass criteria

A scenario can be marked PASS only when the approved failure has actually been injected, the service recovers within the team's agreed recovery objective, expected events are accounted for, duplicate side effects are absent, and sink/output reconciliation passes. Until recovery objectives and capacity assumptions are agreed, report the scenario as NOT RUN rather than inventing a threshold.
