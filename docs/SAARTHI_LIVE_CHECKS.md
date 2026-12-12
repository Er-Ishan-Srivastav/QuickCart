# Saarthi live checks — QuickCart

This document describes the live telemetry integration on branch
feature/saarthi-live-telemetry. The beacon reports measured values; it does
not synthesize success values. A grader checkbox only passes after the grader
observes its actual criteria over the required duration.

## 1. Configure the beacon

1. Open the Saarthi grader page and choose **Create a new beacon key**.
2. Copy the generated key immediately. Generating another key replaces the
   previous one.
3. Copy .env.example to .env and set:
   - SAARTHI_API_KEY: the publishable apikey value supplied by Saarthi.
   - SAARTHI_BEACON_KEY: the newly generated beacon key.
   - SAARTHI_HACK=1 and SAARTHI_TEAM=5.
4. Never commit .env, either key, or a beacon request dump.

The saarthi-beacon Compose service posts the exact hack_beacon envelope every
10 seconds. Network failures are logged; application order processing does not
depend on Saarthi availability.

## 2. Start the system

~~~bash
cp .env.example .env
# Edit .env and add SAARTHI_API_KEY and SAARTHI_BEACON_KEY.

docker compose -f infra/docker-compose.yml up -d --build
docker compose -f infra/docker-compose.yml --profile streaming up -d --build spark-stream spark-aggregations
docker compose -f infra/docker-compose.yml --profile ui up -d --build frontend
docker compose -f infra/docker-compose.yml --profile grading up -d --build saarthi-beacon
~~~

Bootstrap reference data on a fresh Redis volume before starting the simulator:

~~~bash
docker compose -f infra/docker-compose.yml --profile init run --rm bootstrap
~~~

Run the scheduled historical/live Gold jobs (runs once on start, then every
BATCH_INTERVAL_SECONDS, default 24 hours):

~~~bash
docker compose -f infra/docker-compose.yml --profile scheduler up -d --build batch-scheduler
~~~

Or run batch ETL once:

~~~bash
make batch
~~~

## 3. Metric definitions and provenance

| Saarthi field | QuickCart measurement |
|---|---|
| sim_eps | Simulator event count rate. Direct Kafka simulator events count after broker ACK; API mode counts accepted simulated orders plus acknowledged rider events. |
| kafka_eps | Kafka-acknowledged records/sec from the outbox publisher and direct Kafka simulator. |
| partitions | Minimum actual partition count among order_event, inventory_event, rider_location, order_status, and quickcart_alerts, retrieved from Kafka metadata. |
| stream_eps | Valid, topic-contract-checked, event-ID-deduplicated Spark aggregation records/sec written to the Redis hot store. |
| lag | Operational Kafka consumer-group lag from its current assignment and end offsets. |
| hot_writes_ps | Redis mutating command invocations/sec from INFO commandstats. A Lua EVAL/EVALSHA counts as one command invocation, not the number of internal Redis writes. |
| ai_scored_ps | Rate of successful order ETA scoring calls. |
| ai_p95_ms | Nearest-rank P95 of the most recent 500 ETA scoring latency samples. |
| e2e_p95_ms | Rolling P95 estimate of event-time-to-Spark-batch/Redis-hot-store latency. It includes event age at processing time; it is not the browser rendering latency. |
| ws_clients | Active WebSocket connections tracked in Redis with expiry and disconnect cleanup. |
| gold_rows | Actual row totals written to historical and live Gold outputs, summed from persisted batch metrics. |
| dq_checks | Actual passed data-quality checks recorded by the batch jobs. |
| produced_total | Cumulative Kafka-acknowledged records counted by the outbox publisher and simulator. |
| processed_total | Cumulative records committed by the Spark Bronze stream. |

Counters are sampled as deltas over monotonic elapsed time. The initial rate
sample after beacon startup is zero because a prior sample does not exist.

## 4. Event simulator modes

simulator/quickcart_simulator.py has two modes:

- api: calls the QuickCart order API, exercises basket reservation and ETA
  scoring, and emits rider/inventory telemetry.
- kafka: sends canonical order_event, inventory_event, and rider_location
  envelopes directly to Kafka for stream-throughput tests. Defaults inject 2%
  late events (up to 10 minutes), 1% duplicate sends (same event_id and payload),
  and 2% harmless noise fields. Late events remain within the configured
  15-minute Spark watermark by default.

Staged tests (run with services and beacon already running):

~~~bash
make sim100       # 100 logical events/sec for 60 seconds
make sim1000      # 1,000 logical events/sec for 5 minutes
make sim5000      # 5,000 logical events/sec for 10 minutes
~~~

The simulator prints its achieved logical rate. Saarthi's sim_eps and kafka_eps
use broker acknowledgements, so these can be lower than the requested rate if
the producer cannot sustain the load. The 5,000 EPS run is resource intensive;
monitor broker, Spark, Redis, Docker memory and Kafka lag. Do not run the stages
concurrently.

## 5. Broker and worker recovery

An opt-in test stops one Kafka broker, generates events while it is unavailable,
restarts the broker, then stops and restarts the Bronze Spark worker while
additional events are produced. It compares broker-acknowledged counter deltas
with Bronze-processed deltas after recovery.

~~~bash
bash scripts/run_fault_recovery_check.sh
~~~

Defaults are 100 EPS for 30 seconds per fault. Adjust only when the local
environment has sufficient capacity:

~~~bash
RECOVERY_TEST_RATE=250 RECOVERY_TEST_DURATION=60 bash scripts/run_fault_recovery_check.sh
~~~

The script has a trap to restart a stopped broker/worker on interruption. It
requires the existing Compose stack, persistent Kafka volumes and an active
Bronze stream. This is a functional recovery check; the final rubric still
requires a judge-visible failure/recovery demonstration with no missing event
IDs, not just a successful script exit.

## 6. Verify beacon and runtime evidence

~~~bash
curl -fsS http://localhost:8000/api/v1/ops/saarthi | python -m json.tool
docker compose -f infra/docker-compose.yml --profile grading logs --tail=100 saarthi-beacon
docker compose -f infra/docker-compose.yml ps
docker compose -f infra/docker-compose.yml exec -T redis redis-cli GET qc:telemetry:produced_total
docker compose -f infra/docker-compose.yml exec -T redis redis-cli GET qc:telemetry:processed_total
docker compose -f infra/docker-compose.yml exec -T redis redis-cli GET qc:metrics:consumer_lag
~~~

A successful HTTP response from Saarthi proves beacon delivery, not milestone
completion. Milestones require measured rates, duration, p95 latency, lag and
fault recovery to satisfy the grader's criteria.

## 7. Current acceptance status

Instrumentation and test tooling are implemented on this feature branch.
**The live thresholds are not yet claimed as passed.** The following evidence
must be captured from actual runtime runs:

| Check | Required evidence |
|---|---|
| Event simulator | >=100 acknowledged simulator events/sec sustained for 1 minute, including late/duplicate/noise behaviour. |
| Kafka ingestion | actual partition metadata >=3 per required topic; broker ACK rate, ISR and durability observed. |
| Stream ETL | valid/invalid counters, dedupe behaviour, reference-enriched window rows and late-event handling. |
| Batch ETL | scheduled run completes, Silver/Gold row counts and DQ results persisted. |
| Hot + cold storage | Redis live writes plus Parquet Bronze/Silver/Gold files; read/write latency measured. |
| AI real-time + batch | ETA p95 <500ms from live samples and a versioned batch model/analysis with reproducible training metadata. |
| Two live frontend views | customer and operations views demonstrated with push updates; polling-only updates do not qualify as push. |
| Checkpoint 1 | architecture/schema evidence and simulator records in Kafka. |
| Checkpoint 2 | correlated event reaches Redis hot-store; AI scoring remains on the API path. |
| Checkpoint 3 | >=1,000 end-to-end EPS for 5 minutes with measured rate, lag and latency. |
| Final | >=5,000 EPS for 10 minutes, end-to-end P95 <3s, AI P95 <500ms, and broker/worker recovery with event-ID reconciliation and no data loss. |

The React application exposes separate customer and operations routes at
/customer and /ops, with / retaining the combined overview. Both views connect
to the same WebSocket event stream: order and inventory events refresh current
state, and rider position events update the fleet view. A 60-second polling
fallback remains for resilience. The two views are routes in one React
application, not independently deployed frontends.

The current ETA model is trained on synthetic simulator labels. The demand model
is not selected for online blending because the recent-four-hour baseline
performed better on the recorded held-out test. These modelling limitations
must be disclosed in the demo.
