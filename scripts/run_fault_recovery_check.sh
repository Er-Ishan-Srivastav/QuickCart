#!/usr/bin/env bash
set -Eeuo pipefail

COMPOSE=(docker compose -f infra/docker-compose.yml)
RATE="${RECOVERY_TEST_RATE:-100}"
DURATION="${RECOVERY_TEST_DURATION:-30}"
CATCHUP_TIMEOUT="${RECOVERY_CATCHUP_TIMEOUT:-300}"
EXPECTED_EVENTS=$((RATE * DURATION))
BROKER_STOPPED=0
STREAM_STOPPED=0
BASE_PROCESSED=0

redis_value() {
  local key="$1"
  local value
  value="$("${COMPOSE[@]}" exec -T redis redis-cli --raw GET "$key" 2>/dev/null || true)"
  printf '%s' "${value:-0}"
}

counter_delta() {
  local key="$1" before="$2" after
  after="$(redis_value "$key")"
  printf '%s' "$((after - before))"
}

restore_services() {
  if [[ "$BROKER_STOPPED" -eq 1 ]]; then
    echo "Restoring kafka3..."
    "${COMPOSE[@]}" start kafka3 >/dev/null || true
  fi
  if [[ "$STREAM_STOPPED" -eq 1 ]]; then
    echo "Restoring spark-stream..."
    "${COMPOSE[@]}" start spark-stream >/dev/null || true
  fi
}
trap restore_services EXIT INT TERM

wait_for_broker() {
  local attempt
  for attempt in $(seq 1 60); do
    if MSYS_NO_PATHCONV=1 "${COMPOSE[@]}" exec -T kafka1 \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --list >/dev/null 2>&1 \
      && MSYS_NO_PATHCONV=1 "${COMPOSE[@]}" exec -T kafka2 \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka2:9092 --list >/dev/null 2>&1 \
      && MSYS_NO_PATHCONV=1 "${COMPOSE[@]}" exec -T kafka3 \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka3:9092 --list >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "Kafka cluster did not recover within 120 seconds." >&2
  return 1
}

produce_test_events() {
  echo "Producing ${EXPECTED_EVENTS} logical events at ${RATE} EPS for ${DURATION}s..."
  "${COMPOSE[@]}" --profile demo run --rm --no-deps simulator \
    python simulator/quickcart_simulator.py \
      --mode kafka --rate "$RATE" --duration "$DURATION" \
      --late-rate 0.01 --duplicate-rate 0.01 --noise-rate 0.01
}

wait_for_bronze_catchup() {
  local expected="$1"
  local attempt processed delta=0
  for attempt in $(seq 1 "$CATCHUP_TIMEOUT"); do
    processed="$(redis_value qc:telemetry:processed_total)"
    delta=$((processed - BASE_PROCESSED))
    if [[ "$delta" -ge "$expected" ]]; then
      echo "Bronze caught up: ${delta} processed records for ${expected} broker-acked records."
      return 0
    fi
    sleep 1
  done
  echo "Bronze did not catch up: expected at least ${expected}, last observed ${delta}." >&2
  return 1
}

echo "Checking service baseline..."
"${COMPOSE[@]}" ps kafka1 kafka2 kafka3 redis spark-stream spark-aggregations
wait_for_broker

echo
echo "=== TEST 1: SINGLE KAFKA BROKER FAILURE ==="
BASE_PRODUCED="$(redis_value qc:telemetry:produced_total)"
BASE_PROCESSED="$(redis_value qc:telemetry:processed_total)"
"${COMPOSE[@]}" stop kafka3
BROKER_STOPPED=1
produce_test_events
"${COMPOSE[@]}" start kafka3
BROKER_STOPPED=0
wait_for_broker

BROKER_DELTA="$(counter_delta qc:telemetry:produced_total "$BASE_PRODUCED")"
if [[ "$BROKER_DELTA" -lt $((EXPECTED_EVENTS * 95 / 100)) ]]; then
  echo "Broker test under-produced: ${BROKER_DELTA}/${EXPECTED_EVENTS} ACKed." >&2
  exit 1
fi
wait_for_bronze_catchup "$BROKER_DELTA"

echo
echo "=== TEST 2: BRONZE SPARK WORKER INTERRUPTION ==="
BASE_PRODUCED="$(redis_value qc:telemetry:produced_total)"
BASE_PROCESSED="$(redis_value qc:telemetry:processed_total)"
"${COMPOSE[@]}" stop spark-stream
STREAM_STOPPED=1
produce_test_events
"${COMPOSE[@]}" start spark-stream
STREAM_STOPPED=0

WORKER_DELTA="$(counter_delta qc:telemetry:produced_total "$BASE_PRODUCED")"
if [[ "$WORKER_DELTA" -lt $((EXPECTED_EVENTS * 95 / 100)) ]]; then
  echo "Worker test under-produced: ${WORKER_DELTA}/${EXPECTED_EVENTS} ACKed." >&2
  exit 1
fi
wait_for_bronze_catchup "$WORKER_DELTA"

echo
echo "FAULT-RECOVERY CHECK PASSED"
echo "broker_acknowledged_during_broker_test=${BROKER_DELTA}"
echo "bronze_processed_after_broker_recovery>=${BROKER_DELTA}"
echo "broker_acknowledged_during_worker_test=${WORKER_DELTA}"
echo "bronze_processed_after_worker_recovery>=${WORKER_DELTA}"
