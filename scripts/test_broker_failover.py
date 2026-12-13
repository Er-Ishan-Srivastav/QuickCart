"""Live Kafka Broker-Kill Zero-Data-Loss Proof (RF=3, min.insync.replicas=2).

Runs inside the `api` container while the host stops `infra-kafka2-1` mid-stream:
    (sleep 4 && docker stop infra-kafka2-1) &
    docker compose --env-file .env -f infra/docker-compose.yml exec -T api \
      python -m scripts.test_broker_failover
    docker start infra-kafka2-1
"""
import json
import socket
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

ALL_BROKERS = ["kafka1:9092", "kafka2:9092", "kafka3:9092"]
SURVIVING_BROKERS = ["kafka1:9092", "kafka3:9092"]
TOPIC = "order_event"
TOTAL_PROBES = 200


def _broker_up(host: str, port: int = 9092) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


def main():
    run_id = f"FAILOVER-{uuid.uuid4().hex[:8].upper()}"
    expected_ids = [f"{run_id}-{i:04d}" for i in range(TOTAL_PROBES)]
    print(f"[{run_id}] Recording starting offsets on {TOPIC}...", flush=True)

    probe_consumer = KafkaConsumer(bootstrap_servers=ALL_BROKERS, consumer_timeout_ms=5000)
    parts = probe_consumer.partitions_for_topic(TOPIC)
    tps = [TopicPartition(TOPIC, p) for p in sorted(parts)]
    start_offsets = probe_consumer.end_offsets(tps)
    probe_consumer.close()

    producer = KafkaProducer(
        bootstrap_servers=ALL_BROKERS,
        value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode(),
        acks="all",
        retries=20,
        enable_idempotence=True,
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=15000,
    )

    failures = 0
    broker_seen_down = False
    t0 = time.monotonic()

    print(f"[{run_id}] Streaming {TOTAL_PROBES} acks=all probes across live broker kill...", flush=True)
    for idx, pid in enumerate(expected_ids):
        if idx in (80, 120, 160, 195) and not broker_seen_down:
            if not _broker_up("kafka2", 9092):
                broker_seen_down = True
                print(f"[{run_id}] Confirmed kafka2:9092 is DOWN at probe #{idx} — continuing writes on kafka1+kafka3!", flush=True)

        payload = {
            "event_id": pid,
            "event_type": "failover_probe",
            "schema_version": 1,
            "event_time": datetime.now(timezone.utc).isoformat(),
            "producer": "quickcart-failover-proof",
            "entity_id": pid,
            "payload": {"order_id": pid, "store_id": "DS001", "sku_id": "SKU0001", "quantity": 1, "cart_value": 100.0},
        }
        try:
            producer.send(TOPIC, value=payload, key=pid.encode()).get(timeout=20)
        except Exception as exc:
            failures += 1
            print(f"[{run_id}] Send error for {pid}: {exc}", flush=True)

        time.sleep(0.06)  # Spread 200 probes over ~14s so host `docker stop` lands squarely mid-stream

    producer.flush(timeout=30)
    producer.close()

    if not _broker_up("kafka2", 9092):
        broker_seen_down = True

    print(f"[{run_id}] Verifying all {TOTAL_PROBES} probes from surviving brokers ({SURVIVING_BROKERS}) while kafka2 is DOWN...", flush=True)
    verifier = KafkaConsumer(
        bootstrap_servers=SURVIVING_BROKERS,
        value_deserializer=lambda b: json.loads(b.decode()),
        consumer_timeout_ms=6000,
    )
    verifier.assign(tps)
    for tp in tps:
        verifier.seek(tp, start_offsets[tp])

    found = set()
    for msg in verifier:
        eid = (msg.value or {}).get("event_id", "")
        if eid.startswith(run_id):
            found.add(eid)
        if len(found) >= TOTAL_PROBES:
            break
    verifier.close()

    missing = sorted(set(expected_ids) - found)
    result = {
        "run_id": run_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "killed_broker": "infra-kafka2-1",
        "broker_confirmed_down_during_run": broker_seen_down,
        "probes_sent": TOTAL_PROBES,
        "send_failures": failures,
        "probes_verified_with_broker_down": len(found),
        "missing_count": len(missing),
        "zero_data_loss": len(missing) == 0 and failures == 0 and broker_seen_down,
        "elapsed_seconds": round(time.monotonic() - t0, 2),
    }
    out = Path("/app/artifacts/failover_proof.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2), flush=True)


if __name__ == "__main__":
    main()
