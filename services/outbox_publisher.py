"""Reliable batched Redis Streams -> Kafka publisher.

A Redis outbox record is acknowledged only after Kafka confirms the write.
A crash between the Kafka ack and Redis XACK can cause replay; event_id is the
stable deduplication key for downstream consumers.
"""
import json
import time
from kafka import KafkaProducer
from services.config import settings
from services.redis_client import get_redis

GROUP = "kafka-publishers"
NAME = "publisher-1"
STREAM = "qc:outbox"
BATCH_SIZE = 500


def main():
    r = get_redis()
    r.ping()
    try:
        r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except Exception as exc:
        if "BUSYGROUP" not in str(exc):
            raise

    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_servers,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode(),
        acks="all", retries=10, enable_idempotence=True,
        max_in_flight_requests_per_connection=1,
        linger_ms=10, batch_size=65536, compression_type="gzip",
    )

    def acknowledge(message_id: str):
        # Count only after Kafka has acknowledged the record. Keep XACK and
        # telemetry updates atomic so the counters cannot diverge on Redis errors.
        pipe = r.pipeline(transaction=True)
        pipe.xack(STREAM, GROUP, message_id)
        pipe.incr("qc:metrics:kafka_published")
        pipe.incr("qc:telemetry:produced_total")
        pipe.execute()

    while True:
        messages = []
        try:
            claimed = r.xautoclaim(STREAM, GROUP, NAME, min_idle_time=30000, start_id="0-0", count=BATCH_SIZE)
            messages.extend(claimed[1] if claimed else [])
        except Exception as exc:
            print(f"outbox pending recovery warning: {exc}", flush=True)

        if len(messages) < BATCH_SIZE:
            batches = r.xreadgroup(GROUP, NAME, {STREAM: ">"}, count=BATCH_SIZE-len(messages), block=1000)
            for _, batch in batches:
                messages.extend(batch)

        for message_id, fields in messages:
            try:
                value = json.loads(fields["value"])
                key = str(value.get("entity_id") or value.get("order_id") or "").encode()
                future = producer.send(fields["topic"], value=value, key=key)
                future.add_callback(lambda _metadata, mid=message_id: acknowledge(mid))
                future.add_errback(lambda exc, mid=message_id: print(f"Kafka publish failed for {mid}: {exc}", flush=True))
            except Exception as exc:
                print(f"outbox send failed {message_id}: {exc}", flush=True)
        if messages:
            producer.flush(timeout=30)


if __name__ == "__main__":
    main()
