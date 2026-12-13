"""Kafka topic setup and event publishing."""

from __future__ import annotations

import json
import logging
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from .data import load_reference_data
from .events import build_order_events, build_rider_location_event

LOGGER = logging.getLogger("quickcart.simulator")
TOPICS = ("order_event", "inventory_event", "rider_location")


def ensure_topics(brokers: str) -> None:
    """Create input topics with three partitions and verify their metadata.

    kafka-python 2.x returns a CreateTopicsResponse object with a topic_errors
    attribute; it is not a mapping of futures.
    """
    admin = KafkaAdminClient(
        bootstrap_servers=brokers.split(","),
        client_id="quickcart-simulator-admin",
        request_timeout_ms=30000,
    )
    try:
        response = admin.create_topics(
            new_topics=[
                NewTopic(name=topic, num_partitions=3, replication_factor=1)
                for topic in TOPICS
            ],
            timeout_ms=30000,
            validate_only=False,
        )

        # Entries are (topic, error_code, error_message) on modern protocol
        # versions; older versions may omit error_message.
        for entry in response.topic_errors:
            topic_name, error_code, *details = entry
            error_message = details[0] if details else ""
            if error_code == 0:
                LOGGER.info("Created topic %s with 3 partitions", topic_name)
            elif error_code == TopicAlreadyExistsError.errno:
                LOGGER.info("Topic %s already exists", topic_name)
            else:
                raise RuntimeError(
                    f"Could not create Kafka topic {topic_name!r}: "
                    f"error_code={error_code}, message={error_message or 'unknown broker error'}"
                )

        descriptions = admin.describe_topics(list(TOPICS))
        described = {item.get("topic"): item for item in descriptions}
        for topic in TOPICS:
            description = described.get(topic)
            if description is None:
                raise RuntimeError(f"Kafka topic {topic!r} was not visible after creation.")
            partitions = description.get("partitions", [])
            if description.get("error_code", 0) != 0:
                raise RuntimeError(
                    f"Kafka returned an error describing topic {topic!r}: "
                    f"{description.get('error')}"
                )
            if len(partitions) < 3:
                raise RuntimeError(
                    f"Kafka topic {topic} has {len(partitions)} partition(s); "
                    "at least 3 are required."
                )
            LOGGER.info("Verified topic %s with %d partitions", topic, len(partitions))
    finally:
        admin.close()


def publish_events(
    data_dir: str,
    brokers: str = "localhost:9092",
    events_per_second: float = 5.0,
    duration_seconds: int = 60,
    seed: int = 42,
    rider_update_every: int = 5,
) -> dict:
    if events_per_second <= 0 or duration_seconds <= 0 or rider_update_every <= 0:
        raise ValueError("Rate, duration and rider update interval must all be positive")

    data = load_reference_data(data_dir)
    rng = random.Random(seed)
    ensure_topics(brokers)

    producer = KafkaProducer(
        bootstrap_servers=brokers.split(","),
        client_id="quickcart-simulator",
        acks="all",
        retries=5,
        linger_ms=10,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
    )
    counters = {"order_event": 0, "inventory_event": 0, "rider_location": 0}
    start = time.monotonic()
    deadline = start + duration_seconds
    interval = 1.0 / events_per_second
    next_tick = start
    order_number = 0
    rider_number = 0
    riders = [f"RDR{number:03d}" for number in range(1, 21)]

    LOGGER.info(
        "Publishing %.2f order batches/sec for %d seconds",
        events_per_second,
        duration_seconds,
    )
    try:
        while time.monotonic() < deadline:
            order_number += 1
            event_time = datetime.now(timezone.utc)
            order_event, inventory_events, _store = build_order_events(
                data, rng, order_number, event_time
            )
            producer.send(
                "order_event",
                key=order_event["payload"]["order_id"],
                value=order_event,
            )
            counters["order_event"] += 1

            for inventory_event in inventory_events:
                payload = inventory_event["payload"]
                producer.send(
                    "inventory_event",
                    key=f'{payload["store_id"]}:{payload["sku_id"]}',
                    value=inventory_event,
                )
                counters["inventory_event"] += 1

            if order_number % rider_update_every == 0:
                rider_id = riders[rider_number % len(riders)]
                rider_number += 1
                rider_event = build_rider_location_event(data, rng, rider_id, event_time)
                producer.send("rider_location", key=rider_id, value=rider_event)
                counters["rider_location"] += 1

            producer.flush(timeout=15)
            next_tick += interval
            sleep_for = next_tick - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)
            else:
                next_tick = time.monotonic()
    finally:
        producer.flush(timeout=15)
        producer.close(timeout=15)

    counters["total_records"] = sum(counters.values())
    counters["order_batches"] = order_number
    LOGGER.info("Publishing complete: %s", counters)
    return counters
