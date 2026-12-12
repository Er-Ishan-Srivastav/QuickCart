"""Create QuickCart Kafka topics using kafka-python's synchronous admin API."""

import time
from typing import Dict

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from services.config import settings

TOPICS: Dict[str, int] = {
    "order_event": 12,
    "inventory_event": 12,
    "rider_location": 12,
    "order_status": 6,
    "quickcart_alerts": 3,
}
REPLICATION_FACTOR = 3


def connect_admin() -> KafkaAdminClient:
    """Wait for the Kafka cluster and return an admin client."""
    last_error = None
    for _attempt in range(60):
        try:
            return KafkaAdminClient(
                bootstrap_servers=settings.kafka_servers,
                client_id="quickcart-topic-bootstrap",
                request_timeout_ms=10_000,
                api_version_auto_timeout_ms=5_000,
            )
        except Exception as exc:  # broker startup can surface different connection errors
            last_error = exc
            time.sleep(2)
    raise RuntimeError(f"Kafka did not become available: {last_error}")


def main() -> None:
    admin = connect_admin()
    try:
        existing = set(admin.list_topics())

        for name, partitions in TOPICS.items():
            if name in existing:
                print(f"exists: {name}")
                continue

            topic = NewTopic(
                name=name,
                num_partitions=partitions,
                replication_factor=REPLICATION_FACTOR,
            )
            try:
                # kafka-python's create_topics is synchronous and returns a
                # CreateTopicsResponse object; it does not return a dict of futures.
                admin.create_topics([topic], validate_only=False)
                print(f"created: {name}")
            except TopicAlreadyExistsError:
                # Safe on a repeat run or if another initializer won the race.
                print(f"already exists: {name}")

        final_topics = set(admin.list_topics())
        missing = sorted(set(TOPICS) - final_topics)
        if missing:
            raise RuntimeError(f"Kafka topics missing after initialization: {missing}")

        print("topic initialization successful")
        print("topics:", ", ".join(sorted(TOPICS)))
    finally:
        admin.close()


if __name__ == "__main__":
    main()
