"""Generate QuickCart API traffic or high-rate canonical Kafka events.

The kafka mode is the throughput/ETL acceptance simulator. It publishes real
order_event and inventory_event contracts (plus optional rider telemetry),
with configurable late, duplicate and noisy events. The api mode exercises
order orchestration and real-time ETA scoring.
"""
import argparse
import csv
import json
import random
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from kafka import KafkaProducer

from services.config import settings
from services.events import event_envelope
from services.redis_client import get_redis


class CounterBuffer:
    """Batch Redis counter increments so telemetry does not dominate throughput."""

    def __init__(self, redis_client):
        self.redis = redis_client
        self.lock = threading.Lock()
        self.kafka_acked = 0
        self.simulator_events = 0
        self.failures = 0

    def on_ack(self, _metadata):
        with self.lock:
            self.kafka_acked += 1
            self.simulator_events += 1

    def on_error(self, _error):
        with self.lock:
            self.failures += 1

    def api_order_accepted(self):
        # The order is now in the application outbox. Kafka acknowledgement is
        # counted separately by services.outbox_publisher after broker ACK.
        with self.lock:
            self.simulator_events += 1

    def flush(self):
        with self.lock:
            kafka_acked = self.kafka_acked
            simulator_events = self.simulator_events
            failures = self.failures
            self.kafka_acked = 0
            self.simulator_events = 0
            self.failures = 0
        if not (kafka_acked or simulator_events or failures):
            return
        pipe = self.redis.pipeline(transaction=False)
        if kafka_acked:
            pipe.incrby("qc:telemetry:produced_total", kafka_acked)
        if simulator_events:
            pipe.incrby("qc:telemetry:simulator_produced_total", simulator_events)
        if failures:
            pipe.incrby("qc:telemetry:producer_failures_total", failures)
        pipe.execute()


def rows(path):
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def load_reference_data():
    root = Path(settings.dataset_dir)
    stores = rows(root / "dark_stores.csv")
    capacity = rows(root / "store_sku_capacity.csv")
    skus = rows(root / "sku_catalogue.csv")
    by_store = {store["store_id"]: [] for store in stores}
    for row in capacity:
        if row["assortment_active_flag"] in {"1", "True", "true"}:
            by_store[row["store_id"]].append(row["sku_id"])
    return stores, by_store, {sku["sku_id"]: sku for sku in skus}


def apply_event_variation(event, rng, late_rate, late_max_seconds, noise_rate):
    if rng.random() < late_rate:
        delay = rng.uniform(1, max(1, late_max_seconds))
        event["event_time"] = (
            datetime.now(timezone.utc) - timedelta(seconds=delay)
        ).isoformat()
        event["late_injected"] = True
    if rng.random() < noise_rate:
        event["payload"]["simulator_noise"] = {
            "measurement_jitter": round(rng.uniform(-0.25, 0.25), 4),
            "noise_sample": round(rng.random(), 5),
        }
    return event


def publish_event(producer, counters, topic, key, event, rng, duplicate_rate):
    future = producer.send(topic, value=event, key=str(key).encode("utf-8"))
    future.add_callback(counters.on_ack)
    future.add_errback(counters.on_error)

    # Re-publish the same event_id and payload to exercise downstream
    # idempotency/deduplication. This duplicate is intentionally not mutated.
    if rng.random() < duplicate_rate:
        duplicate = producer.send(topic, value=event, key=str(key).encode("utf-8"))
        duplicate.add_callback(counters.on_ack)
        duplicate.add_errback(counters.on_error)


def make_kafka_event(kind, stores, by_store, sku_by_id, rng, late_rate, late_max_seconds, noise_rate):
    store = rng.choice(stores)
    store_id = store["store_id"]
    eligible = by_store[store_id]
    sku_id = rng.choice(eligible)

    if kind == "order":
        order_id = f"QC-SIM-{uuid.uuid4().hex[:12].upper()}"
        quantity = rng.randint(1, 3)
        item = {"sku_id": sku_id, "quantity": quantity}
        price = float(sku_by_id[sku_id].get("list_price_inr", 0))
        payload = {
            "order_id": order_id,
            "customer_id": f"CUS-SIM-{rng.randint(1, 100000):06d}",
            "selected_store_id": store_id,
            "items": [item],
            "cart_value": round(price * quantity, 2),
            "status": "accepted",
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        event = event_envelope("order_placed", order_id, payload, "quickcart-simulator")
        topic, key = "order_event", order_id
    elif kind == "inventory":
        entity_id = f"{store_id}:{sku_id}"
        payload = {
            "store_id": store_id,
            "sku_id": sku_id,
            # Positive restock adjustments are safe for this demo stream and
            # still exercise the operational inventory consumer.
            "quantity_delta": rng.randint(1, 2),
            "reason": "simulator_restock",
        }
        event = event_envelope("inventory_adjustment", entity_id, payload, "quickcart-simulator")
        topic, key = "inventory_event", entity_id
    else:
        rider_id = f"RDR-SIM-{rng.randint(1, 500):04d}"
        payload = {
            "rider_id": rider_id,
            "lat": float(store["latitude"]) + rng.uniform(-0.012, 0.012),
            "lon": float(store["longitude"]) + rng.uniform(-0.012, 0.012),
            "speed_kmph": round(rng.uniform(0, 35), 1),
            "status": "available",
        }
        event = event_envelope("rider_position", rider_id, payload, "quickcart-simulator")
        topic, key = "rider_location", rider_id

    return topic, key, apply_event_variation(
        event, rng, late_rate, late_max_seconds, noise_rate
    )


def target_event_count(rate, duration):
    """Return an integer event target for a finite-duration simulator run."""
    if duration <= 0:
        return None
    # rate is a float argparse value; keep the loop bound integral for range().
    return max(1, int(rate * duration))


def run_kafka_mode(args, stores, by_store, sku_by_id, producer, counters, rng):
    target = target_event_count(args.rate, args.duration)
    generated = 0
    start = time.monotonic()
    last_flush = start
    last_report = start
    weights = [args.order_share, args.inventory_share, args.rider_share]
    kinds = ["order", "inventory", "rider"]

    while target is None or generated < target:
        elapsed = time.monotonic() - start
        if args.duration and elapsed >= args.duration:
            break
        expected = int(elapsed * args.rate) + 1
        if target is not None:
            expected = min(target, expected)
        due = min(1000, max(0, expected - generated))
        if due == 0:
            time.sleep(0.001)
            continue

        for _ in range(due):
            kind = rng.choices(kinds, weights=weights, k=1)[0]
            topic, key, event = make_kafka_event(
                kind, stores, by_store, sku_by_id, rng,
                args.late_rate, args.late_max_seconds, args.noise_rate,
            )
            publish_event(
                producer, counters, topic, key, event, rng, args.duplicate_rate
            )
            generated += 1
            if target is not None and generated >= target:
                break

        now = time.monotonic()
        if now - last_flush >= 0.5:
            producer.flush(timeout=10)
            counters.flush()
            last_flush = now
        if now - last_report >= 5:
            print(json.dumps({
                "mode": "kafka",
                "logical_events": generated,
                "target_events": target,
                "elapsed_seconds": round(now - start, 2),
                "logical_eps": round(generated / max(now - start, 0.001), 2),
                "late_rate": args.late_rate,
                "duplicate_rate": args.duplicate_rate,
                "noise_rate": args.noise_rate,
            }), flush=True)
            last_report = now

    producer.flush(timeout=120)
    counters.flush()
    elapsed = time.monotonic() - start
    print(json.dumps({
        "mode": "kafka",
        "logical_events": generated,
        "elapsed_seconds": round(elapsed, 2),
        "logical_events_per_second": round(generated / max(elapsed, 0.001), 2),
        "note": "Saarthi sim_eps is based on broker-acknowledged simulator records, including duplicate sends.",
    }, indent=2), flush=True)


def run_api_mode(args, stores, by_store, sku_by_id, producer, counters, rng):
    riders = [f"RDR{i:03d}" for i in range(1, 101)]
    rider_home = {}
    rider_position = {}
    for index, rider_id in enumerate(riders):
        base = stores[index % len(stores)]
        position = {
            "lat": float(base["latitude"]) + rng.uniform(-0.006, 0.006),
            "lon": float(base["longitude"]) + rng.uniform(-0.006, 0.006),
        }
        rider_home[rider_id] = {
            "lat": float(base["latitude"]), "lon": float(base["longitude"])
        }
        rider_position[rider_id] = dict(position)
        event = event_envelope(
            "rider_position", rider_id,
            {"rider_id": rider_id, **position, "speed_kmph": 0, "status": "available"},
            "quickcart-simulator",
        )
        apply_event_variation(event, rng, args.late_rate, args.late_max_seconds, args.noise_rate)
        publish_event(producer, counters, "rider_location", rider_id, event, rng, args.duplicate_rate)
    producer.flush(timeout=15)
    counters.flush()

    rider_snapshot = {}
    last_rider_poll = 0.0
    accepted = 0
    start = time.monotonic()
    target = target_event_count(args.rate, args.duration)
    generated = 0
    last_flush = start

    while target is None or generated < target:
        elapsed = time.monotonic() - start
        if args.duration and elapsed >= args.duration:
            break
        expected = int(elapsed * args.rate) + 1
        if target is not None:
            expected = min(target, expected)
        due = min(20, max(0, expected - generated))
        if due == 0:
            time.sleep(0.001)
            continue

        for _ in range(due):
            store = rng.choice(stores)
            store_id = store["store_id"]
            basket = [
                {"sku_id": sku_id, "quantity": rng.randint(1, 3)}
                for sku_id in rng.sample(by_store[store_id], k=rng.randint(1, min(5, len(by_store[store_id]))))
            ]
            latitude = float(store["latitude"]) + rng.uniform(-0.012, 0.012)
            longitude = float(store["longitude"]) + rng.uniform(-0.012, 0.012)
            cart_value = sum(
                float(sku_by_id[item["sku_id"]]["list_price_inr"]) * item["quantity"]
                for item in basket
            )
            try:
                response = requests.post(
                    args.api.rstrip("/") + "/api/v1/orders",
                    json={
                        "customer_id": f"CUS-{rng.randint(1, 10000):05d}",
                        "customer_lat": latitude,
                        "customer_lon": longitude,
                        "items": basket,
                        "cart_value": round(cart_value, 2),
                        "rainfall_mm": rng.choice([0, 0, 0, 1, 4, 8]),
                    },
                    timeout=5,
                )
                if response.status_code == 201:
                    accepted += 1
                    counters.api_order_accepted()
                else:
                    print("order rejected", response.status_code, response.text[:200], flush=True)
            except requests.RequestException as exc:
                print("API unavailable", type(exc).__name__, flush=True)
            generated += 1

            if time.monotonic() - last_rider_poll >= 2:
                try:
                    rider_snapshot = {
                        item["rider_id"]: item
                        for item in requests.get(args.api.rstrip("/") + "/api/v1/riders", timeout=3).json()
                    }
                except (requests.RequestException, ValueError, KeyError):
                    pass
                last_rider_poll = time.monotonic()

            rider_id = rng.choice(riders)
            state = rider_snapshot.get(rider_id, {})
            position = rider_position[rider_id]
            assigned_order = state.get("assigned_order_id") if state.get("status") == "assigned" else None
            target_position = None
            if assigned_order:
                try:
                    order_response = requests.get(
                        args.api.rstrip("/") + f"/api/v1/orders/{assigned_order}", timeout=3
                    )
                    if order_response.ok:
                        order = order_response.json()
                        target_position = (float(order["customer_lat"]), float(order["customer_lon"]))
                except (requests.RequestException, KeyError, ValueError):
                    pass

            if target_position:
                position["lat"] += (target_position[0] - position["lat"]) * 0.25
                position["lon"] += (target_position[1] - position["lon"]) * 0.25
                rider_status = "assigned"
                speed = round(rng.uniform(12, 32), 1)
            else:
                home = rider_home[rider_id]
                position["lat"] += (home["lat"] - position["lat"]) * 0.15 + rng.uniform(-0.0003, 0.0003)
                position["lon"] += (home["lon"] - position["lon"]) * 0.15 + rng.uniform(-0.0003, 0.0003)
                rider_status = "available"
                speed = round(rng.uniform(0, 8), 1)

            rider_event = event_envelope(
                "rider_position", rider_id,
                {"rider_id": rider_id, "lat": position["lat"], "lon": position["lon"],
                 "speed_kmph": speed, "status": rider_status},
                "quickcart-simulator",
            )
            apply_event_variation(rider_event, rng, args.late_rate, args.late_max_seconds, args.noise_rate)
            publish_event(producer, counters, "rider_location", rider_id, rider_event, rng, args.duplicate_rate)

            if rng.random() < 0.08:
                sku_id = rng.choice(by_store[store_id])
                inventory_event = event_envelope(
                    "inventory_adjustment", f"{store_id}:{sku_id}",
                    {"store_id": store_id, "sku_id": sku_id,
                     "quantity_delta": rng.randint(1, 2), "reason": "simulator_restock"},
                    "quickcart-simulator",
                )
                apply_event_variation(inventory_event, rng, args.late_rate, args.late_max_seconds, args.noise_rate)
                publish_event(producer, counters, "inventory_event", f"{store_id}:{sku_id}",
                              inventory_event, rng, args.duplicate_rate)

        now = time.monotonic()
        if now - last_flush >= 0.5:
            producer.flush(timeout=10)
            counters.flush()
            last_flush = now

    producer.flush(timeout=120)
    counters.flush()
    elapsed = time.monotonic() - start
    print(json.dumps({
        "mode": "api",
        "accepted_orders": accepted,
        "order_attempts": generated,
        "elapsed_seconds": round(elapsed, 2),
        "accepted_orders_per_second": round(accepted / max(elapsed, 0.001), 2),
        "note": "This mode exercises API order orchestration and ETA scoring; use kafka mode for high-rate stream throughput.",
    }, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("api", "kafka"), default="api")
    parser.add_argument("--rate", type=float, default=settings.simulator_rate_per_sec)
    parser.add_argument("--duration", type=int, default=0, help="Run forever when zero")
    parser.add_argument("--api", default=settings.simulator_api_url)
    parser.add_argument("--seed", type=int, default=settings.simulator_seed)
    parser.add_argument("--late-rate", type=float, default=0.02)
    parser.add_argument("--late-max-seconds", type=int, default=600)
    parser.add_argument("--duplicate-rate", type=float, default=0.01)
    parser.add_argument("--noise-rate", type=float, default=0.02)
    parser.add_argument("--order-share", type=float, default=0.70)
    parser.add_argument("--inventory-share", type=float, default=0.25)
    parser.add_argument("--rider-share", type=float, default=0.05)
    args = parser.parse_args()

    if args.rate <= 0 or args.duration < 0:
        parser.error("rate must be positive and duration cannot be negative")
    for name in ("late_rate", "duplicate_rate", "noise_rate"):
        if not 0 <= getattr(args, name) <= 1:
            parser.error(f"{name.replace('_', '-')} must be between 0 and 1")
    if args.late_max_seconds < 1:
        parser.error("--late-max-seconds must be positive")
    weights = [args.order_share, args.inventory_share, args.rider_share]
    if any(value < 0 for value in weights) or abs(sum(weights) - 1.0) > 1e-6:
        parser.error("order/inventory/rider shares must be non-negative and sum to 1")

    stores, by_store, sku_by_id = load_reference_data()
    if not stores or not by_store or not any(by_store.values()):
        raise SystemExit("Reference stores/active assortment not found; check DATASET_DIR")

    redis_client = get_redis()
    redis_client.ping()
    counters = CounterBuffer(redis_client)
    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_servers,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode(),
        acks="all",
        retries=10,
        linger_ms=10,
        batch_size=65536,
        compression_type="gzip",
        enable_idempotence=True,
        # kafka-python requires one in-flight request per connection when
        # producer idempotence is enabled.
        max_in_flight_requests_per_connection=1,
        buffer_memory=67108864,
    )
    rng = random.Random(args.seed)

    try:
        if args.mode == "kafka":
            run_kafka_mode(args, stores, by_store, sku_by_id, producer, counters, rng)
        else:
            run_api_mode(args, stores, by_store, sku_by_id, producer, counters, rng)
    finally:
        producer.close(timeout=30)
        counters.flush()
        redis_client.close()


if __name__ == "__main__":
    main()
