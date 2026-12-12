"""Sustained Kafka input benchmark using QuickCart's agreed topic contracts.

This validates Kafka -> consumers/Spark ingestion capacity. It is a benchmark
producer and deliberately bypasses order orchestration; it is not evidence that
all 5,000 events/sec go through per-order stock reservation/API processing.
"""
import argparse
import csv
import json
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from kafka import KafkaProducer
from services.config import settings
from services.events import event_envelope


def load_inputs(dataset_dir: Path):
    with (dataset_dir / "dark_stores.csv").open(newline="", encoding="utf-8") as fh:
        stores = list(csv.DictReader(fh))
    with (dataset_dir / "store_sku_capacity.csv").open(newline="", encoding="utf-8") as fh:
        capacity = list(csv.DictReader(fh))
    active = {}
    for row in capacity:
        if row["assortment_active_flag"] in {"1", "True", "true"}:
            active.setdefault(row["store_id"], []).append(row["sku_id"])
    return stores, active


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--rate", type=int, default=5000)
    parser.add_argument("--duration", type=int, default=600)
    parser.add_argument("--dataset-dir", default=settings.dataset_dir)
    parser.add_argument("--order-share", type=float, default=0.70)
    parser.add_argument("--inventory-share", type=float, default=0.25)
    parser.add_argument("--rider-share", type=float, default=0.05)
    args = parser.parse_args()
    weights = [args.order_share, args.inventory_share, args.rider_share]
    if args.rate <= 0 or args.duration <= 0 or abs(sum(weights) - 1.0) > 1e-6:
        parser.error("rate/duration must be positive and topic shares must sum to 1")

    rng = random.Random(20261212)
    stores, active = load_inputs(Path(args.dataset_dir))
    if not stores or not active:
        raise SystemExit("Reference stores/active assortment not found; check --dataset-dir")

    producer = KafkaProducer(
        bootstrap_servers=[x.strip() for x in args.bootstrap_servers.split(",")],
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode(),
        acks="all", retries=10, enable_idempotence=True,
        # kafka-python requires one in-flight request per connection when
        # producer idempotence is enabled.
        max_in_flight_requests_per_connection=1,
        linger_ms=10, batch_size=65536, compression_type="gzip",
        buffer_memory=67108864,
    )
    target = args.rate * args.duration
    sent = 0
    failures = 0
    start = time.monotonic()
    last_report = start

    def on_error(_exc):
        nonlocal failures
        failures += 1

    while sent < target and time.monotonic() - start < args.duration:
        elapsed = time.monotonic() - start
        expected = min(target, int(elapsed * args.rate))
        burst = max(1, min(1000, target - sent, expected - sent + 500))
        for _ in range(burst):
            kind = rng.choices(["order", "inventory", "rider"], weights=weights, k=1)[0]
            now = datetime.now(timezone.utc).isoformat()
            store = rng.choice(stores)
            sid = store["store_id"]
            if kind == "order":
                sku = rng.choice(active[sid])
                entity = f"LOAD-ORD-{uuid.uuid4().hex[:12]}"
                quantity = rng.randint(1, 3)
                event = event_envelope("order_placed", entity, {
                    "order_id": entity,
                    "selected_store_id": sid,
                    "items": [{"sku_id": sku, "quantity": quantity}],
                    "cart_value": 0.0,
                    "status": "accepted",
                    "load_test": True,
                }, "quickcart-load-test")
                topic, key = "order_event", entity
            elif kind == "inventory":
                sku = rng.choice(active[sid])
                entity = f"{sid}:{sku}"
                event = event_envelope("inventory_adjustment", entity, {
                    "store_id": sid, "sku_id": sku, "quantity_delta": 0,
                    "reason": "load_test_noop", "load_test": True,
                }, "quickcart-load-test")
                topic, key = "inventory_event", entity
            else:
                rider_id = f"LOAD-RIDER-{rng.randint(1,10000):05d}"
                entity = rider_id
                event = event_envelope("rider_position", entity, {
                    "rider_id": rider_id,
                    "lat": float(store["latitude"]) + rng.uniform(-0.015, 0.015),
                    "lon": float(store["longitude"]) + rng.uniform(-0.015, 0.015),
                    "speed_kmph": round(rng.uniform(0, 35), 1),
                    "status": "available",
                    "load_test": True,
                }, "quickcart-load-test")
                topic, key = "rider_location", rider_id
            producer.send(topic, value=event, key=key.encode()).add_errback(on_error)
            sent += 1
            if sent >= target:
                break
        if sent and sent % 50000 < burst:
            producer.flush(timeout=30)
        elapsed = time.monotonic() - start
        target_elapsed = sent / args.rate
        if target_elapsed > elapsed:
            time.sleep(min(0.02, target_elapsed - elapsed))
        if time.monotonic() - last_report >= 5:
            print(json.dumps({"sent": sent, "target": target, "elapsed_s": round(elapsed, 1),
                              "producer_rate": round(sent / max(elapsed, 0.001), 1), "callback_failures": failures}), flush=True)
            last_report = time.monotonic()

    producer.flush(timeout=120)
    elapsed = time.monotonic() - start
    producer.close()
    result = {
        "target_events": target,
        "sent_events": sent,
        "callback_failures": failures,
        "elapsed_seconds": round(elapsed, 2),
        "achieved_producer_events_per_second": round(sent / max(elapsed, 0.001), 2),
        "scope": "Kafka producer + subscribed processing path; benchmark messages bypass order reservation",
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
