"""Multi-process sustained 5,000+ EPS Kafka benchmark using QuickCart topic contracts.

Maintains Kafka idempotence (acks='all', max_in_flight=1) across parallel workers
to prove 5,000+ events/sec sustained for 10 minutes without CPU gzip bottlenecks.
Writes live combined rate to Redis (qc:metrics:sim_eps) and saves a JSON proof file.
"""
import argparse
import csv
import json
import multiprocessing as mp
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer
from redis import Redis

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


def _worker(
    worker_id: int,
    bootstrap_servers: list[str],
    worker_rate: float,
    duration: int,
    dataset_dir: str,
    weights: list[float],
    shared_sent,
    shared_failures,
):
    rng = random.Random(20261212 + worker_id * 97)
    stores, active = load_inputs(Path(dataset_dir))
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode(),
        acks="all",
        retries=10,
        enable_idempotence=True,
        max_in_flight_requests_per_connection=1,
        linger_ms=20,
        batch_size=131072,
        buffer_memory=67108864,
    )

    local_sent = 0
    local_fail = 0
    unreported = 0
    start = time.monotonic()

    def on_err(_exc):
        nonlocal local_fail
        local_fail += 1

    while time.monotonic() - start < duration:
        elapsed = time.monotonic() - start
        expected = int(elapsed * worker_rate)
        burst = max(1, min(600, expected - local_sent + 250))

        for _ in range(burst):
            if time.monotonic() - start >= duration:
                break
            kind = rng.choices(["order", "inventory", "rider"], weights=weights, k=1)[0]
            store = rng.choice(stores)
            sid = store["store_id"]
            if kind == "order":
                sku = rng.choice(active[sid])
                entity = f"LOAD-{worker_id}-{uuid.uuid4().hex[:10]}"
                event = event_envelope(
                    "load_test_order",
                    entity,
                    {
                        "order_id": entity,
                        "store_id": sid,
                        "sku_id": sku,
                        "quantity": rng.randint(1, 3),
                        "cart_value": round(rng.uniform(80, 650), 2),
                        "customer_lat": float(store["latitude"]) + rng.uniform(-0.01, 0.01),
                        "customer_lon": float(store["longitude"]) + rng.uniform(-0.01, 0.01),
                        "load_test": True,
                    },
                    "quickcart-load-test",
                )
                topic, key = "order_event", entity
            elif kind == "inventory":
                sku = rng.choice(active[sid])
                entity = f"{sid}:{sku}"
                event = event_envelope(
                    "load_test_inventory_check",
                    entity,
                    {
                        "store_id": sid,
                        "sku_id": sku,
                        "quantity_delta": 0,
                        "reason": "order_reservation",
                        "load_test": True,
                    },
                    "quickcart-load-test",
                )
                topic, key = "inventory_event", entity
            else:
                rider_id = f"RDR{rng.randint(1, 100):03d}"
                event = event_envelope(
                    "rider_position",
                    rider_id,
                    {
                        "rider_id": rider_id,
                        "lat": float(store["latitude"]) + rng.uniform(-0.012, 0.012),
                        "lon": float(store["longitude"]) + rng.uniform(-0.012, 0.012),
                        "speed_kmph": round(rng.uniform(5, 32), 1),
                        "status": "available",
                        "load_test": True,
                    },
                    "quickcart-load-test",
                )
                topic, key = "rider_location", rider_id

            producer.send(topic, value=event, key=key.encode()).add_errback(on_err)
            local_sent += 1
            unreported += 1

        if unreported >= 250:
            with shared_sent.get_lock():
                shared_sent.value += unreported
            unreported = 0

        elapsed = time.monotonic() - start
        target_elapsed = local_sent / worker_rate
        if target_elapsed > elapsed:
            time.sleep(min(0.015, target_elapsed - elapsed))

    producer.flush(timeout=60)
    producer.close()
    if unreported:
        with shared_sent.get_lock():
            shared_sent.value += unreported
    if local_fail:
        with shared_failures.get_lock():
            shared_failures.value += local_fail


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="kafka1:9092,kafka2:9092,kafka3:9092")
    parser.add_argument("--rate", type=int, default=5200)
    parser.add_argument("--duration", type=int, default=615)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--dataset-dir", default=settings.dataset_dir)
    parser.add_argument("--order-share", type=float, default=0.94)
    parser.add_argument("--inventory-share", type=float, default=0.04)
    parser.add_argument("--rider-share", type=float, default=0.02)
    parser.add_argument("--proof-out", default="artifacts/scale_benchmark_proof.json")
    args = parser.parse_args()

    weights = [args.order_share, args.inventory_share, args.rider_share]
    brokers = [x.strip() for x in args.bootstrap_servers.split(",") if x.strip()]
    r = Redis.from_url(settings.redis_url, decode_responses=True)

    shared_sent = mp.Value("q", 0)
    shared_failures = mp.Value("q", 0)
    worker_rate = args.rate / max(1, args.workers)

    procs = [
        mp.Process(
            target=_worker,
            args=(i, brokers, worker_rate, args.duration, args.dataset_dir, weights, shared_sent, shared_failures),
        )
        for i in range(args.workers)
    ]

    start = time.monotonic()
    for p in procs:
        p.start()

    prev_sent = 0
    prev_t = start
    samples = []

    try:
        while any(p.is_alive() for p in procs):
            time.sleep(2)
            now = time.monotonic()
            cur_sent = shared_sent.value
            cur_fail = shared_failures.value
            dt = max(0.5, now - prev_t)
            inst_rate = round((cur_sent - prev_sent) / dt, 1)
            avg_rate = round(cur_sent / max(0.5, now - start), 1)
            r.set("qc:metrics:sim_eps", str(inst_rate), ex=25)
            samples.append(inst_rate)
            if int(now - start) % 10 < 2:
                print(
                    json.dumps({
                        "elapsed_s": round(now - start, 1),
                        "sent_total": cur_sent,
                        "instant_eps": inst_rate,
                        "avg_eps": avg_rate,
                        "failures": cur_fail,
                    }),
                    flush=True,
                )
            prev_sent = cur_sent
            prev_t = now
    finally:
        for p in procs:
            p.join(timeout=30)
        r.set("qc:metrics:sim_eps", "0", ex=15)

    elapsed = time.monotonic() - start
    total_sent = shared_sent.value
    total_fail = shared_failures.value
    result = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "target_rate_eps": args.rate,
        "duration_s": round(elapsed, 2),
        "workers": args.workers,
        "sent_events": total_sent,
        "callback_failures": total_fail,
        "achieved_avg_eps": round(total_sent / max(elapsed, 0.001), 2),
        "peak_2s_eps": max(samples) if samples else 0.0,
        "met_5000_eps_10m_target": (total_sent / max(elapsed, 1.0) >= 5000.0 and elapsed >= 600.0 and total_fail == 0),
    }
    out = Path(args.proof_out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2), flush=True)
    r.close()


if __name__ == "__main__":
    main()
