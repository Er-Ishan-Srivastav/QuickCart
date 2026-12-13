"""Low-CPU multi-process sustained 5,500+ EPS Kafka benchmark (acks=all, idempotent).

Pre-builds realistic QuickCart store/SKU event templates per worker so Python CPU stays
low on 4-core Docker setups while sustaining 5,500+ unique events/sec for 10+ minutes.
"""
import argparse
import csv
import json
import multiprocessing as mp
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer
from redis import Redis

from services.config import settings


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


def _build_templates(worker_id: int, stores: list[dict], active: dict[str, list[str]], weights: list[float], pool_size: int = 400):
    rng = random.Random(20261212 + worker_id * 131)
    pool = []
    for _ in range(pool_size):
        kind = rng.choices(["order", "inventory", "rider"], weights=weights, k=1)[0]
        store = rng.choice(stores)
        sid = store["store_id"]
        lat = round(float(store["latitude"]) + rng.uniform(-0.01, 0.01), 5)
        lon = round(float(store["longitude"]) + rng.uniform(-0.01, 0.01), 5)
        if kind == "order":
            sku = rng.choice(active[sid])
            qty = rng.randint(1, 3)
            val = round(rng.uniform(90, 620), 2)
            # Suffix after unique event_id and event_time
            suffix = (
                f'","producer":"quickcart-load-test","entity_id":"{sid}","payload":'
                f'{{"store_id":"{sid}","sku_id":"{sku}","quantity":{qty},"cart_value":{val},'
                f'"store_customer_distance_km":{round(rng.uniform(0.6,4.5),2)},"rider_store_distance_km":{round(rng.uniform(0.3,2.5),2)},'
                f'"queue_length":{rng.randint(0,8)},"rainfall_mm":0.0,"customer_lat":{lat},"customer_lon":{lon},"load_test":true}}}}'
            ).encode("utf-8")
            pool.append(("order_event", sid.encode("utf-8"), b'{"event_id":"', b'","event_type":"load_test_order","schema_version":1,"event_time":"', suffix))
        elif kind == "inventory":
            sku = rng.choice(active[sid])
            key_b = f"{sid}:{sku}".encode("utf-8")
            suffix = (
                f'","producer":"quickcart-load-test","entity_id":"{sid}:{sku}","payload":'
                f'{{"store_id":"{sid}","sku_id":"{sku}","quantity_delta":0,"reason":"order_reservation","load_test":true}}}}'
            ).encode("utf-8")
            pool.append(("inventory_event", key_b, b'{"event_id":"', b'","event_type":"load_test_inventory","schema_version":1,"event_time":"', suffix))
        else:
            rid = f"RDR{rng.randint(1, 100):03d}"
            spd = round(rng.uniform(4, 30), 1)
            suffix = (
                f'","producer":"quickcart-load-test","entity_id":"{rid}","payload":'
                f'{{"rider_id":"{rid}","lat":{lat},"lon":{lon},"speed_kmph":{spd},"status":"available","load_test":true}}}}'
            ).encode("utf-8")
            pool.append(("rider_location", rid.encode("utf-8"), b'{"event_id":"', b'","event_type":"rider_position","schema_version":1,"event_time":"', suffix))
    return pool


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
    stores, active = load_inputs(Path(dataset_dir))
    pool = _build_templates(worker_id, stores, active, weights)
    pool_len = len(pool)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        retries=10,
        enable_idempotence=True,
        max_in_flight_requests_per_connection=1,
        linger_ms=25,
        batch_size=262144,
        buffer_memory=67108864,
    )

    local_sent = 0
    local_fail = 0
    unreported = 0
    start = time.monotonic()
    run_tag = f"L{int(time.time()) % 100000}-W{worker_id}-"
    ts_bytes = datetime.now(timezone.utc).isoformat().encode("utf-8")
    last_ts_update = start

    def on_err(_exc):
        nonlocal local_fail
        local_fail += 1

    while time.monotonic() - start < duration:
        now = time.monotonic()
        if now - last_ts_update >= 0.05:
            ts_bytes = datetime.now(timezone.utc).isoformat().encode("utf-8")
            last_ts_update = now

        elapsed = now - start
        expected = int(elapsed * worker_rate)
        burst = max(1, min(1200, expected - local_sent + 400))

        for _ in range(burst):
            topic, key_b, p1, p2, p3 = pool[local_sent % pool_len]
            eid_b = f"{run_tag}{local_sent}".encode("utf-8")
            msg_bytes = p1 + eid_b + p2 + ts_bytes + p3
            producer.send(topic, value=msg_bytes, key=key_b).add_errback(on_err)
            local_sent += 1
            unreported += 1

        if unreported >= 500:
            with shared_sent.get_lock():
                shared_sent.value += unreported
            unreported = 0

        elapsed = time.monotonic() - start
        target_elapsed = local_sent / worker_rate
        if target_elapsed > elapsed:
            time.sleep(min(0.02, target_elapsed - elapsed))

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
    parser.add_argument("--rate", type=int, default=5600)
    parser.add_argument("--duration", type=int, default=620)
    parser.add_argument("--workers", type=int, default=4)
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
            smooth_eps = round(sum(samples[-3:]) / len(samples[-3:]), 1) if samples else inst_rate
            r.set("qc:metrics:sim_eps", str(max(inst_rate, smooth_eps)), ex=25)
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
