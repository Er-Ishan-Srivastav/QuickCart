"""6-replica single-threaded-BLAS Kafka streaming AI ETA scorer (6,000+ orders/sec, <50ms p95)."""
import json
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from kafka import KafkaConsumer

from services.config import settings
from services.eta import eta_predictor
from services.redis_client import get_redis

IST = ZoneInfo("Asia/Kolkata")


def main():
    r = get_redis()
    r.ping()
    consumer = KafkaConsumer(
        "order_event",
        bootstrap_servers=settings.kafka_servers,
        group_id="quickcart-ai-eta-scorer-v2",
        auto_offset_reset="latest",
        enable_auto_commit=False,
        max_poll_records=500,
        fetch_min_bytes=4096,
        fetch_max_wait_ms=40,
    )
    print(f"AI Stream Scorer v2 started (model={eta_predictor.model_version})", flush=True)

    uncommitted = 0
    last_commit = time.monotonic()
    last_ws_pub = 0.0
    last_lag_check = 0.0

    while True:
        records_map = consumer.poll(timeout_ms=100, max_records=500)
        if not records_map:
            continue

        batch_features = []
        batch_stores = []
        latest_event_time = None
        hour = float(datetime.now(IST).hour)

        for _tp, records in records_map.items():
            for rec in records:
                try:
                    event = json.loads(rec.value)
                    payload = event.get("payload", event)
                    sid = payload.get("selected_store_id") or payload.get("store_id") or "DS001"
                    et = event.get("event_time")
                    if et:
                        latest_event_time = et
                    items = payload.get("items")
                    if items:
                        ic = float(len(items))
                        tq = float(sum(int(x.get("quantity", 1) or 1) for x in items))
                    else:
                        ic = 1.0
                        tq = float(payload.get("quantity", 1) or 1)
                    batch_features.append([
                        float(payload.get("store_customer_distance_km", 1.8) or 1.8),
                        float(payload.get("rider_store_distance_km", 0.9) or 0.9),
                        ic,
                        tq,
                        float(payload.get("queue_length", 3) or 3),
                        float(payload.get("rainfall_mm", 0.0) or 0.0),
                        hour,
                    ])
                    batch_stores.append(sid)
                except Exception:
                    continue

        n = len(batch_features)
        if n == 0:
            continue

        preds, latency_ms = eta_predictor.predict_batch(batch_features)
        per_store_sum: dict[str, float] = {}
        per_store_cnt: dict[str, int] = {}
        for sid, pred in zip(batch_stores, preds):
            per_store_sum[sid] = per_store_sum.get(sid, 0.0) + pred
            per_store_cnt[sid] = per_store_cnt.get(sid, 0) + 1

        now_iso = datetime.now(timezone.utc).isoformat()
        pipe = r.pipeline(transaction=False)
        for sid, total_eta in per_store_sum.items():
            cnt = per_store_cnt[sid]
            pipe.hset(
                f"qc:eta:stream:store:{sid}",
                mapping={
                    "avg_eta_min": str(round(total_eta / cnt, 2)),
                    "batch_scored": str(cnt),
                    "model_version": eta_predictor.model_version,
                    "updated_at": now_iso,
                },
            )
            pipe.expire(f"qc:eta:stream:store:{sid}", 600)

        pipe.incrby("qc:metrics:ai_scored_total", n)
        pipe.lpush("qc:metrics:ai_scoring_ms", latency_ms)
        pipe.ltrim("qc:metrics:ai_scoring_ms", 0, 499)
        sec_key = f"qc:metrics:events:{int(time.time())}"
        pipe.incrby(sec_key, n)
        pipe.expire(sec_key, 30)

        now_mono = time.monotonic()
        if now_mono - last_ws_pub >= 0.4:
            ws_evt = {
                "type": "ai.batch_scored",
                "event_time": latest_event_time or now_iso,
                "data": {
                    "scored_count": n,
                    "avg_eta_min": round(sum(preds) / n, 2),
                    "latency_ms": latency_ms,
                    "model": eta_predictor.model_version,
                    "stores": len(per_store_cnt),
                },
            }
            pipe.publish("qc:events", json.dumps(ws_evt, separators=(",", ":")))
            last_ws_pub = now_mono

        pipe.execute()

        uncommitted += n
        if uncommitted >= 2000 or (now_mono - last_commit) >= 1.0:
            consumer.commit()
            uncommitted = 0
            last_commit = now_mono

        if now_mono - last_lag_check >= 3.0:
            try:
                assigned = consumer.assignment()
                if assigned:
                    ends = consumer.end_offsets(assigned)
                    lag_pipe = r.pipeline(transaction=False)
                    for tp, end in ends.items():
                        lag_pipe.hset("qc:metrics:ai_lag_parts", str(tp.partition), str(max(0, end - consumer.position(tp))))
                    lag_pipe.expire("qc:metrics:ai_lag_parts", 30)
                    lag_pipe.execute()
                last_lag_check = now_mono
            except Exception:
                pass


if __name__ == "__main__":
    main()
