"""Apply inventory adjustments and rider telemetry to Redis.

Order reservation/cancellation inventory events are already applied atomically by
OrderService Lua scripts; this consumer deduplicates them for observability without
double-mutating on_hand, while applying manual adjustments and restocks to Redis.
"""
import json
import time
from kafka import KafkaConsumer
from services.config import settings
from services.redis_client import get_redis

ORDER_LIFECYCLE_REASONS = {"order_reservation", "order_cancelled", "order_delivered"}

APPLY_INVENTORY = """
if redis.call('EXISTS',KEYS[1]) == 1 then return 0 end
local current=tonumber(redis.call('HGET',KEYS[2],'on_hand') or '0')
local reserved=tonumber(redis.call('HGET',KEYS[2],'reserved') or '0')
local cap=tonumber(redis.call('HGET',KEYS[2],'capacity') or '0')
local next=current+tonumber(ARGV[1])
if next < reserved then return -1 end
if next > cap then next=cap end
redis.call('SET',KEYS[1],'1','EX',86400)
redis.call('HSET',KEYS[2],'on_hand',next)
local available=next-reserved
if available <= 0 then
  if redis.call('SET',KEYS[3],'1','NX','EX',3600) then
    redis.call('XADD','qc:outbox','*','topic','quickcart_alerts','value',ARGV[3])
    redis.call('PUBLISH','qc:events',ARGV[3])
  end
else
  redis.call('DEL',KEYS[3])
end
local reorder=tonumber(redis.call('HGET',KEYS[2],'reorder_point') or '0')
if available > 0 and available <= reorder then
  if redis.call('SET',KEYS[4],'1','NX','EX',3600) then
    redis.call('XADD','qc:outbox','*','topic','quickcart_alerts','value',ARGV[4])
    redis.call('PUBLISH','qc:events',ARGV[4])
  end
elseif available > reorder then
  redis.call('DEL',KEYS[4])
end
redis.call('PUBLISH','qc:events',ARGV[2])
return 1
"""

APPLY_RIDER = """
if redis.call('EXISTS',KEYS[1]) == 1 then return 0 end
local previous_time=redis.call('HGET',KEYS[2],'event_time')
if previous_time and ARGV[4] < previous_time then
  redis.call('SET',KEYS[1],'stale','EX',86400)
  return -1
end
local status=ARGV[5]
local assigned_order=redis.call('GET',KEYS[4])
if assigned_order then
  status='assigned'
  redis.call('HSET',KEYS[2],'assigned_order_id',assigned_order)
else
  redis.call('HDEL',KEYS[2],'assigned_order_id')
end
redis.call('SET',KEYS[1],'1','EX',86400)
redis.call('HSET',KEYS[2],'lat',ARGV[1],'lon',ARGV[2],'speed_kmph',ARGV[3],'status',status,'event_time',ARGV[4])
redis.call('GEOADD',KEYS[3],ARGV[2],ARGV[1],ARGV[6])
redis.call('PUBLISH','qc:events',ARGV[7])
return 1
"""


def main():
    r = get_redis()
    consumer = KafkaConsumer(
        "inventory_event", "rider_location",
        bootstrap_servers=settings.kafka_servers,
        value_deserializer=lambda value: json.loads(value.decode()),
        group_id="quickcart-operational-state-v1",
        auto_offset_reset="earliest", enable_auto_commit=False,
        max_poll_records=500, max_poll_interval_ms=300000,
    )
    inventory_script = r.register_script(APPLY_INVENTORY)
    rider_script = r.register_script(APPLY_RIDER)
    processed_since_commit = 0
    last_commit = time.monotonic()
    last_lag_check = 0

    for message in consumer:
        event = message.value
        payload = event.get("payload", event)
        event_id = event.get("event_id")
        try:
            if not event_id:
                raise ValueError("event_id is required")
            applied_event = True
            if message.topic == "inventory_event":
                reason = payload.get("reason", "inventory_adjustment")
                if reason in ORDER_LIFECYCLE_REASONS:
                    # Already applied atomically by OrderService Lua; record dedupe key only.
                    if not r.set(f"qc:processed:{event_id}", "1", nx=True, ex=86400):
                        r.incr("qc:metrics:duplicate_events")
                        applied_event = False
                else:
                    store_id, sku_id = payload["store_id"], payload["sku_id"]
                    delta = int(payload.get("quantity_delta", payload.get("qty_change", 0)))
                    stockout_event = {
                        "event_id": f"stockout-{event_id}", "event_type": "stock_out", "schema_version": 1,
                        "event_time": event.get("event_time"), "producer": "quickcart-operational-consumer",
                        "entity_id": f"{store_id}:{sku_id}",
                        "payload": {"store_id": store_id, "sku_id": sku_id, "reason": reason},
                    }
                    low_stock_event = {
                        "event_id": f"lowstock-{event_id}", "event_type": "low_stock", "schema_version": 1,
                        "event_time": event.get("event_time"), "producer": "quickcart-operational-consumer",
                        "entity_id": f"{store_id}:{sku_id}",
                        "payload": {"store_id": store_id, "sku_id": sku_id, "reason": reason},
                    }
                    applied = inventory_script(
                        keys=[f"qc:processed:{event_id}", f"qc:inventory:{store_id}:{sku_id}",
                              f"qc:stockout-alerted:{store_id}:{sku_id}", f"qc:lowstock-alerted:{store_id}:{sku_id}"],
                        args=[delta, json.dumps({"type": "inventory.updated", "event_time": event.get("event_time"), "data": payload}),
                              json.dumps(stockout_event, separators=(",", ":")),
                              json.dumps(low_stock_event, separators=(",", ":"))],
                    )
                    if int(applied) == -1:
                        r.xadd("qc:dead_letter", {"reason": "reserved_stock_invariant", "event": json.dumps(event)})
                        r.incr("qc:metrics:dead_letter")
                        applied_event = False
                    elif int(applied) == 0:
                        r.incr("qc:metrics:duplicate_events")
                        applied_event = False
            elif message.topic == "rider_location":
                rider_id = payload["rider_id"]
                rider_result = rider_script(
                    keys=[f"qc:processed:{event_id}", f"qc:rider:{rider_id}", "qc:riders:geo", f"qc:rider:assignment:{rider_id}"],
                    args=[payload["lat"], payload["lon"], payload.get("speed_kmph", 0),
                          event.get("event_time", ""), payload.get("status", "available").lower(),
                          rider_id, json.dumps({"type": "rider.location", "event_time": event.get("event_time"), "data": payload})],
                )
                if int(rider_result) == 0:
                    r.incr("qc:metrics:duplicate_events")
                    applied_event = False
                elif int(rider_result) == -1:
                    r.incr("qc:metrics:stale_rider_events")
                    applied_event = False

            sec_key = f"qc:metrics:events:{int(time.time())}"
            r.incr(sec_key)
            r.expire(sec_key, 30)
            r.incr("qc:metrics:consumer_messages_handled")
            if applied_event:
                r.incr("qc:metrics:operational_processed")
            processed_since_commit += 1

            if time.monotonic() - last_lag_check >= 5:
                try:
                    assigned = consumer.assignment()
                    ends = consumer.end_offsets(assigned) if assigned else {}
                    lag = sum(max(0, end - consumer.position(tp)) for tp, end in ends.items())
                    r.set("qc:metrics:consumer_lag", lag)
                    last_lag_check = time.monotonic()
                except Exception:
                    pass

            if processed_since_commit >= 500 or time.monotonic() - last_commit >= 1:
                consumer.commit()
                processed_since_commit = 0
                last_commit = time.monotonic()
        except Exception as exc:
            print(f"event failed topic={message.topic} offset={message.offset}: {exc}", flush=True)
            raise


if __name__ == "__main__":
    main()
