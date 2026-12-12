"""Redis-backed inventory with atomic whole-basket reservation/release/consume."""
from __future__ import annotations

import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from redis import Redis

RESERVE_LUA = r"""
local order_key = KEYS[1]
local outbox_key = KEYS[2]
local active_count_key = KEYS[3]
local publish_channel = ARGV[1]
local order_json = ARGV[2]
local event_json = ARGV[3]
local websocket_json = ARGV[4]
local order_id = ARGV[5]
local item_count = tonumber(ARGV[6])
if redis.call('EXISTS', order_key) == 1 then return {2, 'DUPLICATE'} end
local pos = 7
for i=1,item_count do
  local inv_key = KEYS[i+3]
  local sku = ARGV[pos]
  local qty = tonumber(ARGV[pos+1])
  local on_hand = tonumber(redis.call('HGET', inv_key, 'on_hand') or '0')
  local reserved = tonumber(redis.call('HGET', inv_key, 'reserved') or '0')
  if (on_hand - reserved) < qty then return {0, sku} end
  pos = pos + 2
end
pos = 7
for i=1,item_count do
  local inv_key = KEYS[i+3]
  local qty = tonumber(ARGV[pos+1])
  redis.call('HINCRBY', inv_key, 'reserved', qty)
  pos = pos + 2
end
redis.call('HSET', order_key, 'order_json', order_json, 'status', 'accepted', 'reservation_state', 'reserved')
redis.call('SADD', 'qc:orders:active', order_id)
redis.call('INCR', active_count_key)
redis.call('XADD', outbox_key, '*', 'topic', 'order_event', 'value', event_json)
redis.call('PUBLISH', publish_channel, websocket_json)
redis.call('INCR', 'qc:metrics:orders_accepted')
return {1, order_id}
"""

RELEASE_LUA = r"""
local state_key = KEYS[1]
local count = tonumber(ARGV[1])
if redis.call('HGET', state_key, 'reservation_state') ~= 'reserved' then return 0 end
local p=2
for i=1,count do
  local key=KEYS[i+1]
  local qty=tonumber(ARGV[p+1])
  local reserved=tonumber(redis.call('HGET',key,'reserved') or '0')
  if reserved < qty then return redis.error_reply('reserved quantity invariant violated') end
  p=p+3
end
p=2
for i=1,count do
  local key=KEYS[i+1]
  local qty=tonumber(ARGV[p+1])
  redis.call('HINCRBY',key,'reserved',-qty)
  if ARGV[p+2] == 'consume' then redis.call('HINCRBY',key,'on_hand',-qty) end
  p=p+3
end
redis.call('HSET',state_key,'reservation_state',ARGV[count*3+2])
return 1
"""

class InventoryService:
    def __init__(self, client: Redis):
        self.r = client

    @staticmethod
    def key(store_id: str, sku_id: str) -> str:
        return f"qc:inventory:{store_id}:{sku_id}"

    def reserve(self, order: dict, store_id: str, event: dict) -> tuple[bool, str]:
        items = order["items"]
        keys = [f"qc:order:{order['order_id']}", "qc:outbox", f"qc:store:{store_id}:active_order_count"] + [self.key(store_id, x["sku_id"]) for x in items]
        websocket_event = {"type": "order.created", "event_time": event["event_time"], "data": order}
        args = ["qc:events", json.dumps(order, separators=(",", ":")),
                json.dumps(event, separators=(",", ":")), json.dumps(websocket_event, separators=(",", ":")),
                order["order_id"], str(len(items))]
        for item in items:
            args += [item["sku_id"], str(item["quantity"])]
        result = self.r.eval(RESERVE_LUA, len(keys), *keys, *args)
        if int(result[0]) == 1:
            return True, "reserved"
        if int(result[0]) == 2:
            return False, "duplicate_order"
        return False, f"insufficient_stock:{result[1]}"

    def get_stock(self, store_id: str, sku_id: str) -> dict | None:
        value = self.r.hgetall(self.key(store_id, sku_id))
        if not value:
            return None
        on_hand, reserved = int(value.get("on_hand", 0)), int(value.get("reserved", 0))
        return {**value, "on_hand": on_hand, "reserved": reserved, "available": on_hand - reserved}

    def complete(self, order_id: str, consume: bool) -> bool:
        order_key = f"qc:order:{order_id}"
        raw = self.r.hget(order_key, "order_json")
        if not raw:
            return False
        order = json.loads(raw)
        store_id = order["selected_store_id"]
        keys = [order_key] + [self.key(store_id, x["sku_id"]) for x in order["items"]]
        args = [str(len(order["items"]))]
        for item in order["items"]:
            args += [item["sku_id"], str(item["quantity"]), "consume" if consume else "release"]
        args += ["consumed" if consume else "released"]
        result = self.r.eval(RELEASE_LUA, len(keys), *keys, *args)
        return int(result) == 1
