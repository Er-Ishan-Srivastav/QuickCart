import json
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from uuid import uuid4
from services.geo import haversine_km
from services.events import event_envelope
from services.inventory import InventoryService
from services.eta import eta_predictor
from services.domain import normalize_basket

TRANSITION_LUA = r"""
local order_key = KEYS[1]
local current = redis.call('HGET', order_key, 'status')
if current ~= ARGV[1] then return -1 end
local target = ARGV[2]
local order = cjson.decode(ARGV[3])
local item_count = tonumber(ARGV[6])

if item_count > 0 then
  if redis.call('HGET', order_key, 'reservation_state') ~= 'reserved' then return -3 end
  for i=1,item_count do
    local inv_key = KEYS[6+i]
    local qty = tonumber(ARGV[6+i])
    local reserved = tonumber(redis.call('HGET', inv_key, 'reserved') or '0')
    if reserved < qty then return redis.error_reply('reserved quantity invariant violated') end
  end
  for i=1,item_count do
    local inv_key = KEYS[6+i]
    local qty = tonumber(ARGV[6+i])
    redis.call('HINCRBY', inv_key, 'reserved', -qty)
    if target == 'delivered' then redis.call('HINCRBY', inv_key, 'on_hand', -qty) end
    if target == 'cancelled' then
      local sku = order.items[i].sku_id
      redis.call('DEL', 'qc:stockout-alerted:' .. order.selected_store_id .. ':' .. sku)
      redis.call('DEL', 'qc:lowstock-alerted:' .. order.selected_store_id .. ':' .. sku)
    end
  end
  redis.call('HSET', order_key, 'reservation_state', target == 'delivered' and 'consumed' or 'released')
end

if target == 'rider_assigned' then
  if redis.call('HGET', KEYS[5], 'status') ~= 'available' then return -2 end
  if redis.call('SET', KEYS[6], order.order_id, 'NX') == false then return -2 end
  redis.call('HSET', KEYS[5], 'status', 'assigned', 'assigned_order_id', order.order_id)
end

if target == 'delivered' or target == 'cancelled' then
  local rider_id = order.assigned_rider_id
  if rider_id and rider_id ~= cjson.null then
    if redis.call('GET', KEYS[6]) == order.order_id then
      redis.call('DEL', KEYS[6])
      redis.call('HSET', KEYS[5], 'status', 'available')
      redis.call('HDEL', KEYS[5], 'assigned_order_id')
    end
  end
  redis.call('SREM', 'qc:orders:active', order.order_id)
  local count = redis.call('DECR', KEYS[3])
  if count < 0 then redis.call('SET', KEYS[3], 0) end
end

redis.call('HSET', order_key, 'order_json', ARGV[3], 'status', target)
redis.call('XADD', KEYS[2], '*', 'topic', 'order_status', 'value', ARGV[4])
redis.call('PUBLISH', 'qc:events', ARGV[5])
return 1
"""


class OrderService:
    def __init__(self, redis_client):
        self.r = redis_client
        self.inventory = InventoryService(redis_client)

    def _stores(self):
        ids = sorted(self.r.smembers("qc:stores"))
        stores = []
        for sid in ids:
            x = self.r.hgetall(f"qc:store:{sid}")
            if x:
                stores.append({
                    "store_id": sid,
                    "latitude": float(x["latitude"]),
                    "longitude": float(x["longitude"]),
                    "store_name": x.get("store_name", sid),
                })
        return stores

    def _get_climate_state(self) -> dict:
        try:
            raw = self.r.hgetall("qc:ops:climate") or {}
        except Exception:
            raw = {}
        return {
            "mode": raw.get("mode", "clear"),
            "rainfall_mm": float(raw.get("rainfall_mm", 0) or 0),
            "wind_kmph": float(raw.get("wind_kmph", 8) or 8),
            "auto_reject_extreme": str(raw.get("auto_reject_extreme", "true")).lower() == "true",
            "advisory": raw.get("advisory", "Normal MMR operations"),
        }

    def _record_rejection(self, order_id: str, category: str, reason: str, details: dict):
        try:
            now = datetime.now(timezone.utc).isoformat()
            record = {
                "order_id": order_id,
                "category": category,
                "reason": reason,
                "timestamp": now,
                **details,
            }
            self.r.incr("qc:metrics:orders_rejected_total")
            if category == "disruptive_climate":
                self.r.incr("qc:metrics:orders_rejected_climate")
            else:
                self.r.incr("qc:metrics:orders_rejected_inventory")
            self.r.lpush("qc:ops:rejections", json.dumps(record, separators=(",", ":")))
            self.r.ltrim("qc:ops:rejections", 0, 99)

            evt = event_envelope("order_rejected", order_id, record)
            self.r.xadd("qc:outbox", {"topic": "quickcart_alerts", "value": json.dumps(evt, separators=(",", ":"))})
            self.r.publish(
                "qc:events",
                json.dumps({"type": "order.rejected", "event_time": evt["event_time"], "data": record}),
            )
        except Exception:
            pass

    def _emit_inventory_event(self, store_id: str, sku_id: str, delta: int, reason: str, order_id: str):
        inv_evt = event_envelope(
            "inventory_movement",
            f"{store_id}:{sku_id}",
            {
                "store_id": store_id,
                "sku_id": sku_id,
                "quantity_delta": int(delta),
                "reason": reason,
                "order_id": order_id,
            },
        )
        self.r.xadd("qc:outbox", {"topic": "inventory_event", "value": json.dumps(inv_evt, separators=(",", ":"))})

    def place_order(self, request: dict) -> dict:
        items = normalize_basket(request.get("items", []))
        lat, lon = float(request["customer_lat"]), float(request["customer_lon"])
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise ValueError("Invalid customer coordinates")
        order_id = request.get("order_id") or f"QC-{uuid4().hex[:12].upper()}"
        existing = self.get_order(order_id)
        if existing:
            return existing

        cart_value = 0.0
        for item in items:
            sku = self.r.hgetall(f"qc:sku:{item['sku_id']}")
            if not sku:
                raise ValueError(f"Unknown SKU: {item['sku_id']}")
            cart_value += float(sku.get("list_price_inr", 0)) * item["quantity"]

        # Live Climate Disruption Safety Gate
        climate = self._get_climate_state()
        req_rain = float(request.get("rainfall_mm", 0) or 0)
        effective_rain = max(req_rain, climate["rainfall_mm"])
        if climate["auto_reject_extreme"] and (climate["mode"] == "severe_storm" or effective_rain >= 45.0):
            msg = (
                f"Disruptive climate safety halt ({climate['mode'].replace('_', ' ')} · "
                f"{effective_rain:.0f} mm/hr rainfall). Rider dispatch suspended."
            )
            self._record_rejection(
                order_id,
                "disruptive_climate",
                msg,
                {
                    "climate_mode": climate["mode"],
                    "rainfall_mm": effective_rain,
                    "wind_kmph": climate["wind_kmph"],
                    "cart_value": round(cart_value, 2),
                    "item_count": len(items),
                    "customer_lat": lat,
                    "customer_lon": lon,
                },
            )
            raise LookupError(msg)

        candidates = sorted(self._stores(), key=lambda s: haversine_km(lat, lon, s["latitude"], s["longitude"]))
        if not candidates:
            raise RuntimeError("No stores are loaded; run reference-data bootstrap")

        reasons = []
        for store in candidates:
            eligible = self.r.sismember(f"qc:assortment:{store['store_id']}", items[0]["sku_id"])
            if not eligible:
                reasons.append(f"{store['store_id']}:assortment_mismatch")
                continue
            all_listed = all(self.r.sismember(f"qc:assortment:{store['store_id']}", it["sku_id"]) for it in items)
            if not all_listed:
                reasons.append(f"{store['store_id']}:assortment_mismatch")
                continue

            distance = haversine_km(lat, lon, store["latitude"], store["longitude"])
            queue_len = int(self.r.get(f"qc:store:{store['store_id']}:active_order_count") or 0)
            rider_distance = self._nearest_available_rider_distance(store)
            feature = {
                "store_customer_distance_km": distance,
                "rider_store_distance_km": rider_distance,
                "item_count": len(items),
                "total_quantity": sum(x["quantity"] for x in items),
                "queue_length": queue_len,
                "rainfall_mm": effective_rain,
                "hour": datetime.now(ZoneInfo("Asia/Kolkata")).hour,
            }
            eta = eta_predictor.predict(feature)
            # Apply realistic monsoon surge buffer when active rainfall > 12mm
            if effective_rain >= 12.0:
                eta["predicted_delivery_minutes"] = round(min(45.0, eta["predicted_delivery_minutes"] + effective_rain * 0.14), 1)

            now = datetime.now(timezone.utc)
            sla_mins = 14 if effective_rain >= 12.0 else 10
            order = {
                "order_id": order_id,
                "customer_id": request.get("customer_id", f"CUS-{uuid4().hex[:8]}"),
                "customer_lat": lat,
                "customer_lon": lon,
                "items": items,
                "cart_value": round(cart_value, 2),
                "selected_store_id": store["store_id"],
                "store_customer_distance_km": round(distance, 3),
                "rainfall_mm": effective_rain,
                "climate_mode": climate["mode"],
                "status": "accepted",
                "created_at": now.isoformat(),
                "promised_by": (now + timedelta(minutes=sla_mins)).isoformat(),
                **eta,
                "assigned_rider_id": None,
            }
            event = event_envelope("order_placed", order_id, order)
            result = self.inventory.reserve(order, store["store_id"], event)
            if result[0]:
                self.r.lpush("qc:metrics:ai_scoring_ms", eta["scoring_latency_ms"])
                self.r.ltrim("qc:metrics:ai_scoring_ms", 0, 499)
                if len(items) >= 2:
                    try:
                        sku_ids = sorted({line["sku_id"] for line in items})
                        for i_idx in range(len(sku_ids)):
                            for j_idx in range(i_idx + 1, len(sku_ids)):
                                a_sku, b_sku = sku_ids[i_idx], sku_ids[j_idx]
                                self.r.hincrby(f"qc:fbt:live:{a_sku}", b_sku, 1)
                                self.r.hincrby(f"qc:fbt:live:{b_sku}", a_sku, 1)
                    except Exception:
                        pass
                for line in items:
                    self._emit_inventory_event(store["store_id"], line["sku_id"], -int(line["quantity"]), "order_reservation", order_id)
                    stock = self.inventory.get_stock(store["store_id"], line["sku_id"])
                    if stock and stock["available"] == 0:
                        stockout_key = f"qc:stockout-alerted:{store['store_id']}:{line['sku_id']}"
                        if self.r.set(stockout_key, "1", nx=True, ex=3600):
                            stockout = event_envelope("stock_out", f"{store['store_id']}:{line['sku_id']}", {"store_id": store["store_id"], "sku_id": line["sku_id"], "reason": "order_reservation"})
                            self.r.xadd("qc:outbox", {"topic": "quickcart_alerts", "value": json.dumps(stockout, separators=(",", ":"))})
                            self.r.publish("qc:events", json.dumps({"type": "alert.created", "event_time": stockout["event_time"], "data": stockout["payload"]}))
                    if stock and stock["available"] <= int(stock.get("reorder_point", 0)):
                        alert_key = f"qc:lowstock-alerted:{store['store_id']}:{line['sku_id']}"
                        if self.r.set(alert_key, "1", nx=True, ex=3600):
                            alert = event_envelope("low_stock", f"{store['store_id']}:{line['sku_id']}", {"store_id": store["store_id"], "sku_id": line["sku_id"], "available_stock": stock["available"], "reorder_point": int(stock.get("reorder_point", 0))})
                            self.r.xadd("qc:outbox", {"topic": "quickcart_alerts", "value": json.dumps(alert, separators=(",", ":"))})
                            self.r.publish("qc:events", json.dumps({"type": "alert.created", "event_time": alert["event_time"], "data": alert["payload"]}))
                return order
            if result[1] == "duplicate_order":
                duplicate = self.get_order(order_id)
                if duplicate:
                    return duplicate
            reasons.append(f"{store['store_id']}:{result[1]}")

        msg = "No store can fulfil the complete basket. " + "; ".join(reasons[:6])
        self._record_rejection(
            order_id,
            "low_inventory",
            msg,
            {
                "skus": [f"{it['sku_id']}x{it['quantity']}" for it in items],
                "cart_value": round(cart_value, 2),
                "stores_evaluated": len(candidates),
                "top_reasons": reasons[:4],
            },
        )
        raise LookupError(msg)

    def get_order(self, order_id: str):
        raw = self.r.hget(f"qc:order:{order_id}", "order_json")
        return json.loads(raw) if raw else None

    def update_status(self, order_id: str, status: str) -> dict | None:
        order = self.get_order(order_id)
        if not order:
            return None
        current = order["status"]
        allowed = {
            "accepted": {"picking", "cancelled"},
            "picking": {"packed", "cancelled"},
            "packed": {"rider_assigned", "cancelled"},
            "rider_assigned": {"picked_up", "cancelled"},
            "picked_up": {"delivered"},
        }
        if status not in allowed.get(current, set()):
            raise ValueError(f"Invalid order transition: {current} -> {status}")

        candidates = [None]
        if status == "rider_assigned":
            store = self.r.hgetall(f"qc:store:{order['selected_store_id']}")
            if not store:
                raise ValueError("Selected store is unavailable")
            found = self.r.geosearch(
                "qc:riders:geo",
                longitude=float(store["longitude"]),
                latitude=float(store["latitude"]),
                radius=10,
                unit="km",
                sort="ASC",
                withdist=True,
            )
            candidates = [c[0] if isinstance(c, (list, tuple)) else c for c in found]
            if not candidates:
                raise ValueError("No available rider within 10 km of the selected store")

        last_result = -2
        for rider_id in candidates:
            updated = dict(order)
            if status == "rider_assigned":
                updated["assigned_rider_id"] = rider_id
            updated["status"] = status
            updated["updated_at"] = datetime.now(timezone.utc).isoformat()
            event = event_envelope("order_status_changed", order_id, updated)
            websocket_event = {"type": "order.updated", "event_time": event["event_time"], "data": updated}
            item_count = len(updated["items"]) if status in {"delivered", "cancelled"} else 0
            transition_rider_id = rider_id
            if status in {"delivered", "cancelled"} and not transition_rider_id:
                transition_rider_id = order.get("assigned_rider_id")
            keys = [
                f"qc:order:{order_id}",
                "qc:outbox",
                f"qc:store:{updated['selected_store_id']}:active_order_count",
                "qc:orders:active",
                f"qc:rider:{transition_rider_id}" if transition_rider_id else "qc:noop:rider",
                f"qc:rider:assignment:{transition_rider_id}" if transition_rider_id else "qc:noop:assignment",
            ]
            if item_count:
                keys.extend(self.inventory.key(updated["selected_store_id"], item["sku_id"]) for item in updated["items"])
            args = [
                current,
                status,
                json.dumps(updated, separators=(",", ":")),
                json.dumps(event, separators=(",", ":")),
                json.dumps(websocket_event, separators=(",", ":")),
                str(item_count),
            ]
            args.extend(str(item["quantity"]) for item in updated["items"][:item_count])
            result = int(self.r.eval(TRANSITION_LUA, len(keys), *keys, *args))
            if result == 1:
                if status == "rider_assigned":
                    self.r.lpush("qc:events:debug", f"rider assigned {rider_id} to {order_id}")
                if status == "delivered":
                    try:
                        self.r.incr("qc:metrics:orders_delivered")
                    except Exception:
                        pass
                if status == "cancelled":
                    try:
                        self.r.incr("qc:metrics:orders_cancelled")
                    except Exception:
                        pass
                    for item in updated["items"]:
                        self._emit_inventory_event(updated["selected_store_id"], item["sku_id"], int(item["quantity"]), "order_cancelled", order_id)
                return updated
            last_result = result
            if result == -2 and status == "rider_assigned":
                continue
            if result == -1:
                raise ValueError("Order changed concurrently; refresh the order and retry")
            if result == -3:
                raise ValueError("Inventory reservation is no longer active")

        if status == "rider_assigned":
            raise ValueError("No available rider within 10 km of the selected store")
        raise ValueError(f"Order transition failed ({last_result})")

    def _nearest_available_rider_distance(self, store: dict) -> float:
        candidates = self.r.geosearch(
            "qc:riders:geo",
            longitude=store["longitude"],
            latitude=store["latitude"],
            radius=10,
            unit="km",
            sort="ASC",
            withdist=True,
        )
        for candidate in candidates:
            try:
                rider_id, distance = candidate[0], float(candidate[1])
                if self.r.hget(f"qc:rider:{rider_id}", "status") == "available":
                    return max(0.0, distance)
            except (TypeError, ValueError, IndexError):
                continue
        return 2.0
