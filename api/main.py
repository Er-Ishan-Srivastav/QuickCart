from contextlib import asynccontextmanager
import asyncio
import json
import time
from datetime import datetime, timezone
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from services.events import event_envelope
from services.inventory import InventoryService
from services.order_service import OrderService
from services.redis_client import get_redis
from services.saarthi_beacon import beacon_state, start_beacon_loop
from services.workflow_simulator import WorkflowChoreographer

r = None
orders = None
choreographer = None
active_ws_clients: set[WebSocket] = set()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global r, orders, choreographer
    r = get_redis()
    r.ping()
    orders = OrderService(r)
    choreographer = WorkflowChoreographer(r)
    start_beacon_loop(r, ws_client_count_fn=lambda: len(active_ws_clients))
    yield
    r.close()


app = FastAPI(title="QuickCart Operations API", version="3.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


class Item(BaseModel):
    sku_id: str
    quantity: int = Field(gt=0, le=100)


class OrderRequest(BaseModel):
    customer_id: str | None = None
    customer_lat: float
    customer_lon: float
    items: list[Item] = Field(min_length=1)
    cart_value: float = Field(default=0, ge=0)
    rainfall_mm: float = Field(default=0, ge=0)


class StatusRequest(BaseModel):
    status: str


class InventoryAdjustRequest(BaseModel):
    store_id: str
    sku_id: str
    quantity_delta: int = Field(ge=-500, le=1000)
    reason: str = Field(default="manual_restock", min_length=2, max_length=64)


class ClimateUpdateRequest(BaseModel):
    mode: str = Field(default="clear")
    rainfall_mm: float | None = Field(default=None, ge=0, le=200)
    wind_kmph: float | None = Field(default=None, ge=0, le=180)
    auto_reject_extreme: bool | None = None
    advisory: str | None = None


class ScenarioRunRequest(BaseModel):
    scenario: str = Field(default="full_sequence")


@app.get("/health")
def health():
    try:
        r.ping()
        return {
            "status": "ok",
            "redis": "connected",
            "bootstrap_complete": bool(r.get("qc:bootstrap:complete")),
            "saarthi_beacon": beacon_state.last_status,
            "climate": choreographer.get_climate() if choreographer else {"mode": "clear"},
            "server_time": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        raise HTTPException(503, str(e))


@app.get("/api/v1/ops/climate")
def get_climate():
    return choreographer.get_climate()


@app.post("/api/v1/ops/climate")
def update_climate(body: ClimateUpdateRequest):
    return choreographer.set_climate(
        mode=body.mode,
        rainfall_mm=body.rainfall_mm,
        wind_kmph=body.wind_kmph,
        auto_reject_extreme=body.auto_reject_extreme,
        advisory=body.advisory,
    )


@app.get("/api/v1/ops/rejections")
def list_rejections(limit: int = 40):
    safe_limit = max(1, min(limit, 100))
    raw_items = r.lrange("qc:ops:rejections", 0, safe_limit - 1)
    out = []
    for raw in raw_items:
        try:
            out.append(json.loads(raw))
        except Exception:
            continue
    return out


@app.get("/api/v1/ops/scenarios/state")
def get_scenario_state():
    return choreographer.snapshot()


@app.post("/api/v1/ops/scenarios/run", status_code=202)
def run_scenario(body: ScenarioRunRequest):
    try:
        return choreographer.start(body.scenario)
    except RuntimeError as exc:
        raise HTTPException(409, str(exc))
    except ValueError as exc:
        raise HTTPException(422, str(exc))


@app.get("/api/v1/stores")
def list_stores():
    ids = sorted(r.smembers("qc:stores"))
    out = []
    for sid in ids:
        s = r.hgetall(f"qc:store:{sid}")
        if s:
            out.append({"store_id": sid, **s})
    return out


@app.get("/api/v1/products")
def list_products(q: str | None = None, limit: int = 100, include_availability: bool = False):
    limit = max(1, min(limit, 2000))
    ids = sorted(r.scan_iter(match="qc:sku:*"))
    out = []
    query = (q or "").strip().lower()
    for key in ids:
        product = r.hgetall(key)
        product["sku_id"] = key.rsplit(":", 1)[-1]
        if not query or query in (product.get("product_name", "") + " " + product.get("category", "")).lower():
            out.append(product)
        if len(out) >= limit:
            break
    if include_availability and out:
        reads = []
        for product in out:
            sku = product["sku_id"]
            store_ids = sorted(r.smembers(f"qc:sku_stores:{sku}"))
            for store_id in store_ids:
                reads.append((product, store_id))
        pipe = r.pipeline(transaction=False)
        for product, store_id in reads:
            pipe.hmget(f"qc:inventory:{store_id}:{product['sku_id']}", "on_hand", "reserved")
        values = pipe.execute() if reads else []
        summary = {p["sku_id"]: {"available_units": 0, "stores_with_stock": 0} for p in out}
        for (product, store_id), row in zip(reads, values):
            if not row or row[0] is None:
                continue
            available = max(0, int(row[0]) - int(row[1] or 0))
            summary[product["sku_id"]]["available_units"] += available
            summary[product["sku_id"]]["stores_with_stock"] += int(available > 0)
        for product in out:
            stats = summary[product["sku_id"]]
            product.update(stats)
            product["is_available_anywhere"] = stats["available_units"] > 0
    return out


@app.get("/api/v1/stores/{store_id}/inventory")
def store_inventory(store_id: str, limit: int = 100):
    if not r.exists(f"qc:store:{store_id}"):
        raise HTTPException(404, "Unknown store")
    items = []
    for sku in r.sscan_iter(f"qc:assortment:{store_id}"):
        x = InventoryService(r).get_stock(store_id, sku)
        if x:
            items.append({"sku_id": sku, **x})
        if len(items) >= max(1, min(limit, 500)):
            break
    return items


@app.post("/api/v1/ops/inventory/adjust", status_code=202)
def adjust_inventory(body: InventoryAdjustRequest):
    if body.quantity_delta == 0:
        raise HTTPException(422, "quantity_delta must be non-zero")
    if not r.exists(f"qc:store:{body.store_id}"):
        raise HTTPException(404, f"Unknown store: {body.store_id}")
    if not r.exists(f"qc:inventory:{body.store_id}:{body.sku_id}"):
        raise HTTPException(404, f"SKU {body.sku_id} not stocked at {body.store_id}")

    evt = event_envelope(
        "inventory_adjustment",
        f"{body.store_id}:{body.sku_id}",
        {
            "store_id": body.store_id,
            "sku_id": body.sku_id,
            "quantity_delta": body.quantity_delta,
            "reason": body.reason,
        },
        producer="quickcart-ops-api",
    )
    r.xadd("qc:outbox", {"topic": "inventory_event", "value": json.dumps(evt, separators=(",", ":"))})
    return {
        "status": "queued",
        "event_id": evt["event_id"],
        "store_id": body.store_id,
        "sku_id": body.sku_id,
        "quantity_delta": body.quantity_delta,
        "reason": body.reason,
    }


@app.post("/api/v1/orders", status_code=201)
def create_order(body: OrderRequest):
    try:
        return orders.place_order(body.model_dump())
    except LookupError as e:
        raise HTTPException(409, str(e))
    except ValueError as e:
        raise HTTPException(422, str(e))
    except Exception as e:
        raise HTTPException(500, str(e))


@app.get("/api/v1/orders/{order_id}")
def get_order(order_id: str):
    result = orders.get_order(order_id)
    if not result:
        raise HTTPException(404, "Order not found")
    return result


@app.patch("/api/v1/orders/{order_id}/status")
def update_order(order_id: str, body: StatusRequest):
    try:
        result = orders.update_status(order_id, body.status)
    except ValueError as e:
        raise HTTPException(409, str(e))
    if not result:
        raise HTTPException(404, "Order not found")
    return result


@app.get("/api/v1/riders")
def list_riders():
    riders = []
    for key in r.scan_iter(match="qc:rider:*"):
        if ":assignment:" in key:
            continue
        item = r.hgetall(key)
        if item and item.get("lat") is not None:
            riders.append({"rider_id": key.rsplit(":", 1)[-1], **item})
    return riders


@app.get("/api/v1/ops/overview")
def ops_overview():
    active = []
    for order_id in r.smembers("qc:orders:active"):
        raw = r.hget(f"qc:order:{order_id}", "order_json")
        if raw:
            o = json.loads(raw)
            if o.get("status") not in {"delivered", "cancelled"}:
                active.append(o)
    active.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    low = []
    inventory_keys = list(r.scan_iter(match="qc:inventory:*", count=1000))
    health = {
        sid: {
            "store_id": sid, "active_skus": 0, "capacity_units": 0, "on_hand_units": 0,
            "reserved_units": 0, "available_units": 0, "low_stock_skus": 0, "out_of_stock_skus": 0,
        }
        for sid in r.smembers("qc:stores")
    }
    for offset in range(0, len(inventory_keys), 500):
        chunk = inventory_keys[offset:offset + 500]
        pipe = r.pipeline(transaction=False)
        for key in chunk:
            pipe.hmget(key, "on_hand", "reserved", "reorder_point", "capacity")
        for key, values in zip(chunk, pipe.execute()):
            on_hand, reserved, reorder, capacity = values
            if on_hand is None:
                continue
            _, sid, sku = key.split(":", 2)
            on_hand = int(on_hand)
            reserved = int(reserved or 0)
            available = max(0, on_hand - reserved)
            item = health.setdefault(
                sid,
                {
                    "store_id": sid, "active_skus": 0, "capacity_units": 0, "on_hand_units": 0,
                    "reserved_units": 0, "available_units": 0, "low_stock_skus": 0, "out_of_stock_skus": 0,
                },
            )
            item["active_skus"] += 1
            item["capacity_units"] += int(capacity or 0)
            item["on_hand_units"] += on_hand
            item["reserved_units"] += reserved
            item["available_units"] += available
            if available <= int(reorder or 0):
                item["low_stock_skus"] += 1
                low.append({"store_id": sid, "sku_id": sku, "available": available, "reorder_point": int(reorder or 0)})
            if available == 0:
                item["out_of_stock_skus"] += 1
    for item in health.values():
        capacity = item["capacity_units"]
        item["stock_coverage_pct"] = round(100 * item["available_units"] / capacity, 2) if capacity else 0.0
    inventory_health = sorted(health.values(), key=lambda x: x["stock_coverage_pct"])
    return {
        "active_orders": len(active),
        "low_stock_count": len(low),
        "low_stock": low[:100],
        "inventory_health": inventory_health,
        "orders": active[:100],
    }


@app.get("/api/v1/ops/restock")
def ops_restock(limit: int = 100):
    safe_limit = max(1, min(limit, 1000))
    ranked_key = "qc:forecast:ranked"

    if r.exists(ranked_key):
        members = r.zrevrange(ranked_key, 0, safe_limit - 1)
        pipe = r.pipeline(transaction=False)
        for member in members:
            store_id, sku_id = member.split(":", 1)
            pipe.hgetall(f"qc:forecast:{store_id}:{sku_id}")
        return [item for item in pipe.execute() if item]

    keys = list(r.scan_iter(match="qc:forecast:*", count=1000))
    out = []
    for offset in range(0, len(keys), 500):
        chunk = keys[offset:offset + 500]
        pipe = r.pipeline(transaction=False)
        for key in chunk:
            pipe.hgetall(key)
        out.extend(item for item in pipe.execute() if item)
    out.sort(key=lambda item: int(item.get("recommended_restock_qty", 0)), reverse=True)
    return out[:safe_limit]


@app.get("/api/v1/ops/forecast-health")
def ops_forecast_health():
    stream = r.hgetall("qc:stream:aggregations:health")
    forecast = r.hgetall("qc:forecast:summary")
    try:
        coverage_reasons = json.loads(forecast.get("coverage_reasons", "[]"))
    except (TypeError, ValueError):
        coverage_reasons = []

    return {
        "aggregation": {
            "status": stream.get("status", "unknown"),
            "started_at": stream.get("started_at"),
            "coverage_started_at": stream.get("coverage_started_at"),
            "heartbeat_at": stream.get("heartbeat_at"),
            "last_batch_id": stream.get("last_batch_id"),
            "last_batch_at": stream.get("last_batch_at"),
            "latest_event_time": stream.get("latest_event_time"),
        },
        "forecast": {
            "generated_at": forecast.get("generated_at"),
            "forecast_rows": int(forecast.get("forecast_rows", 0)),
            "source_counts": {
                "live": int(forecast.get("source_live", 0)),
                "historical_fallback": int(forecast.get("source_historical_fallback", 0)),
                "unavailable": int(forecast.get("source_unavailable", 0)),
            },
            "live_coverage_ready": forecast.get("live_coverage_ready", "false").lower() == "true",
            "coverage_minutes": float(forecast.get("coverage_minutes", 0)),
            "coverage_reasons": coverage_reasons,
            "selected_demand_method": forecast.get("selected_demand_method"),
            "ensemble_ml_weight": float(forecast.get("ensemble_ml_weight", 0)),
        },
    }


@app.get("/api/v1/ops/streaming")
def ops_streaming():
    stores = []
    for sid in sorted(r.smembers("qc:stores")):
        window_ids = r.zrevrange(f"qc:stream:store:{sid}:order_windows", 0, 0)
        if not window_ids:
            continue
        window_start = window_ids[0]
        order_key = f"qc:stream:store:{sid}:orders_5m:{window_start}"
        funnel_key = f"qc:stream:store:{sid}:funnel:{window_start}"
        values = r.hgetall(order_key)
        funnel = r.hgetall(funnel_key)
        if values:
            stores.append({
                "store_id": sid,
                "window_start": values.get("window_start", window_start),
                "window_end": values.get("window_end"),
                "orders": int(values.get("orders", 0)),
                "revenue_inr": round(int(values.get("revenue_paise", 0)) / 100, 2),
                "funnel": {k: int(v) for k, v in funnel.items() if k not in {"store_id", "window_start", "window_end"}},
            })
    return {
        "stores": stores,
        "aggregation_batches": int(r.get("qc:metrics:spark_aggregation_batches") or 0),
        "aggregation_windows": int(r.get("qc:metrics:spark_aggregation_windows") or 0),
    }


@app.get("/api/v1/ops/metrics")
def ops_metrics():
    fields = [
        "orders_accepted", "orders_delivered", "orders_cancelled",
        "orders_rejected_inventory", "orders_rejected_climate", "orders_rejected_total",
        "kafka_published", "operational_processed", "consumer_messages_handled",
        "duplicate_events", "dead_letter", "spark_processed", "sla_breaches",
    ]
    result = {key: int(r.get(f"qc:metrics:{key}") or 0) for key in fields}
    buckets = [int(r.get(f"qc:metrics:events:{int(time.time()) - i}") or 0) for i in range(10)]
    result["events_per_second_10s_avg"] = round(sum(buckets) / 10, 2)
    result["consumer_lag"] = int(r.get("qc:metrics:consumer_lag") or 0)
    result["spark_processing_p95_ms"] = float(r.get("qc:metrics:spark_processing_p95_ms") or 0)
    latency_values = [float(x) for x in r.lrange("qc:metrics:screen_latency_ms", 0, 499)]
    result["event_to_websocket_p95_ms"] = (
        round(sorted(latency_values)[int((len(latency_values) - 1) * 0.95)], 2) if latency_values else 0
    )
    ai = [float(x) for x in r.lrange("qc:metrics:ai_scoring_ms", 0, 499)]
    result["ai_scoring_p95_ms"] = round(sorted(ai)[int((len(ai) - 1) * 0.95)], 2) if ai else 0
    result["ws_clients"] = len(active_ws_clients)
    return result


@app.get("/api/v1/ops/telemetry")
def ops_telemetry():
    outbox_len = 0
    outbox_pending = 0
    dlq_count = 0
    try:
        outbox_len = int(r.xlen("qc:outbox"))
        pend = r.xpending("qc:outbox", "kafka-publishers")
        outbox_pending = int(pend.get("pending", 0)) if isinstance(pend, dict) else 0
    except Exception:
        pass
    try:
        dlq_count = int(r.xlen("qc:dead_letter"))
    except Exception:
        pass

    return {
        "beacon": {
            "status": beacon_state.last_status,
            "last_sent_ts": beacon_state.last_sent_ts,
            "push_count": beacon_state.push_count,
            "error": beacon_state.last_error,
            "metrics": beacon_state.last_payload,
        },
        "kafka_topics": beacon_state.topic_offsets,
        "outbox_length": outbox_len,
        "outbox_pending": outbox_pending,
        "dlq_count": dlq_count,
        "ws_clients": len(active_ws_clients),
        "server_time": datetime.now(timezone.utc).isoformat(),
    }


@app.websocket("/ws/v1/quickcart")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    active_ws_clients.add(ws)
    pubsub = r.pubsub()
    pubsub.subscribe("qc:events")
    try:
        while True:
            message = await asyncio.to_thread(pubsub.get_message, ignore_subscribe_messages=True, timeout=1.0)
            if message:
                data = message["data"]
                try:
                    event = json.loads(data)
                    event_time = event.get("event_time")
                    if event_time:
                        sent_at = datetime.now(timezone.utc)
                        source = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
                        latency = max(0, (sent_at - source).total_seconds() * 1000)
                        r.lpush("qc:metrics:screen_latency_ms", round(latency, 2))
                        r.ltrim("qc:metrics:screen_latency_ms", 0, 499)
                    await ws.send_text(data)
                except Exception:
                    break
            else:
                await asyncio.sleep(0.05)
    except WebSocketDisconnect:
        pass
    finally:
        active_ws_clients.discard(ws)
        pubsub.close()
