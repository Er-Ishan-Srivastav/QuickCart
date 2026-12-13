"""Builders for events that follow the shared integration contract."""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timezone
from typing import Optional

from .data import ReferenceData, StoreRef


def _utc_now(now: Optional[datetime] = None) -> datetime:
    value = now or datetime.now(timezone.utc)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _iso_utc(now: Optional[datetime] = None) -> str:
    return _utc_now(now).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _envelope(event_type: str, entity_id: str, payload: dict, now=None) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": 1,
        "event_time": _iso_utc(now),
        "producer": "quickcart-simulator",
        "entity_id": str(entity_id),
        "payload": payload,
    }


def build_order_events(
    data: ReferenceData,
    rng: random.Random,
    sequence: int,
    now: Optional[datetime] = None,
) -> tuple[dict, list[dict], StoreRef]:
    """Build one assortment-constrained order and its sale movements."""
    store = rng.choice(data.stores)
    eligible_skus = data.assortment[store.store_id]
    item_count = rng.randint(1, min(4, len(eligible_skus)))
    selected_skus = rng.sample(eligible_skus, item_count)

    items = []
    inventory_events = []
    cart_value = 0.0
    order_id = f"QCO-{uuid.uuid4().hex[:12].upper()}"
    customer_id = f"CUS-{rng.randint(1, 999999):06d}"
    event_time = _utc_now(now)

    # Customer coordinates are synthetic offsets around illustrative store coordinates.
    customer_lat = max(-90.0, min(90.0, store.latitude + rng.uniform(-0.006, 0.006)))
    customer_lon = max(-180.0, min(180.0, store.longitude + rng.uniform(-0.006, 0.006)))

    for sku_id in selected_skus:
        quantity = rng.randint(1, 3)
        unit_price = data.sku_prices.get(sku_id, 0.0)
        items.append({"sku_id": sku_id, "quantity": quantity})
        cart_value += unit_price * quantity

    order_payload = {
        "order_id": order_id,
        "customer_id": customer_id,
        "customer_lat": round(customer_lat, 6),
        "customer_lon": round(customer_lon, 6),
        "items": items,
        "cart_value": round(cart_value, 2),
        "requested_at": _iso_utc(event_time),
    }
    order_event = _envelope("order_placed", order_id, order_payload, event_time)

    # A sale is emitted once per line; reservation is not a second physical deduction.
    for item in items:
        sku_id = item["sku_id"]
        inventory_payload = {
            "store_id": store.store_id,
            "sku_id": sku_id,
            "quantity_delta": -item["quantity"],
            "reason": "sale",
            "order_id": order_id,
        }
        inventory_events.append(
            _envelope(
                "inventory_event",
                f"{store.store_id}:{sku_id}",
                inventory_payload,
                event_time,
            )
        )

    return order_event, inventory_events, store


def build_rider_location_event(
    data: ReferenceData,
    rng: random.Random,
    rider_id: str,
    now: Optional[datetime] = None,
) -> dict:
    store = rng.choice(data.stores)
    status = rng.choice(("available", "on_delivery"))
    speed = round(rng.uniform(0, 32), 1) if status == "on_delivery" else 0.0
    payload = {
        "rider_id": rider_id,
        "lat": round(max(-90.0, min(90.0, store.latitude + rng.uniform(-0.01, 0.01))), 6),
        "lon": round(max(-180.0, min(180.0, store.longitude + rng.uniform(-0.01, 0.01))), 6),
        "speed_kmph": speed,
        "status": status,
    }
    return _envelope("rider_location", rider_id, payload, now)
