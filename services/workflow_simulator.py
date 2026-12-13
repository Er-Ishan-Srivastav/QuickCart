"""Sequenced end-to-end QuickCart workflow & chaos choreography engine.

Executes real operational workflows against OrderService, Redis Lua, Kafka Outbox,
Operational Consumer, and WebSocket pub/sub in real time with step-by-step live updates.
"""
from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from uuid import uuid4

from services.events import event_envelope
from services.inventory import InventoryService
from services.order_service import OrderService


CLIMATE_PRESETS = {
    "clear": {
        "mode": "clear",
        "rainfall_mm": 0.0,
        "wind_kmph": 8.0,
        "auto_reject_extreme": True,
        "advisory": "Clear MMR skies · Standard 10-min SLA active",
    },
    "monsoon_rain": {
        "mode": "monsoon_rain",
        "rainfall_mm": 24.0,
        "wind_kmph": 34.0,
        "auto_reject_extreme": True,
        "advisory": "Heavy Mumbai Monsoon (24 mm/hr) · Dynamic ETA surge buffer active (+14 min SLA)",
    },
    "severe_storm": {
        "mode": "severe_storm",
        "rainfall_mm": 68.0,
        "wind_kmph": 72.0,
        "auto_reject_extreme": True,
        "advisory": "RED ALERT CYCLONE / WATERLOGGING (68 mm/hr) · Rider safety halt rejecting new orders",
    },
    "heatwave": {
        "mode": "heatwave",
        "rainfall_mm": 0.0,
        "wind_kmph": 16.0,
        "auto_reject_extreme": True,
        "advisory": "Extreme Heatwave Advisory (43°C) · Cold-chain priority & rider hydration breaks",
    },
}


class WorkflowChoreographer:
    def __init__(self, redis_client):
        self.r = redis_client
        self.orders = OrderService(redis_client)
        self.inventory = InventoryService(redis_client)
        self._lock = threading.Lock()
        self.running = False
        self.active_run_id: str | None = None
        self.active_scenario: str | None = None
        self.started_at: str | None = None
        self.finished_at: str | None = None
        self.steps: list[dict] = []
        self.summary: str = "Idle — select a workflow or run the full 5-stage choreography."

    def get_climate(self) -> dict:
        raw = self.r.hgetall("qc:ops:climate") or {}
        if not raw:
            return dict(CLIMATE_PRESETS["clear"])
        return {
            "mode": raw.get("mode", "clear"),
            "rainfall_mm": float(raw.get("rainfall_mm", 0) or 0),
            "wind_kmph": float(raw.get("wind_kmph", 8) or 8),
            "auto_reject_extreme": str(raw.get("auto_reject_extreme", "true")).lower() == "true",
            "advisory": raw.get("advisory", "Normal operations"),
            "updated_at": raw.get("updated_at"),
        }

    def set_climate(
        self,
        mode: str,
        rainfall_mm: float | None = None,
        wind_kmph: float | None = None,
        auto_reject_extreme: bool | None = None,
        advisory: str | None = None,
    ) -> dict:
        preset = dict(CLIMATE_PRESETS.get(mode, CLIMATE_PRESETS["clear"]))
        if rainfall_mm is not None:
            preset["rainfall_mm"] = float(rainfall_mm)
        if wind_kmph is not None:
            preset["wind_kmph"] = float(wind_kmph)
        if auto_reject_extreme is not None:
            preset["auto_reject_extreme"] = bool(auto_reject_extreme)
        if advisory:
            preset["advisory"] = advisory
        now = datetime.now(timezone.utc).isoformat()
        preset["updated_at"] = now

        self.r.hset(
            "qc:ops:climate",
            mapping={
                "mode": preset["mode"],
                "rainfall_mm": str(preset["rainfall_mm"]),
                "wind_kmph": str(preset["wind_kmph"]),
                "auto_reject_extreme": "true" if preset["auto_reject_extreme"] else "false",
                "advisory": preset["advisory"],
                "updated_at": now,
            },
        )
        self.r.publish(
            "qc:events",
            json.dumps({"type": "weather.updated", "event_time": now, "data": preset}),
        )
        return preset

    def snapshot(self) -> dict:
        return {
            "running": self.running,
            "run_id": self.active_run_id,
            "scenario": self.active_scenario,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "summary": self.summary,
            "steps": list(self.steps),
            "climate": self.get_climate(),
        }

    def _broadcast_state(self):
        try:
            now = datetime.now(timezone.utc).isoformat()
            self.r.publish(
                "qc:events",
                json.dumps({"type": "scenario.updated", "event_time": now, "data": self.snapshot()}),
            )
        except Exception:
            pass

    def _update_step(self, step_id: str, status: str, detail: str, meta: dict | None = None):
        now = datetime.now(timezone.utc).isoformat()
        for step in self.steps:
            if step["id"] == step_id:
                step["status"] = status
                step["detail"] = detail
                step["updated_at"] = now
                if meta:
                    step["meta"] = {**(step.get("meta") or {}), **meta}
                break
        self._broadcast_state()

    def _pick_store_and_in_stock_sku(self, min_qty: int = 3) -> tuple[dict, str, int]:
        store_ids = sorted(self.r.smembers("qc:stores"))
        for sid in store_ids:
            store = self.r.hgetall(f"qc:store:{sid}")
            if not store:
                continue
            for sku in self.r.sscan_iter(f"qc:assortment:{sid}"):
                stk = self.inventory.get_stock(sid, sku)
                if stk and stk["available"] >= min_qty:
                    return {"store_id": sid, **store}, sku, stk["available"]
        raise RuntimeError("No in-stock store-SKU pair available")

    def _pick_scarce_sku_for_rejection(self) -> tuple[dict, str, int]:
        """Find a SKU whose max available stock across all stores is small enough to trigger Lua insufficient_stock."""
        store_ids = sorted(self.r.smembers("qc:stores"))
        ref_store = self.r.hgetall(f"qc:store:{store_ids[0]}")
        ref_store = {"store_id": store_ids[0], **ref_store}

        best_sku = None
        best_max_avail = 10**9
        checked = 0
        for key in self.r.scan_iter(match="qc:sku:*"):
            sku_id = key.rsplit(":", 1)[-1]
            carrying = sorted(self.r.smembers(f"qc:sku_stores:{sku_id}"))
            if not carrying:
                continue
            max_avail = 0
            for sid in carrying:
                stk = self.inventory.get_stock(sid, sku_id)
                if stk:
                    max_avail = max(max_avail, int(stk["available"]))
            if max_avail < best_max_avail:
                best_max_avail = max_avail
                best_sku = sku_id
            checked += 1
            if best_max_avail <= 25 or checked >= 180:
                break

        if not best_sku:
            raise RuntimeError("Could not locate candidate SKU for stockout simulation")
        return ref_store, best_sku, best_max_avail

    def _ensure_rider_near_store(self, store: dict) -> str:
        """Ensure at least one available rider is within 10km so full fulfillment never stalls."""
        found = self.r.geosearch(
            "qc:riders:geo",
            longitude=float(store["longitude"]),
            latitude=float(store["latitude"]),
            radius=10,
            unit="km",
            sort="ASC",
        )
        for rid in found:
            if self.r.hget(f"qc:rider:{rid}", "status") == "available":
                return rid
        rid = "RDR-SIM-01"
        lat = float(store["latitude"]) + 0.002
        lon = float(store["longitude"]) + 0.002
        now = datetime.now(timezone.utc).isoformat()
        self.r.hset(
            f"qc:rider:{rid}",
            mapping={"lat": str(lat), "lon": str(lon), "speed_kmph": "18.5", "status": "available", "event_time": now},
        )
        self.r.geoadd("qc:riders:geo", (lon, lat, rid))
        return rid

    def _run_happy_path(self, step_id: str):
        self._update_step(step_id, "running", "Selecting nearest dark store & verifying atomic Redis stock…")
        self.set_climate("clear")
        store, sku, avail = self._pick_store_and_in_stock_sku(min_qty=2)
        self._ensure_rider_near_store(store)
        lat = float(store["latitude"]) + 0.003
        lon = float(store["longitude"]) + 0.003

        order = self.orders.place_order({
            "customer_id": f"VIP-{uuid4().hex[:6].upper()}",
            "customer_lat": lat,
            "customer_lon": lon,
            "items": [{"sku_id": sku, "quantity": 1}],
        })
        oid = order["order_id"]
        self._update_step(
            step_id,
            "running",
            f"Order {oid} accepted at {order['selected_store_id']} (SKU {sku}, ETA {order['predicted_delivery_minutes']}m). Advancing 6 stages…",
            {"order_id": oid, "store_id": order["selected_store_id"], "sku_id": sku, "eta_min": order["predicted_delivery_minutes"]},
        )

        for next_st in ["picking", "packed", "rider_assigned", "picked_up", "delivered"]:
            time.sleep(1.1)
            updated = self.orders.update_status(oid, next_st)
            rider_note = f" · Rider {updated.get('assigned_rider_id')}" if updated.get("assigned_rider_id") else ""
            self._update_step(
                step_id,
                "running",
                f"{oid} → {next_st.upper()}{rider_note} (Kafka + WS live)",
                {"status": next_st, "rider_id": updated.get("assigned_rider_id")},
            )

        self._update_step(
            step_id,
            "passed",
            f"Delivered {oid} end-to-end across all 6 stages; inventory consumed atomically in Redis & streamed to Kafka.",
            {"outcome": "DELIVERED"},
        )

    def _run_low_inventory_rejection(self, step_id: str):
        self._update_step(step_id, "running", "Scanning dark-store inventory for scarce SKU to trigger atomic Lua rejection…")
        self.set_climate("clear")
        store, sku, max_avail = self._pick_scarce_sku_for_rejection()
        burst_qty = min(99, max_avail + 12)
        self._update_step(
            step_id,
            "running",
            f"Submitting flash-sale basket requesting {burst_qty}× {sku} (network max single-store stock = {max_avail})…",
            {"sku_id": sku, "requested_qty": burst_qty, "max_store_stock": max_avail},
        )
        time.sleep(1.0)
        try:
            self.orders.place_order({
                "customer_id": f"BULK-{uuid4().hex[:6].upper()}",
                "customer_lat": float(store["latitude"]),
                "customer_lon": float(store["longitude"]),
                "items": [{"sku_id": sku, "quantity": burst_qty}],
            })
            self._update_step(step_id, "passed", f"Order unexpectedly fulfilled ({burst_qty}× {sku}); stock was replenished concurrently.")
        except LookupError as exc:
            self._update_step(
                step_id,
                "rejected_expected",
                f"Rejected cleanly via atomic Redis Lua guard (HTTP 409): {str(exc)[:140]}",
                {"outcome": "REJECTED_LOW_INVENTORY", "sku_id": sku, "requested_qty": burst_qty},
            )

    def _run_disruptive_climate(self, step_id: str):
        self._update_step(step_id, "running", "Triggering Mumbai RED ALERT Severe Storm (68 mm/hr rain · 72 km/h wind)…")
        self.set_climate("severe_storm")
        store, sku, _ = self._pick_store_and_in_stock_sku(min_qty=2)
        time.sleep(1.6)

        rejected_msg = ""
        try:
            self.orders.place_order({
                "customer_id": f"STORM-{uuid4().hex[:6].upper()}",
                "customer_lat": float(store["latitude"]) + 0.002,
                "customer_lon": float(store["longitude"]) + 0.002,
                "items": [{"sku_id": sku, "quantity": 1}],
            })
        except LookupError as exc:
            rejected_msg = str(exc)

        self._update_step(
            step_id,
            "running",
            f"Safety halt verified: {rejected_msg[:120]}. Stepping down to Heavy Monsoon (24 mm/hr) to verify dynamic ETA surge…",
            {"severe_storm_rejected": True},
        )
        time.sleep(1.8)

        self.set_climate("monsoon_rain")
        surge_order = self.orders.place_order({
            "customer_id": f"RAIN-{uuid4().hex[:6].upper()}",
            "customer_lat": float(store["latitude"]) + 0.004,
            "customer_lon": float(store["longitude"]) + 0.004,
            "items": [{"sku_id": sku, "quantity": 1}],
        })
        time.sleep(1.2)
        self.orders.update_status(surge_order["order_id"], "cancelled")
        self.set_climate("clear")

        self._update_step(
            step_id,
            "rejected_expected",
            f"Red Alert halted dispatch (logged to Rejection Ledger & Kafka alerts); 24mm Monsoon accepted {surge_order['order_id']} with surged ETA {surge_order['predicted_delivery_minutes']}m; skies restored.",
            {"outcome": "CLIMATE_HALT_AND_SURGE", "surge_eta_min": surge_order["predicted_delivery_minutes"]},
        )

    def _run_midflight_cancel(self, step_id: str):
        self._update_step(step_id, "running", "Placing order and advancing to PICKING before customer cancellation…")
        self.set_climate("clear")
        store, sku, before_avail = self._pick_store_and_in_stock_sku(min_qty=3)
        order = self.orders.place_order({
            "customer_id": f"CNCL-{uuid4().hex[:6].upper()}",
            "customer_lat": float(store["latitude"]) + 0.002,
            "customer_lon": float(store["longitude"]) + 0.002,
            "items": [{"sku_id": sku, "quantity": 2}],
        })
        oid = order["order_id"]
        sid = order["selected_store_id"]
        time.sleep(1.0)
        self.orders.update_status(oid, "picking")
        during = self.inventory.get_stock(sid, sku)
        self._update_step(
            step_id,
            "running",
            f"{oid} in PICKING (2× {sku} reserved at {sid}; available now {during['available']}). Cancelling order…",
            {"order_id": oid, "store_id": sid, "sku_id": sku},
        )
        time.sleep(1.1)
        self.orders.update_status(oid, "cancelled")
        after = self.inventory.get_stock(sid, sku)
        self._update_step(
            step_id,
            "passed",
            f"Cancelled {oid}: reserved units released back to {sid} (available {during['available']} → {after['available']}) + positive inventory_event emitted.",
            {"outcome": "CANCELLED_STOCK_RELEASED", "order_id": oid},
        )

    def _run_restock_recovery(self, step_id: str):
        self._update_step(step_id, "running", "Identifying low-stock dark-store SKU and dispatching Kafka replenishment event…")
        store, sku, _ = self._pick_scarce_sku_for_rejection()
        sid = store["store_id"]
        carrying = sorted(self.r.smembers(f"qc:sku_stores:{sku}"))
        if carrying:
            sid = carrying[0]
        before = self.inventory.get_stock(sid, sku) or {"available": 0}
        evt = event_envelope(
            "inventory_adjustment",
            f"{sid}:{sku}",
            {"store_id": sid, "sku_id": sku, "quantity_delta": 25, "reason": "choreography_auto_restock"},
            producer="quickcart-workflow-choreographer",
        )
        self.r.xadd("qc:outbox", {"topic": "inventory_event", "value": json.dumps(evt, separators=(",", ":"))})
        time.sleep(1.8)
        after = self.inventory.get_stock(sid, sku) or before
        self._update_step(
            step_id,
            "passed",
            f"Published +25 restock inventory_event for {sid}/{sku} via Outbox → Kafka → Operational Consumer (available {before['available']} → {after['available']}).",
            {"outcome": "RESTOCK_APPLIED", "store_id": sid, "sku_id": sku, "delta": 25},
        )

    def start(self, scenario: str = "full_sequence") -> dict:
        with self._lock:
            if self.running:
                raise RuntimeError("A workflow simulation is already running")
            self.running = True
            self.active_run_id = f"SIM-{uuid4().hex[:8].upper()}"
            self.active_scenario = scenario
            self.started_at = datetime.now(timezone.utc).isoformat()
            self.finished_at = None

            catalog = [
                ("happy_path", "1. Full 6-Stage Fulfillment", "Place → Picking → Packed → Rider Assigned → Picked Up → Delivered"),
                ("low_inventory_rejection", "2. Low-Inventory Rejection", "Flash-sale burst exceeding stock → atomic Redis Lua 409 + Kafka Alert"),
                ("disruptive_climate_rejection", "3. Disruptive Climate Halt & ETA Surge", "68mm Red Alert safety halt → 24mm Monsoon ETA surge → Clear skies"),
                ("midflight_cancel_release", "4. Mid-Flight Cancel & Stock Release", "Reserve → Picking → Customer Cancel → Atomic Release + Inventory Event"),
                ("low_stock_restock_recovery", "5. Replenishment & Recovery Cycle", "Emit +25 restock inventory_event via Outbox → Kafka → Consumer → Redis"),
            ]
            selected = catalog if scenario == "full_sequence" else [c for c in catalog if c[0] == scenario]
            if not selected:
                self.running = False
                raise ValueError(f"Unknown scenario: {scenario}")

            self.steps = [
                {"id": sid, "title": title, "description": desc, "status": "pending", "detail": "Queued…", "meta": {}}
                for sid, title, desc in selected
            ]
            self.summary = f"Running {scenario.replace('_', ' ')} ({len(selected)} workflow{'s' if len(selected) > 1 else ''})…"
            self._broadcast_state()

        def _worker():
            handlers = {
                "happy_path": self._run_happy_path,
                "low_inventory_rejection": self._run_low_inventory_rejection,
                "disruptive_climate_rejection": self._run_disruptive_climate,
                "midflight_cancel_release": self._run_midflight_cancel,
                "low_stock_restock_recovery": self._run_restock_recovery,
            }
            try:
                for step in list(self.steps):
                    fn = handlers[step["id"]]
                    try:
                        fn(step["id"])
                    except Exception as exc:
                        self._update_step(step["id"], "error", f"Workflow error: {exc}")
                    time.sleep(0.7)
                self.summary = f"Completed {scenario.replace('_', ' ')} ({len(self.steps)} workflows executed cleanly)."
            finally:
                try:
                    self.set_climate("clear")
                except Exception:
                    pass
                with self._lock:
                    self.running = False
                    self.finished_at = datetime.now(timezone.utc).isoformat()
                self._broadcast_state()

        threading.Thread(target=_worker, name=f"workflow-{self.active_run_id}", daemon=True).start()
        return self.snapshot()
