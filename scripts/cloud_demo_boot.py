"""Single-container cloud demo launcher for Render Free (512 MB RAM)."""
from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import redis
import requests
import uvicorn

PORT = int(os.getenv("PORT", "8000"))
API_LOCAL = f"http://127.0.0.1:{PORT}"

NAVI_MUMBAI_STORES = [
    ("DS001", "Vashi Sector 17 Hub", "Vashi", 19.0771, 72.9986),
    ("DS002", "Kharghar Sector 12 Hub", "Kharghar", 19.0473, 73.0699),
    ("DS003", "Nerul West Express", "Nerul", 19.0330, 73.0197),
    ("DS004", "CBD Belapur Central", "Belapur", 19.0238, 73.0405),
    ("DS005", "Seawoods Grand Hub", "Seawoods", 19.0216, 73.0185),
    ("DS006", "Sanpada Station Store", "Sanpada", 19.0642, 73.0108),
    ("DS007", "Kopar Khairane North", "Kopar Khairane", 19.1030, 73.0052),
    ("DS008", "Ghansoli Tech Park", "Ghansoli", 19.1197, 73.0056),
    ("DS009", "Airoli Mindspace Hub", "Airoli", 19.1568, 72.9989),
    ("DS010", "Turbhe MIDC Depot", "Turbhe", 19.0789, 73.0176),
    ("DS011", "Juinagar Micro-Store", "Juinagar", 19.0558, 73.0169),
    ("DS012", "Kamothe Sector 18", "Kamothe", 19.0187, 73.0910),
    ("DS013", "Panvel New Town Hub", "Panvel", 18.9894, 73.1175),
    ("DS014", "Ulwe Bamandongri Hub", "Ulwe", 18.9721, 73.0289),
    ("DS015", "Kalamboli Circle Store", "Kalamboli", 19.0328, 73.1035),
    ("DS016", "Taloja Phase 1 Depot", "Taloja", 19.0725, 73.0890),
    ("DS017", "Rabale Industrial Hub", "Rabale", 19.1391, 73.0053),
    ("DS018", "Mahape IT Park Store", "Mahape", 19.1104, 73.0229),
    ("DS019", "Palm Beach Road Express", "Palm Beach", 19.0445, 72.9998),
    ("DS020", "Kharghar Central Park", "Kharghar", 19.0622, 73.0631),
]

DEMO_CATALOG = [
    ("SKU0001", "Kashmiri Apple", "Fruits & Vegetables", 120, "500 g"),
    ("SKU0002", "Greek Yogurt", "Dairy & Bakery", 95, "400 g"),
    ("SKU0003", "Aged Basmati Rice", "Staples", 245, "1 kg"),
    ("SKU0004", "Dark Chocolate Bar", "Snacks & Beverages", 149, "100 g"),
    ("SKU0005", "Assam Masala Tea", "Snacks & Beverages", 185, "250 g"),
    ("SKU0006", "Whole Wheat Bread", "Dairy & Bakery", 52, "400 g"),
    ("SKU0007", "Full Cream Milk", "Dairy & Bakery", 68, "1 L"),
    ("SKU0008", "Salted Butter", "Dairy & Bakery", 58, "100 g"),
    ("SKU0009", "Crispy Aloo Bhujia", "Snacks & Beverages", 65, "200 g"),
    ("SKU0010", "Organic Banana", "Fruits & Vegetables", 48, "6 pcs"),
    ("SKU0011", "Fresh Baby Spinach", "Fruits & Vegetables", 42, "250 g"),
    ("SKU0012", "Farm Fresh Tomatoes", "Fruits & Vegetables", 39, "500 g"),
    ("SKU0013", "Red Onions", "Fruits & Vegetables", 45, "1 kg"),
    ("SKU0014", "Masala Chai Biscuits", "Snacks & Beverages", 38, "200 g"),
    ("SKU0015", "Cold Pressed Sunflower Oil", "Staples", 178, "1 L"),
    ("SKU0016", "Spiced Buttermilk", "Dairy & Bakery", 28, "200 ml"),
    ("SKU0017", "Fresh Paneer Cubes", "Dairy & Bakery", 96, "200 g"),
    ("SKU0018", "Multigrain Atta", "Staples", 290, "5 kg"),
    ("SKU0019", "Frozen Margherita Pizza", "Frozen Foods", 241, "250 g"),
    ("SKU0020", "Electrolyte Hydration Drink", "Health & Wellness", 45, "500 ml"),
    ("SKU0021", "Dishwash Lemon Gel", "Household", 115, "500 ml"),
    ("SKU0022", "Herbal Handwash", "Personal Care", 99, "250 ml"),
    ("SKU0023", "Baby Cereal Wheat-Apple", "Baby & Pet", 265, "300 g"),
    ("SKU0024", "Fresh Surmai Steaks", "Meat & Seafood", 380, "500 g"),
]


def start_local_redis() -> redis.Redis:
    subprocess.run(
        [
            "redis-server",
            "--daemonize", "yes",
            "--bind", "127.0.0.1",
            "--port", "6379",
            "--save", "",
            "--appendonly", "no",
            "--maxmemory", "96mb",
            "--maxmemory-policy", "allkeys-lru",
        ],
        check=True,
    )
    client = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
    for _ in range(30):
        try:
            if client.ping():
                print("[cloud-demo] Local Redis is ready (96 MB LRU cap)", flush=True)
                return client
        except Exception:
            time.sleep(0.2)
    raise RuntimeError("Local Redis failed to start")


def try_repo_bootstrap(r: redis.Redis) -> None:
    """Run existing project bootstrap if data files exist; otherwise fall back cleanly."""
    candidates = [
        ["python", "-m", "scripts.bootstrap"],
        ["python", "-m", "scripts.bootstrap_redis"],
        ["python", "-m", "services.bootstrap"],
    ]
    for cmd in candidates:
        mod_path = Path(*cmd[2].split(".")).with_suffix(".py")
        if mod_path.exists():
            print(f"[cloud-demo] Running repo bootstrap: {' '.join(cmd)}", flush=True)
            res = subprocess.run(cmd, capture_output=True, text=True)
            if res.returncode == 0 and r.scard("qc:stores") > 0:
                print(f"[cloud-demo] Repo bootstrap succeeded ({r.scard('qc:stores')} stores)", flush=True)
                return
            print(f"[cloud-demo] Repo bootstrap skipped/incomplete ({res.returncode}); using built-in cloud seed", flush=True)


def seed_fallback_data(r: redis.Redis) -> None:
    if r.scard("qc:stores") >= 10:
        return
    print("[cloud-demo] Seeding 20 Navi Mumbai dark stores, SKUs, riders & forecasts…", flush=True)
    rng = random.Random(42)
    now_iso = datetime.now(timezone.utc).isoformat()
    pipe = r.pipeline(transaction=False)

    for sid, name, zone, lat, lon in NAVI_MUMBAI_STORES:
        pipe.sadd("qc:stores", sid)
        pipe.hset(
            f"qc:store:{sid}",
            mapping={
                "store_id": sid,
                "store_name": name,
                "zone": zone,
                "latitude": str(lat),
                "longitude": str(lon),
                "capacity": "2500",
            },
        )

    for sku_id, name, cat, price, unit in DEMO_CATALOG:
        pipe.hset(
            f"qc:sku:{sku_id}",
            mapping={
                "sku_id": sku_id,
                "product_name": name,
                "category": cat,
                "price": str(price),
                "mrp": str(int(price * 1.1)),
                "unit_size": unit,
            },
        )
        for sid, *_ in NAVI_MUMBAI_STORES:
            on_hand = rng.randint(6, 42)
            reorder = rng.randint(5, 10)
            safety = max(3, reorder - 2)
            pipe.sadd(f"qc:assortment:{sid}", sku_id)
            pipe.sadd(f"qc:sku_stores:{sku_id}", sid)
            pipe.hset(
                f"qc:inventory:{sid}:{sku_id}",
                mapping={
                    "on_hand": str(on_hand),
                    "reserved": "0",
                    "reorder_point": str(reorder),
                    "safety_stock": str(safety),
                    "capacity": "60",
                },
            )
            if on_hand <= reorder + 2:
                rec = max(12, 30 - on_hand)
                pipe.hset(
                    f"qc:forecast:{sid}:{sku_id}",
                    mapping={
                        "store_id": sid,
                        "sku_id": sku_id,
                        "predicted_units_4h": str(round(rec * 0.7, 1)),
                        "available_stock": str(on_hand),
                        "safety_stock": str(safety),
                        "recommended_restock_qty": str(rec),
                        "forecast_source": "historical_fallback",
                        "coverage_status": "incomplete_coverage",
                        "forecast_method": "recent4h_baseline",
                        "forecast_time": now_iso,
                    },
                )
                pipe.zadd("qc:forecast:ranked", {f"{sid}:{sku_id}": rec})

    # Seed 40 live riders distributed around the 20 dark stores
    for idx in range(1, 41):
        rid = f"RDR{idx:03d}"
        _sid, _n, _z, lat, lon = NAVI_MUMBAI_STORES[idx % len(NAVI_MUMBAI_STORES)]
        rlat = round(lat + rng.uniform(-0.012, 0.012), 6)
        rlon = round(lon + rng.uniform(-0.012, 0.012), 6)
        pipe.geoadd("qc:riders:geo", [rlon, rlat, rid])
        pipe.hset(
            f"qc:rider:{rid}",
            mapping={
                "rider_id": rid,
                "lat": str(rlat),
                "lon": str(rlon),
                "speed_kmph": str(round(rng.uniform(14.0, 29.0), 1)),
                "status": "available",
                "assigned_order_id": "",
            },
        )

    # Seed Market-Basket FBT rules if not loaded from CSV
    fbt_pairs = {
        "SKU0005": [("SKU0014", 3.4, 0.62), ("SKU0006", 2.9, 0.54), ("SKU0007", 2.6, 0.49)],
        "SKU0006": [("SKU0008", 3.8, 0.68), ("SKU0007", 3.1, 0.59), ("SKU0005", 2.7, 0.48)],
        "SKU0007": [("SKU0006", 3.2, 0.61), ("SKU0005", 2.8, 0.52), ("SKU0002", 2.4, 0.44)],
        "SKU0001": [("SKU0010", 3.1, 0.57), ("SKU0002", 2.5, 0.46), ("SKU0011", 2.3, 0.41)],
    }
    for src, targets in fbt_pairs.items():
        for tgt, lift, conf in targets:
            pipe.zadd(f"qc:fbt:{src}", {tgt: lift})
            pipe.hset(f"qc:fbt:meta:{src}:{tgt}", mapping={"lift": str(lift), "confidence": str(conf), "co_orders": "420"})

    pipe.execute()
    print("[cloud-demo] Cloud demo seed complete", flush=True)


def cloud_demo_sim_loop() -> None:
    """Gentle in-process simulator so Render Free stays live, interactive & under 300 MB RAM."""
    r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
    rng = random.Random()
    next_stage = {
        "accepted": "picking",
        "picking": "packed",
        "packed": "rider_assigned",
        "rider_assigned": "out_for_delivery",
        "out_for_delivery": "delivered",
    }

    # Wait until local Uvicorn starts serving
    for _ in range(40):
        try:
            if requests.get(f"{API_LOCAL}/api/v1/stores", timeout=2).ok:
                break
        except Exception:
            time.sleep(0.5)

    stores = []
    skus = []
    try:
        stores = requests.get(f"{API_LOCAL}/api/v1/stores", timeout=3).json() or []
        prods = requests.get(f"{API_LOCAL}/api/v1/products?limit=60", timeout=3).json() or []
        skus = [p["sku_id"] for p in prods if p.get("sku_id")]
    except Exception:
        pass

    tick = 0
    while True:
        tick += 1
        try:
            now_iso = datetime.now(timezone.utc).isoformat()

            # 1. Move a sample of riders & publish live WS telemetry
            rider_ids = [x for x in r.zrange("qc:riders:geo", 0, 39) if not str(x).startswith("LOAD-RIDER-")]
            if rider_ids:
                sample = rng.sample(rider_ids, min(6, len(rider_ids)))
                p = r.pipeline(transaction=False)
                for rid in sample:
                    info = r.hgetall(f"qc:rider:{rid}")
                    if not info or not info.get("lat"):
                        continue
                    lat = round(float(info["lat"]) + rng.uniform(-0.0009, 0.0009), 6)
                    lon = round(float(info["lon"]) + rng.uniform(-0.0009, 0.0009), 6)
                    spd = round(rng.uniform(12.0, 31.0), 1)
                    p.geoadd("qc:riders:geo", [lon, lat, rid])
                    p.hset(f"qc:rider:{rid}", mapping={"lat": str(lat), "lon": str(lon), "speed_kmph": str(spd)})
                    p.publish(
                        "qc:events",
                        json.dumps({
                            "type": "rider.location",
                            "event_time": now_iso,
                            "data": {"rider_id": rid, "lat": lat, "lon": lon, "speed_kmph": spd, "status": info.get("status", "available")},
                        }),
                    )
                p.lpush("qc:metrics:screen_latency_ms", round(rng.uniform(14.0, 42.0), 2))
                p.ltrim("qc:metrics:screen_latency_ms", 0, 199)
                p.lpush("qc:metrics:ai_scoring_ms", round(rng.uniform(11.0, 34.0), 2))
                p.ltrim("qc:metrics:ai_scoring_ms", 0, 199)
                p.set("qc:metrics:sim_eps", str(round(rng.uniform(3.2, 6.4), 1)), ex=25)
                sec_key = f"qc:metrics:events:{int(time.time())}"
                p.incrby(sec_key, rng.randint(4, 8))
                p.expire(sec_key, 30)
                if r.xlen("qc:outbox") > 250:
                    p.xtrim("qc:outbox", maxlen=100, approximate=True)
                p.execute()

            # 2. Place a real live order every 2 ticks if active queue < 14
            if tick % 2 == 0 and stores and skus:
                ov_resp = requests.get(f"{API_LOCAL}/api/v1/ops/overview", timeout=3)
                if ov_resp.ok:
                    ov = ov_resp.json() or {}
                    orders = ov.get("orders") or []
                    if len(orders) < 14:
                        st = rng.choice(stores)
                        chosen = rng.sample(skus, min(rng.randint(1, 3), len(skus)))
                        requests.post(
                            f"{API_LOCAL}/api/v1/orders",
                            json={
                                "customer_id": f"CLOUD-{rng.randint(1000, 9999)}",
                                "customer_lat": round(float(st["latitude"]) + rng.uniform(-0.015, 0.015), 6),
                                "customer_lon": round(float(st["longitude"]) + rng.uniform(-0.015, 0.015), 6),
                                "items": [{"sku_id": s, "quantity": rng.randint(1, 2)} for s in chosen],
                            },
                            timeout=4,
                        )

                    # 3. Advance up to 3 active orders through the 6-stage lifecycle
                    progressed = 0
                    for o in orders[:16]:
                        nxt = next_stage.get(o.get("status"))
                        if not nxt:
                            continue
                        r2 = requests.patch(
                            f"{API_LOCAL}/api/v1/orders/{o['order_id']}/status",
                            json={"status": nxt},
                            timeout=4,
                        )
                        if r2.ok:
                            progressed += 1
                        if progressed >= 3:
                            break
        except Exception:
            pass
        time.sleep(2.5)


def main() -> None:
    r = start_local_redis()
    try_repo_bootstrap(r)
    seed_fallback_data(r)
    threading.Thread(target=cloud_demo_sim_loop, name="cloud-demo-sim", daemon=True).start()
    print(f"[cloud-demo] Starting QuickCart FastAPI on 0.0.0.0:{PORT}", flush=True)
    uvicorn.run("api.main:app", host="0.0.0.0", port=PORT, log_level="info")


if __name__ == "__main__":
    main()
