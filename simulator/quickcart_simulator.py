"""Generate fresh customer baskets and rider/inventory events for a live demo."""
import argparse,csv,random,time,uuid
from pathlib import Path
from datetime import datetime,timezone
import requests
from kafka import KafkaProducer
from services.config import settings
from services.events import event_envelope

def rows(path):
    with open(path,newline="",encoding="utf-8") as f: return list(csv.DictReader(f))



def _order_lifecycle_loop(api_base: str):
    """Continuously advance live orders through picking -> packed -> rider_assigned -> out_for_delivery -> delivered."""
    import time as _t
    import requests as _req

    next_stage = {
        "accepted": "picking",
        "picking": "packed",
        "packed": "rider_assigned",
        "rider_assigned": "out_for_delivery",
        "out_for_delivery": "delivered",
    }
    _t.sleep(3)
    logged_err = False
    while True:
        try:
            resp = _req.get(f"{api_base}/api/v1/ops/overview", timeout=4)
            if resp.ok:
                orders = (resp.json() or {}).get("orders") or []
                progressed = 0
                for o in orders[:24]:
                    cur = o.get("status")
                    nxt = next_stage.get(cur)
                    if not nxt:
                        continue
                    url = api_base + "/api/v1/orders/{order_id}/status".format(order_id=o["order_id"])
                    r2 = _req.request(
                        "PATCH",
                        url,
                        json={"status": nxt},
                        timeout=4,
                    )
                    if r2.ok:
                        progressed += 1
                    elif not logged_err:
                        print(f"[order-lifecycle] HTTP {r2.status_code} on PATCH {url}: {r2.text[:200]}", flush=True)
                        logged_err = True
                    if progressed >= 12:
                        break
        except Exception as exc:
            if not logged_err:
                print(f"[order-lifecycle] error: {exc}", flush=True)
                logged_err = True
        _t.sleep(2.0)


def main():
    import os as _os, threading as _th
    _api_base = (_os.getenv("API_BASE_URL") or _os.getenv("API_URL") or "http://api:8000").rstrip("/")
    _th.Thread(target=_order_lifecycle_loop, args=(_api_base,), name="order-lifecycle", daemon=True).start()
    p=argparse.ArgumentParser(); p.add_argument("--rate",type=float,default=settings.simulator_rate_per_sec); p.add_argument("--duration",type=int,default=0,help="Run forever when zero"); p.add_argument("--api",default=settings.simulator_api_url); p.add_argument("--seed",type=int,default=settings.simulator_seed); a=p.parse_args()
    root=Path(settings.dataset_dir); stores=rows(root/"dark_stores.csv"); caps=rows(root/"store_sku_capacity.csv"); skus=rows(root/"sku_catalogue.csv")
    by_store={s["store_id"]:[] for s in stores}
    for x in caps:
        if x["assortment_active_flag"] in {"1","True","true"}: by_store[x["store_id"]].append(x["sku_id"])
    sku_by_id={s["sku_id"]:s for s in skus}; rng=random.Random(a.seed)
    producer=KafkaProducer(bootstrap_servers=settings.kafka_servers,value_serializer=lambda v:__import__('json').dumps(v,separators=(",",":")).encode(),acks="all",retries=10,linger_ms=10,compression_type="gzip",enable_idempotence=True,max_in_flight_requests_per_connection=1)
    riders=[f"RDR{i:03d}" for i in range(1,101)]
    rider_home = {}
    rider_position = {}
    # Seed riders near fixed home stores; do not teleport available riders between stores.
    for idx,rid in enumerate(riders):
        base=stores[idx % len(stores)]
        position={"lat":float(base["latitude"])+rng.uniform(-0.006,0.006),
                  "lon":float(base["longitude"])+rng.uniform(-0.006,0.006)}
        rider_home[rid] = {"lat":float(base["latitude"]),"lon":float(base["longitude"])}
        rider_position[rid] = dict(position)
        e=event_envelope("rider_position",rid,{"rider_id":rid,**position,"speed_kmph":0,"status":"available"},"quickcart-simulator")
        producer.send("rider_location",e)
    producer.flush(15); time.sleep(2)
    rider_snapshot = {}
    last_rider_poll = 0.0
    start=time.monotonic(); count=0
    while not a.duration or time.monotonic()-start<a.duration:
        now=datetime.now(timezone.utc).isoformat(); store=rng.choice(stores); sid=store["store_id"]
        # Customer basket uses eligible SKUs from one synthetic store's assortment; order service still picks the nearest eligible store.
        basket=[]
        for sku in rng.sample(by_store[sid],k=rng.randint(1,5)):
            basket.append({"sku_id":sku,"quantity":rng.randint(1,3)})
        lat=float(store["latitude"])+rng.uniform(-0.012,0.012); lon=float(store["longitude"])+rng.uniform(-0.012,0.012)
        cart=sum(float(sku_by_id[x["sku_id"]]["list_price_inr"])*x["quantity"] for x in basket)
        try:
            response=requests.post(a.api.rstrip("/")+"/api/v1/orders",json={"customer_id":f"CUS-{rng.randint(1,10000):05d}","customer_lat":lat,"customer_lon":lon,"items":basket,"cart_value":round(cart,2),"rainfall_mm":rng.choice([0,0,0,1,4,8])},timeout=5)
            if response.status_code not in (201,): print("order rejected",response.status_code,response.text[:200],flush=True)
            else: count+=1
        except requests.RequestException as exc: print("API unavailable",exc,flush=True)
        if time.monotonic() - last_rider_poll >= 2:
            try:
                rider_snapshot = {x["rider_id"]: x for x in requests.get(a.api.rstrip("/")+"/api/v1/riders",timeout=3).json()}
            except (requests.RequestException, ValueError):
                pass
            last_rider_poll = time.monotonic()
        rid=rng.choice(riders)
        state=rider_snapshot.get(rid,{})
        position=rider_position[rid]
        assigned_order=state.get("assigned_order_id") if state.get("status")=="assigned" else None
        target=None
        if assigned_order:
            try:
                order_response=requests.get(a.api.rstrip("/")+f"/api/v1/orders/{assigned_order}",timeout=3)
                if order_response.ok:
                    order=order_response.json(); target=(float(order["customer_lat"]),float(order["customer_lon"]))
            except (requests.RequestException, KeyError, ValueError):
                target=None
        if target:
            # Move a visible step toward the assigned customer's coordinates.
            position["lat"] += (target[0]-position["lat"])*0.25
            position["lon"] += (target[1]-position["lon"])*0.25
            rider_status="assigned"
            speed=round(rng.uniform(12,32),1)
        else:
            home=rider_home[rid]
            position["lat"] += (home["lat"]-position["lat"])*0.15 + rng.uniform(-0.0003,0.0003)
            position["lon"] += (home["lon"]-position["lon"])*0.15 + rng.uniform(-0.0003,0.0003)
            rider_status="available"
            speed=round(rng.uniform(0,8),1)
        rider_event=event_envelope("rider_position",rid,{"rider_id":rid,"lat":position["lat"],"lon":position["lon"],"speed_kmph":speed,"status":rider_status},"quickcart-simulator")
        producer.send("rider_location",rider_event)
        if rng.random()<0.08:
            sku=rng.choice(by_store[sid])
            inventory_event=event_envelope("inventory_adjustment",f"{sid}:{sku}",{"store_id":sid,"sku_id":sku,"quantity_delta":rng.randint(5,20),"reason":"restock"},"quickcart-simulator")
            producer.send("inventory_event",inventory_event)
        producer.flush(2)
        if a.rate>0: time.sleep(max(0,1/a.rate))
    producer.close(); print({"accepted_orders":count,"elapsed_seconds":round(time.monotonic()-start,2)})

if __name__=="__main__": main()
