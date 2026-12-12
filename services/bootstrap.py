"""Load reference dimensions and opening stock into Redis."""
import argparse
import csv
import json
from pathlib import Path
from services.config import settings
from services.redis_client import get_redis


def csv_rows(path):
    with open(path, newline="", encoding="utf-8") as f:
        yield from csv.DictReader(f)


def main():
    parser = argparse.ArgumentParser(description="Load QuickCart store, SKU, assortment and opening-stock dimensions")
    parser.add_argument("--reset", action="store_true", help="Clear existing QuickCart operational reference keys before reloading; requires no active orders")
    args = parser.parse_args()
    root=Path(settings.dataset_dir)
    required=["dark_stores.csv","sku_catalogue.csv","store_sku_capacity.csv"]
    missing=[x for x in required if not (root/x).exists()]
    if missing: raise SystemExit(f"Missing {missing} in DATASET_DIR={root}. Extract the FreshRetailNet-referenced archive first.")
    r=get_redis(); r.ping()
    if r.get("qc:bootstrap:complete") and not args.reset:
        raise SystemExit("QuickCart is already bootstrapped. Re-run with --reset only after stopping the simulator and confirming there are no active orders.")
    active_orders = sorted(r.smembers("qc:orders:active"))
    if not active_orders:
        # Recover safely if an older build predates the active-order index.
        for key in r.scan_iter(match="qc:order:*"):
            raw = r.hget(key, "order_json")
            if raw:
                try:
                    order = json.loads(raw)
                    if order.get("status") not in {"delivered", "cancelled"}:
                        active_orders.append(order.get("order_id", key))
                except json.JSONDecodeError:
                    active_orders.append(key)
    if active_orders:
        raise SystemExit(f"Refusing to bootstrap while active orders exist ({len(active_orders)}). Finish/cancel them first.")
    if args.reset:
        patterns = ("qc:store:*", "qc:sku:*", "qc:assortment:*", "qc:inventory:*", "qc:forecast:*",
                    "qc:rider:*", "qc:order:*", "qc:sku_stores:*", "qc:processed:*", "qc:lowstock-alerted:*", "qc:stockout-alerted:*",
                    "qc:sla-alerted:*", "qc:metrics:*", "qc:stream:*", "qc:spark:*")
        for pattern in patterns:
            batch = []
            for key in r.scan_iter(match=pattern, count=1000):
                batch.append(key)
                if len(batch) >= 500:
                    r.delete(*batch); batch.clear()
            if batch: r.delete(*batch)
        r.delete("qc:stores", "qc:stores:geo", "qc:riders:geo", "qc:orders:active", "qc:bootstrap:complete", "qc:outbox", "qc:dead_letter")
    stores=list(csv_rows(root/"dark_stores.csv")); skus=list(csv_rows(root/"sku_catalogue.csv"))
    r.delete("qc:stores","qc:stores:geo")
    for s in stores:
        sid=s["store_id"]
        r.sadd("qc:stores",sid)
        r.hset(f"qc:store:{sid}",mapping={"store_name":s["store_name"],"city":s["city"],"latitude":s["latitude"],"longitude":s["longitude"],"capacity_units":s["capacity_units"]})
        r.geoadd("qc:stores:geo",(float(s["longitude"]),float(s["latitude"]),sid))
    pipe=r.pipeline()
    for p in skus:
        pipe.hset(f"qc:sku:{p['sku_id']}",mapping={"product_name":p["product_name"],"brand":p["brand"],"category":p["category"],
              "subcategory":p["subcategory"],"list_price_inr":p["list_price_inr"],"pack_size":p["pack_size"]})
    pipe.execute()
    count=0
    for row in csv_rows(root/"store_sku_capacity.csv"):
        sid,sku=row["store_id"],row["sku_id"]
        if row["assortment_active_flag"] not in {"1","True","true"}: continue
        cap=int(float(row["max_on_hand_units"])); safety=int(float(row["safety_stock_units"])); reorder=int(float(row["reorder_point_units"]))
        # A reproducible opening-stock level, below capacity and above safety stock where possible.
        opening=min(cap,max(safety,round(cap*0.72)))
        pipe.sadd(f"qc:assortment:{sid}",sku)
        pipe.sadd(f"qc:sku_stores:{sku}",sid)
        pipe.hset(f"qc:inventory:{sid}:{sku}",mapping={"on_hand":opening,"reserved":0,"capacity":cap,
                "reorder_point":reorder,"safety_stock":safety})
        count+=1
        if count%1000==0: pipe.execute()
    pipe.execute()
    r.set("qc:bootstrap:complete","1")
    print(json.dumps({"stores":len(stores),"skus":len(skus),"active_store_sku":count,"redis":"connected"},indent=2))

if __name__=="__main__": main()
