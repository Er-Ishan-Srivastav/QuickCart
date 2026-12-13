"""Mine 'Frequently Bought Together' (market-basket co-occurrence) rules from order history.

Reads historical_order_items.csv.gz (plus any live Redis orders), computes support,
confidence P(B|A), and lift P(A,B)/(P(A)*P(B)) for co-purchased SKU pairs, writes a
Gold lake JSONL artifact, and loads top recommendations per SKU into Redis for sub-10ms
serving on the QuickCart storefront.
"""
import csv
import gzip
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path

from services.config import settings
from services.redis_client import get_redis

TOP_K_PER_SKU = 8
MAX_BASKET_PAIR_SIZE = 20


def _detect_columns(fieldnames: list[str]) -> tuple[str, str]:
    lower_map = {f.lower(): f for f in fieldnames}
    order_col = lower_map.get("order_id") or next((f for f in fieldnames if "order" in f.lower()), None)
    sku_col = lower_map.get("sku_id") or next((f for f in fieldnames if "sku" in f.lower() or "product" in f.lower()), None)
    if not order_col or not sku_col:
        raise SystemExit(f"Could not detect order_id/sku_id columns in {fieldnames}")
    return order_col, sku_col


def load_historical_baskets(dataset_dir: Path) -> dict[str, set[str]]:
    path = dataset_dir / "historical_order_items.csv.gz"
    if not path.exists():
        raise SystemExit(f"Historical order items file not found: {path}")

    baskets: dict[str, set[str]] = defaultdict(set)
    with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        order_col, sku_col = _detect_columns(reader.fieldnames or [])
        for row in reader:
            oid = (row.get(order_col) or "").strip()
            sku = (row.get(sku_col) or "").strip()
            if oid and sku:
                baskets[oid].add(sku)
    return baskets


def merge_live_redis_baskets(r, baskets: dict[str, set[str]]) -> int:
    added = 0
    for key in r.scan_iter(match="qc:order:*", count=500):
        if key == "qc:orders:active":
            continue
        raw = r.hget(key, "order_json")
        if not raw:
            continue
        try:
            order = json.loads(raw)
            oid = order.get("order_id")
            skus = {item["sku_id"] for item in order.get("items", []) if item.get("sku_id")}
            if oid and skus:
                baskets[oid].update(skus)
                added += 1
        except Exception:
            continue
    return added


def main():
    dataset_dir = Path(settings.dataset_dir)
    lake_gold = Path(settings.data_lake_dir) / "gold"
    lake_gold.mkdir(parents=True, exist_ok=True)
    r = get_redis()

    baskets = load_historical_baskets(dataset_dir)
    live_merged = merge_live_redis_baskets(r, baskets)

    total_orders = len(baskets)
    if total_orders == 0:
        raise SystemExit("No orders found to build basket recommendations.")

    sku_freq: Counter[str] = Counter()
    pair_freq: Counter[tuple[str, str]] = Counter()
    multi_item_orders = 0

    for skus in baskets.values():
        unique = sorted(skus)
        for sku in unique:
            sku_freq[sku] += 1
        if len(unique) >= 2:
            multi_item_orders += 1
            for a, b in combinations(unique[:MAX_BASKET_PAIR_SIZE], 2):
                pair_freq[(a, b)] += 1

    adjacency: dict[str, list[dict]] = defaultdict(list)
    for (a, b), count in pair_freq.items():
        if count < 2:
            continue
        fa, fb = sku_freq[a], sku_freq[b]
        conf_ab = count / fa
        conf_ba = count / fb
        lift = (count * total_orders) / max(1, fa * fb)

        adjacency[a].append({
            "sku_id": b,
            "co_purchase_count": count,
            "confidence": round(conf_ab, 4),
            "lift": round(lift, 2),
        })
        adjacency[b].append({
            "sku_id": a,
            "co_purchase_count": count,
            "confidence": round(conf_ba, 4),
            "lift": round(lift, 2),
        })

    # Rank each SKU's companions by co-purchase count * log-smoothed lift
    ranked_rules: dict[str, list[dict]] = {}
    total_rules = 0
    for sku, neighbors in adjacency.items():
        neighbors.sort(key=lambda x: (x["co_purchase_count"] * min(x["lift"], 6.0), x["confidence"]), reverse=True)
        top = neighbors[:TOP_K_PER_SKU]
        ranked_rules[sku] = top
        total_rules += len(top)

    # Top globally co-purchased SKUs as cold-start fallback
    popular = [
        {"sku_id": sku, "order_count": cnt, "support": round(cnt / total_orders, 4)}
        for sku, cnt in sku_freq.most_common(12)
    ]

    # Write Gold lake JSONL artifact
    out_path = lake_gold / "basket_recommendations.jsonl"
    tmp_path = lake_gold / "basket_recommendations.jsonl.tmp"
    with tmp_path.open("w", encoding="utf-8") as fh:
        for sku, recs in sorted(ranked_rules.items()):
            fh.write(json.dumps({"sku_id": sku, "order_count": sku_freq[sku], "recommendations": recs}) + "\n")
    tmp_path.replace(out_path)

    # Load into Redis hot store in bounded pipelines
    pipe = r.pipeline(transaction=False)
    for idx, (sku, recs) in enumerate(ranked_rules.items(), start=1):
        pipe.set(f"qc:fbt:{sku}", json.dumps(recs, separators=(",", ":")))
        if idx % 500 == 0:
            pipe.execute()
            pipe = r.pipeline(transaction=False)
    pipe.set("qc:fbt:popular", json.dumps(popular, separators=(",", ":")))

    now = datetime.now(timezone.utc).isoformat()
    summary = {
        "generated_at": now,
        "orders_analyzed": total_orders,
        "multi_item_orders": multi_item_orders,
        "live_orders_merged": live_merged,
        "skus_with_rules": len(ranked_rules),
        "total_directed_rules": total_rules,
        "output": str(out_path),
    }
    pipe.hset("qc:fbt:summary", mapping={k: str(v) for k, v in summary.items()})
    pipe.execute()

    print(json.dumps(summary, indent=2))
    r.close()


if __name__ == "__main__":
    main()
