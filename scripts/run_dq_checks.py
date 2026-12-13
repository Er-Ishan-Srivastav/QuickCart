"""Live Lakehouse & Operational Data Quality verification across Bronze, Silver, Gold & Redis."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from services.config import settings
from services.redis_client import get_redis


def count_parquet_rows(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for root, dirnames, filenames in os.walk(path):
        # Skip active Spark staging / metadata directories
        dirnames[:] = [d for d in dirnames if not d.startswith("_") and not d.startswith(".")]
        for fname in filenames:
            if not fname.endswith(".parquet") or fname.startswith("."):
                continue
            fpath = Path(root) / fname
            try:
                total += pq.read_metadata(fpath).num_rows
            except (FileNotFoundError, OSError):
                continue
    return total


def main():
    lake = Path(settings.data_lake_dir)
    r = get_redis()

    checks = []

    def add(name: str, passed: bool, observed, expected):
        checks.append({
            "check": name,
            "passed": bool(passed),
            "observed": observed,
            "expected": expected,
        })

    bronze_rows = count_parquet_rows(lake / "bronze" / "events")
    silver_daily = count_parquet_rows(lake / "silver" / "store_sku_daily")
    silver_hourly = count_parquet_rows(lake / "silver" / "hourly_sales")
    gold_units = count_parquet_rows(lake / "gold" / "units_by_store_hour")
    gold_rev = count_parquet_rows(lake / "gold" / "orders_revenue_by_store_hour")
    gold_stockout = count_parquet_rows(lake / "gold" / "stockout_by_store_day")
    gold_profile = count_parquet_rows(lake / "gold" / "store_sku_demand_profile")

    add("bronze_events_non_empty", bronze_rows > 0, bronze_rows, "> 0")
    add("silver_store_sku_daily_populated", silver_daily >= 1_000_000, silver_daily, ">= 1,000,000")
    add("silver_hourly_sales_populated", silver_hourly >= 30_000_000, silver_hourly, ">= 30,000,000")
    add("gold_units_by_store_hour_populated", gold_units > 0, gold_units, "> 0")
    add("gold_orders_revenue_populated", gold_rev > 0, gold_rev, "> 0")
    add("gold_stockout_by_store_day_populated", gold_stockout > 0, gold_stockout, "> 0")
    add("gold_store_sku_demand_profile_complete", gold_profile == 24000, gold_profile, "== 24,000")

    jsonl_path = lake / "gold" / "restock_recommendations.jsonl"
    jsonl_total = 0
    jsonl_positive = 0
    if jsonl_path.exists():
        with jsonl_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                jsonl_total += 1
                rec = json.loads(line)
                if int(rec.get("recommended_restock_qty", 0)) > 0:
                    jsonl_positive += 1
    zcard = int(r.zcard("qc:forecast:ranked") or 0)
    add("forecast_jsonl_24k_records", jsonl_total == 24000, jsonl_total, "== 24,000")
    add("forecast_redis_ranked_matches_jsonl", zcard == jsonl_positive, zcard, f"== {jsonl_positive}")

    stores_count = int(r.scard("qc:stores") or 0)
    dlq_count = int(r.xlen("qc:dead_letter") or 0)
    bad_inv = 0
    checked_inv = 0
    for key in r.scan_iter(match="qc:inventory:*", count=1000):
        vals = r.hmget(key, "on_hand", "reserved")
        if vals and vals[0] is not None:
            checked_inv += 1
            if int(vals[1] or 0) > int(vals[0]) or int(vals[0]) < 0 or int(vals[1] or 0) < 0:
                bad_inv += 1

    add("stores_bootstrapped", stores_count == 20, stores_count, "== 20")
    add("inventory_pairs_active", checked_inv == 24000, checked_inv, "== 24,000")
    add("inventory_invariant_reserved_le_on_hand", bad_inv == 0, bad_inv, "== 0 violations")
    add("dead_letter_queue_empty", dlq_count == 0, dlq_count, "== 0")

    passed_count = sum(1 for c in checks if c["passed"])
    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "total_checks": len(checks),
        "passed_checks": passed_count,
        "failed_checks": len(checks) - passed_count,
        "all_passed": passed_count == len(checks),
        "checks": checks,
    }
    out = lake / "gold" / "live_dq_report.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    r.close()


if __name__ == "__main__":
    main()
