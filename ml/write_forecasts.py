"""Write four-hour demand forecasts and restock recommendations.

Live source:
    Redis five-minute SKU windows, using 48 completed windows.

Fallback:
    Latest historical daily sales vector at the current local hour.

The selected demand method is recent4h_baseline. The ML blend weight
is intentionally zero because the ML model did not beat the baseline
on the chronological validation set.
"""

import csv
import gzip
import json
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path
from zoneinfo import ZoneInfo

from services.config import settings
from services.redis_client import get_redis
from services.domain import recommended_restock_quantity


HEALTH_KEY = "qc:stream:aggregations:health"

WINDOW_SECONDS = 300
FORECAST_SECONDS = 4 * 60 * 60
MIN_COVERAGE_SECONDS = FORECAST_SECONDS

MAX_HEARTBEAT_AGE_SECONDS = 30
MAX_EVENT_AGE_SECONDS = 15 * 60
MAX_BATCH_AGE_SECONDS = 15 * 60

REDIS_PIPELINE_SIZE = 500
LOCAL_TZ = ZoneInfo("Asia/Kolkata")


def parse_datetime(value):
    if not value:
        return None

    try:
        result = datetime.fromisoformat(value)
        if result.tzinfo is None:
            result = result.replace(tzinfo=timezone.utc)
        return result.astimezone(timezone.utc)
    except (ValueError, TypeError):
        return None


def age_seconds(now, value):
    if value is None:
        return None

    age = (now - value).total_seconds()
    return age if age >= 0 else None


def chunks(iterable, size):
    iterator = iter(iterable)
    while True:
        batch = list(islice(iterator, size))
        if not batch:
            break
        yield batch


def load_latest_historical_rows(dataset_dir):
    """Keep the latest historical daily vector for every store-SKU pair."""
    path = dataset_dir / "historical_store_sku_daily.csv.gz"

    if not path.exists():
        raise SystemExit(f"Historical dataset not found: {path}")

    latest = {}

    with gzip.open(
        path, "rt", encoding="utf-8", newline=""
    ) as handle:
        for row in csv.DictReader(handle):
            key = (row["store_id"], row["sku_id"])

            if key not in latest or row["dt"] > latest[key]["dt"]:
                latest[key] = row

    return latest


def assess_live_coverage(redis_client, now):
    """Validate uptime, heartbeat, event freshness and batch freshness."""
    health = redis_client.hgetall(HEALTH_KEY)

    heartbeat = parse_datetime(health.get("heartbeat_at"))
    coverage_start = parse_datetime(health.get("coverage_started_at"))
    latest_event = parse_datetime(health.get("latest_event_time"))
    latest_batch = parse_datetime(health.get("last_batch_at"))

    heartbeat_age = age_seconds(now, heartbeat)
    event_age = age_seconds(now, latest_event)
    batch_age = age_seconds(now, latest_batch)

    coverage_seconds = (
        age_seconds(now, coverage_start)
        if coverage_start else None
    )

    reasons = []

    if health.get("status") != "running":
        reasons.append("aggregation_not_running")

    if heartbeat_age is None or heartbeat_age > MAX_HEARTBEAT_AGE_SECONDS:
        reasons.append("stale_or_missing_heartbeat")

    if coverage_seconds is None:
        reasons.append("coverage_start_missing")
    elif coverage_seconds < MIN_COVERAGE_SECONDS:
        reasons.append("less_than_four_hours_of_coverage")

    if event_age is None or event_age > MAX_EVENT_AGE_SECONDS:
        reasons.append("stale_or_missing_event")

    if batch_age is None or batch_age > MAX_BATCH_AGE_SECONDS:
        reasons.append("stale_or_missing_batch")

    return {
        "ready": len(reasons) == 0,
        "reasons": reasons,
        "health": health,
        "coverage_minutes": (
            round(coverage_seconds / 60, 2)
            if coverage_seconds is not None else 0
        ),
        "heartbeat_age_seconds": heartbeat_age,
        "event_age_seconds": event_age,
        "batch_age_seconds": batch_age,
        "latest_event_time": (
            latest_event.isoformat() if latest_event else None
        ),
        "coverage_started_at": (
            coverage_start.isoformat() if coverage_start else None
        ),
    }


def historical_baseline(row, local_hour):
    """Return the previous-four-hour historical same-clock-time proxy."""
    try:
        vector = json.loads(row["hours_sale"])

        if not isinstance(vector, list) or len(vector) != 24:
            return 0, 0

        # Use four clock-hour bins, including midnight wraparound.
        # This is a historical daily-profile proxy, not live history.
        indices = [(local_hour - 4 + offset) % 24 for offset in range(4)]
        values = [vector[index] for index in indices]
        return sum(int(value) for value in values), len(values)

    except (ValueError, TypeError, KeyError, json.JSONDecodeError):
        return 0, 0


def live_window_bounds(now):
    """Return the 48 completed five-minute window start timestamps."""
    boundary = int(now.timestamp() // WINDOW_SECONDS) * WINDOW_SECONDS

    earliest = boundary - FORECAST_SECONDS
    latest = boundary - WINDOW_SECONDS

    return earliest, latest


def live_sku_sales(redis_client, store_id, sku_id, minimum, maximum):
    """Sum available SKU sales across the last 48 completed windows."""
    index_key = (
        f"qc:stream:store:{store_id}:sku:{sku_id}:windows"
    )

    members = redis_client.zrangebyscore(
        index_key, minimum, maximum
    )

    if not members:
        return 0, 0

    pipe = redis_client.pipeline(transaction=False)

    for window_start in members:
        window_key = (
            f"qc:stream:store:{store_id}:sku:{sku_id}:window:{window_start}"
        )
        pipe.hget(window_key, "units_sold")

    values = pipe.execute()

    units = sum(
        int(value)
        for value in values
        if value is not None
    )

    return units, len(members)


def main():
    dataset_dir = Path(settings.dataset_dir)
    model_dir = Path(settings.model_dir)

    # Do not silently deploy an ML model that failed model selection.
    metadata_path = model_dir / "demand_model_metadata.json"

    if not metadata_path.exists():
        raise SystemExit(f"Demand metadata not found: {metadata_path}")

    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))

    selected_method = metadata.get("selected_method")
    ml_weight = float(metadata.get("ensemble_ml_weight", 0.0))

    if selected_method != "recent4h_baseline" or abs(ml_weight) > 1e-9:
        raise SystemExit(
            "This forecast writer currently implements the validated "
            "recent4h_baseline only. Model-selection metadata indicates "
            "a different method; review model integration first."
        )

    latest = load_latest_historical_rows(dataset_dir)

    if not latest:
        raise SystemExit("No valid historical store-SKU rows found")

    redis_client = get_redis()

    now = datetime.now(timezone.utc)
    local_now = now.astimezone(LOCAL_TZ)
    local_hour = local_now.hour

    coverage = assess_live_coverage(redis_client, now)
    live_ready = coverage["ready"]

    minimum_window, maximum_window = live_window_bounds(now)

    forecasts = []
    ranking_tmp_key = f"qc:forecast:ranked:tmp:{int(now.timestamp())}"
    redis_client.delete(ranking_tmp_key)

    source_counts = {
        "live": 0,
        "historical_fallback": 0,
        "unavailable": 0,
    }

    # Process inventory and SKU-window lookups in bounded Redis pipelines.
    for batch in chunks(list(latest.items()), REDIS_PIPELINE_SIZE):

        inventory_pipe = redis_client.pipeline(transaction=False)

        for (store_id, sku_id), _row in batch:
            inventory_pipe.hgetall(
                f"qc:inventory:{store_id}:{sku_id}"
            )

        inventories = inventory_pipe.execute()

        if live_ready:
            window_pipe = redis_client.pipeline(transaction=False)

            for (store_id, sku_id), _row in batch:
                index_key = (
                    f"qc:stream:store:{store_id}:sku:{sku_id}:windows"
                )
                window_pipe.zrangebyscore(
                    index_key, minimum_window, maximum_window
                )

            window_members = window_pipe.execute()
        else:
            window_members = [[] for _ in batch]

        # Read the units_sold fields for all matching live windows.
        units_pipe = redis_client.pipeline(transaction=False)
        window_refs = []

        for (store_id, sku_id), members in zip(batch, window_members):
            for window_start in members:
                window_key = (
                    f"qc:stream:store:{store_id}:sku:{sku_id}:window:{window_start}"
                )
                units_pipe.hget(window_key, "units_sold")
                window_refs.append((store_id, sku_id, window_start))

        live_unit_values = (
            units_pipe.execute() if window_refs else []
        )

        live_totals = {}
        live_window_counts = {}

        for (store_id, sku_id, _window_start), value in zip(
            window_refs, live_unit_values
        ):
            key = (store_id, sku_id)

            live_totals[key] = (
                live_totals.get(key, 0)
                + (int(value) if value is not None else 0)
            )

            live_window_counts[key] = (
                live_window_counts.get(key, 0) + 1
            )

        write_pipe = redis_client.pipeline(transaction=False)

        for ((store_id, sku_id), row), inventory in zip(
            batch, inventories
        ):
            if not inventory:
                continue

            history_units, history_hours = historical_baseline(
                row, local_hour
            )

            key = (store_id, sku_id)

            if live_ready:
                prediction = float(live_totals.get(key, 0))
                source = "live"
                method = "live_observed_sales_persistence_baseline"
                recommendation_status = "live_forecast_review"

                live_units = prediction
                window_count = live_window_counts.get(key, 0)
                if window_count == 0:
                    coverage_status = "no_demand_observed"
                elif window_count < 48:
                    coverage_status = "incomplete_coverage"
                else:
                    coverage_status = "live_complete"
            else:
                prediction = float(history_units)
                source = "historical_fallback"
                method = "historical_same_hour_persistence_proxy"
                recommendation_status = (
                    "advisory_only_historical_fallback"
                )

                live_units = None
                window_count = None
                coverage_status = "incomplete_coverage" if coverage["coverage_minutes"] > 0 else "no_data" 

            on_hand = int(inventory.get("on_hand", 0))
            reserved = int(inventory.get("reserved", 0))
            available = on_hand - reserved
            safety = int(inventory.get("safety_stock", 0))

            restock = recommended_restock_quantity(
                prediction, safety, available
            )

            record = {
                "store_id": store_id,
                "sku_id": sku_id,

                "predicted_units_4h": round(prediction, 2),
                "baseline_predicted_units_4h": round(prediction, 2),

                "live_units_4h": (
                    round(live_units, 2)
                    if live_units is not None else None
                ),
                "historical_proxy_units_4h": history_units,
                "historical_profile_hours_used": history_hours,
                "historical_reference_date": row.get("dt"),

                "forecast_source": source,
                "forecast_method": method,
                "forecast_status": source,
                "coverage_status": coverage_status,

                "coverage_minutes": coverage["coverage_minutes"],
                "coverage_started_at": coverage["coverage_started_at"],
                "live_window_count": window_count,
                "live_window_start": (
                    datetime.fromtimestamp(
                        minimum_window, timezone.utc
                    ).isoformat()
                    if live_ready else None
                ),
                "live_window_end": (
                    datetime.fromtimestamp(
                        maximum_window + WINDOW_SECONDS,
                        timezone.utc
                    ).isoformat()
                    if live_ready else None
                ),

                "heartbeat_age_seconds": (
                    coverage["heartbeat_age_seconds"]
                ),
                "event_age_seconds": coverage["event_age_seconds"],
                "latest_event_time": coverage["latest_event_time"],
                "fallback_reasons": (
                    ",".join(coverage["reasons"])
                    if not live_ready else ""
                ),

                "ml_blend_weight": 0.0,
                "model_predicted_units_4h": None,
                "model_selection_method": selected_method,
                "model_version": "not_selected_baseline_only",

                "recent_4h_units": (
                    round(live_units, 2)
                    if live_units is not None else history_units
                ),
                "available_stock": available,
                "safety_stock": safety,
                "recommended_restock_qty": restock,
                "recommendation_status": recommendation_status,

                # This script produces recommendations, not automated orders.
                "automated_restock_allowed": False,

                "forecast_target": (
                    "next_four_hour_observed_sales_stockout_censored"
                ),
                "forecast_time": now.isoformat(),
            }

            forecasts.append(record)
            source_counts[source] += 1

            if restock > 0:
                write_pipe.zadd(
                    ranking_tmp_key,
                    {f"{store_id}:{sku_id}": restock},
                )

            forecast_key = f"qc:forecast:{store_id}:{sku_id}"
            write_pipe.delete(forecast_key)
            write_pipe.hset(
                forecast_key,
                mapping={
                    field: "" if value is None else str(value)
                    for field, value in record.items()
                },
            )

        write_pipe.execute()

    # Publish the ranked index atomically after all forecast batches finish.
    if redis_client.exists(ranking_tmp_key):
        redis_client.rename(ranking_tmp_key, "qc:forecast:ranked")
    else:
        redis_client.delete("qc:forecast:ranked")

    output_dir = Path(settings.data_lake_dir) / "gold"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_path = output_dir / "restock_recommendations.jsonl"
    temporary_path = output_dir / "restock_recommendations.jsonl.tmp"

    with temporary_path.open("w", encoding="utf-8") as handle:
        for record in forecasts:
            handle.write(json.dumps(record) + "\n")

    temporary_path.replace(output_path)

    summary = {
        "forecast_rows": len(forecasts),
        "source_counts": source_counts,
        "live_coverage_ready": live_ready,
        "coverage_minutes": coverage["coverage_minutes"],
        "coverage_reasons": coverage["reasons"],
        "selected_demand_method": selected_method,
        "ensemble_ml_weight": ml_weight,
        "output": str(output_path),
    }

    summary["generated_at"] = now.isoformat()

    redis_client.hset("qc:forecast:summary", mapping={
        "generated_at": summary["generated_at"],
        "forecast_rows": str(len(forecasts)),
        "source_live": str(source_counts["live"]),
        "source_historical_fallback": str(source_counts["historical_fallback"]),
        "source_unavailable": str(source_counts["unavailable"]),
        "live_coverage_ready": str(live_ready).lower(),
        "coverage_minutes": str(coverage["coverage_minutes"]),
        "coverage_reasons": json.dumps(coverage["reasons"]),
        "selected_demand_method": selected_method,
        "ensemble_ml_weight": str(ml_weight),
    })

    print(json.dumps(summary, indent=2))
    redis_client.close()


if __name__ == "__main__":
    main()
