"""Five-minute QuickCart order-funnel, SKU-demand and inventory windows.

The job reads the same canonical Kafka topics as the Bronze stream. It writes
windowed aggregates to Redis; operational stock itself remains owned by the
Redis inventory service, not Spark.
"""
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, functions as F, types as T
from redis import Redis

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092")
TOPICS = os.getenv("KAFKA_TOPICS", "order_event,order_status,inventory_event")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
CHECKPOINT = os.getenv("SPARK_AGG_CHECKPOINT_DIR", "/app/data/checkpoints/aggregations")
DATASET_DIR = os.getenv("DATASET_DIR", "/app/data/raw/quickcart_freshretailnet_reference_dataset")

ITEMS_SCHEMA = T.ArrayType(T.StructType([
    T.StructField("sku_id", T.StringType(), True),
    T.StructField("quantity", T.IntegerType(), True),
]))


def _window_fields(row):
    start = row.window.start.replace(tzinfo=timezone.utc)
    end = row.window.end.replace(tzinfo=timezone.utc)
    return start.isoformat(), end.isoformat(), start.timestamp()


def write_microbatch(batch_df, batch_id: int, store_reference=None, sku_reference=None):
    if batch_df.rdd.isEmpty():
        return

    invalid_count = batch_df.filter(~F.col("is_valid")).count()
    if invalid_count:
        invalid_rows = (batch_df.filter(~F.col("is_valid"))
            .select("event_id", "event_type", "validation_error", "raw_json")
            .limit(500).collect())
        dlq = Redis.from_url(REDIS_URL, decode_responses=True)
        pipe = dlq.pipeline(transaction=False)
        for row in invalid_rows:
            pipe.xadd("qc:stream:dlq", {
                "event_id": row.event_id or "",
                "event_type": row.event_type or "",
                "reason": row.validation_error or "schema_validation_failed",
                "raw_json": row.raw_json or "",
            }, maxlen=10000, approximate=True)
        pipe.incrby("qc:metrics:stream_validation_failures", invalid_count)
        pipe.execute()
        dlq.close()

    batch_df = batch_df.filter(F.col("is_valid")).drop(
        "is_valid", "validation_error", "raw_json"
    )
    if batch_df.rdd.isEmpty():
        return

    latest_event_time = batch_df.agg(
        F.max("event_time").alias("latest_event_time")
    ).first()["latest_event_time"]

    if latest_event_time is not None:
        if latest_event_time.tzinfo is None:
            latest_event_time = latest_event_time.replace(tzinfo=timezone.utc)
        else:
            latest_event_time = latest_event_time.astimezone(timezone.utc)

    enriched = batch_df
    if store_reference is not None:
        enriched = enriched.join(F.broadcast(store_reference), "store_id", "left")

    store_orders = (enriched.filter((F.col("topic") == "order_event") & F.col("store_id").isNotNull())
        .groupBy(F.window("event_time", "5 minutes").alias("window"), "store_id", "store_name")
        .agg(F.countDistinct("order_id").alias("orders"), F.sum("cart_value").alias("revenue_inr")))

    sku_lines = (enriched.filter((F.col("topic") == "order_event") & F.col("store_id").isNotNull())
        .select("event_time", "store_id", "store_name", "order_id", F.explode("items").alias("item")))
    if sku_reference is not None:
        sku_lines = sku_lines.join(
            F.broadcast(sku_reference),
            F.col("item.sku_id") == F.col("ref_sku_id"),
            "left",
        )
    else:
        sku_lines = (sku_lines
            .withColumn("product_name", F.lit(None).cast("string"))
            .withColumn("category", F.lit(None).cast("string")))
    sku_orders = (sku_lines
        .groupBy(F.window("event_time", "5 minutes").alias("window"), "store_id", "store_name",
                 F.col("item.sku_id").alias("sku_id"), "product_name", "category")
        .agg(F.sum(F.col("item.quantity")).alias("units_sold"), F.countDistinct("order_id").alias("order_lines")))

    funnel = (enriched.filter(
            (F.col("store_id").isNotNull())
            & ((F.col("topic") == "order_event") | ((F.col("topic") == "order_status") & F.col("status").isNotNull()))
        )
        .withColumn("funnel_status", F.when(F.col("topic") == "order_event", F.lit("placed")).otherwise(F.col("status")))
        .groupBy(F.window("event_time", "5 minutes").alias("window"), "store_id", "store_name", "funnel_status")
        .agg(F.countDistinct("order_id").alias("orders")))

    inventory_input = enriched
    if sku_reference is not None:
        inventory_input = inventory_input.join(
            F.broadcast(sku_reference.withColumnRenamed("ref_sku_id", "inventory_ref_sku_id")),
            F.col("sku_id") == F.col("inventory_ref_sku_id"),
            "left",
        )
    else:
        inventory_input = (inventory_input
            .withColumn("product_name", F.lit(None).cast("string"))
            .withColumn("category", F.lit(None).cast("string")))
    inventory = (inventory_input.filter((F.col("topic") == "inventory_event") & F.col("store_id").isNotNull() & F.col("sku_id").isNotNull())
        .groupBy(F.window("event_time", "5 minutes").alias("window"), "store_id", "store_name",
                 "sku_id", "product_name", "category", "reason")
        .agg(F.sum("quantity_delta").alias("quantity_delta"), F.count("event_id").alias("events")))

    store_rows = store_orders.collect()
    sku_rows = sku_orders.collect()
    funnel_rows = funnel.collect()
    inventory_rows = inventory.collect()

    batch_count = batch_df.count()
    redis_client = Redis.from_url(REDIS_URL, decode_responses=True)
    marker = f"qc:spark:agg:batch:{batch_id}"
    if redis_client.exists(marker):
        redis_client.close()
        return

    pipe = redis_client.pipeline(transaction=True)
    for row in store_rows:
        start, end, score = _window_fields(row)
        key = f"qc:stream:store:{row.store_id}:orders_5m:{start}"
        pipe.hincrby(key, "orders", int(row.orders or 0))
        pipe.hincrby(key, "revenue_paise", int(round(float(row.revenue_inr or 0) * 100)))
        pipe.hset(key, mapping={"store_id": row.store_id, "store_name": row.store_name or "",
                                "window_start": start, "window_end": end})
        pipe.expire(key, 86400)
        zkey = f"qc:stream:store:{row.store_id}:order_windows"
        pipe.zadd(zkey, {start: score})
        pipe.expire(zkey, 86400)

    for row in sku_rows:
        start, end, score = _window_fields(row)
        key = f"qc:stream:store:{row.store_id}:sku:{row.sku_id}:window:{start}"
        pipe.hincrby(key, "units_sold", int(row.units_sold or 0))
        pipe.hincrby(key, "order_lines", int(row.order_lines or 0))
        pipe.hset(key, mapping={"store_id": row.store_id, "sku_id": row.sku_id,
                                "store_name": row.store_name or "",
                                "product_name": row.product_name or "",
                                "category": row.category or "",
                                "window_start": start, "window_end": end})
        pipe.expire(key, 86400)

        index_key = f"qc:stream:store:{row.store_id}:sku:{row.sku_id}:windows"
        pipe.zadd(index_key, {start: score})
        pipe.expire(index_key, 86400)

    for row in funnel_rows:
        start, end, _ = _window_fields(row)
        key = f"qc:stream:store:{row.store_id}:funnel:{start}"
        pipe.hincrby(key, row.funnel_status, int(row.orders or 0))
        pipe.hset(key, mapping={"store_id": row.store_id, "store_name": row.store_name or "",
                                "window_start": start, "window_end": end})
        pipe.expire(key, 86400)

    for row in inventory_rows:
        start, end, _ = _window_fields(row)
        key = f"qc:stream:store:{row.store_id}:sku:{row.sku_id}:inventory_window:{start}"
        pipe.hincrby(key, "quantity_delta", int(row.quantity_delta or 0))
        pipe.hincrby(key, "events", int(row.events or 0))
        pipe.hincrby(key, f"reason:{row.reason or 'unknown'}", int(row.events or 0))
        pipe.hset(key, mapping={"store_id": row.store_id, "sku_id": row.sku_id,
                                "store_name": row.store_name or "",
                                "product_name": row.product_name or "",
                                "category": row.category or "",
                                "window_start": start, "window_end": end})
        pipe.expire(key, 86400)

    # Timestamp the completed Spark aggregation batch for the Redis health
    # record. This must exist before the Redis pipeline is executed.
    processed_at = datetime.now(timezone.utc).isoformat()
    health_updates = {
        "last_batch_id": str(batch_id),
        "last_batch_at": processed_at,
    }
    if latest_event_time is not None:
        health_updates["latest_event_time"] = latest_event_time.isoformat()

    pipe.hset("qc:stream:aggregations:health", mapping=health_updates)
    pipe.set(marker, "1", ex=86400)
    pipe.incrby("qc:metrics:spark_aggregation_batches", 1)
    pipe.incrby("qc:metrics:spark_aggregation_windows", len(store_rows) + len(sku_rows) + len(funnel_rows) + len(inventory_rows))
    pipe.incrby("qc:telemetry:stream_processed_total", batch_count)
    pipe.execute()

    # Capture event-time-to-hot-store latency only after the Redis transaction
    # has committed. This is a processing-to-hot-store P95 estimate, not UI lag.
    hot_store_written_at = datetime.now(timezone.utc).isoformat()
    latency_df = (batch_df
        .withColumn("_observed_at", F.lit(hot_store_written_at).cast("timestamp"))
        .withColumn("_e2e_ms", F.greatest(
            F.lit(0.0),
            (F.col("_observed_at").cast("double") - F.col("event_time").cast("double")) * 1000.0,
        )))
    e2e_quantiles = latency_df.approxQuantile("_e2e_ms", [0.95], 0.01)
    e2e_p95_ms = float(e2e_quantiles[0]) if e2e_quantiles else 0.0
    if e2e_p95_ms > 0:
        latency_pipe = redis_client.pipeline(transaction=True)
        latency_pipe.lpush("qc:metrics:e2e_hotstore_p95_ms", round(e2e_p95_ms, 2))
        latency_pipe.ltrim("qc:metrics:e2e_hotstore_p95_ms", 0, 499)
        latency_pipe.execute()

    redis_client.close()
    print(json.dumps({"batch_id": batch_id, "store_windows": len(store_rows), "sku_windows": len(sku_rows),
                      "funnel_windows": len(funnel_rows), "inventory_windows": len(inventory_rows)}), flush=True)


def main():
    spark = SparkSession.builder.appName("QuickCart-FiveMinute-Aggregations").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    raw = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPICS)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false").load())

    parsed = (raw.select(F.col("topic"), F.col("value").cast("string").alias("raw_json"))
        .withColumn("event_id", F.get_json_object("raw_json", "$.event_id"))
        .withColumn("event_type", F.get_json_object("raw_json", "$.event_type"))
        .withColumn("event_time", F.to_timestamp(F.get_json_object("raw_json", "$.event_time")))
        .withColumn("store_id", F.coalesce(
            F.get_json_object("raw_json", "$.payload.selected_store_id"),
            F.get_json_object("raw_json", "$.payload.store_id")))
        .withColumn("order_id", F.coalesce(F.get_json_object("raw_json", "$.payload.order_id"), F.get_json_object("raw_json", "$.entity_id")))
        .withColumn("cart_value", F.coalesce(F.get_json_object("raw_json", "$.payload.cart_value").cast("double"), F.lit(0.0)))
        .withColumn("status", F.get_json_object("raw_json", "$.payload.status"))
        .withColumn("sku_id", F.get_json_object("raw_json", "$.payload.sku_id"))
        .withColumn("quantity_delta", F.coalesce(
            F.get_json_object("raw_json", "$.payload.quantity_delta").cast("int"),
            F.get_json_object("raw_json", "$.payload.qty_change").cast("int"), F.lit(0)))
        .withColumn("reason", F.get_json_object("raw_json", "$.payload.reason"))
        .withColumn("items_json", F.get_json_object("raw_json", "$.payload.items"))
        .withColumn("items", F.from_json("items_json", ITEMS_SCHEMA))
        .withColumn("items", F.when(F.col("items").isNotNull(), F.col("items")).otherwise(
            F.when(F.col("sku_id").isNotNull(), F.array(F.struct(F.col("sku_id"),
                F.coalesce(F.get_json_object("raw_json", "$.payload.quantity").cast("int"), F.lit(1)).alias("quantity")))).otherwise(F.from_json(F.lit("[]"), ITEMS_SCHEMA))))
        .withColumn("topic_contract_valid",
            F.when(F.col("topic") == "order_event",
                (F.col("event_type") == "order_placed")
                & F.col("order_id").isNotNull()
                & F.col("store_id").isNotNull()
                & (F.size("items") > 0))
            .when(F.col("topic") == "order_status",
                (F.col("event_type") == "order_status_changed")
                & F.col("order_id").isNotNull()
                & F.col("status").isNotNull())
            .when(F.col("topic") == "inventory_event",
                (F.col("event_type") == "inventory_adjustment")
                & F.col("store_id").isNotNull()
                & F.col("sku_id").isNotNull())
            .otherwise(F.lit(False)))
        .withColumn("is_valid",
            F.col("event_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("topic_contract_valid"))
        .withColumn("validation_error",
            F.when(F.col("event_id").isNull(), F.lit("missing_event_id"))
            .when(F.col("event_time").isNull(), F.lit("missing_or_invalid_event_time"))
            .when(~F.col("topic_contract_valid"), F.lit("topic_contract_validation_failed"))
            .otherwise(F.lit(None).cast("string")))
        .drop("topic_contract_valid")
        .withWatermark("event_time", "15 minutes")
        .dropDuplicates(["event_id"]))

    store_reference = (spark.read.option("header", True).csv(f"{DATASET_DIR}/dark_stores.csv")
        .select("store_id", "store_name").dropDuplicates(["store_id"]))
    sku_reference = (spark.read.option("header", True).csv(f"{DATASET_DIR}/sku_catalogue.csv")
        .select("sku_id", "product_name", "category").dropDuplicates(["sku_id"])
        .withColumnRenamed("sku_id", "ref_sku_id"))

    def process_microbatch(batch_df, batch_id):
        write_microbatch(batch_df, batch_id, store_reference, sku_reference)

    query = (parsed.writeStream.foreachBatch(process_microbatch)
        .option("checkpointLocation", CHECKPOINT)
        .outputMode("append").start())

    health_key = "qc:stream:aggregations:health"
    health = Redis.from_url(REDIS_URL, decode_responses=True)

    now_dt = datetime.now(timezone.utc)
    started_at = now_dt.isoformat()
    previous = health.hgetall(health_key)

    # Preserve coverage only across a very short, clean restart.
    coverage_started_at = started_at
    previous_heartbeat = previous.get("heartbeat_at")

    if previous.get("status") == "running" and previous_heartbeat:
        try:
            previous_dt = datetime.fromisoformat(previous_heartbeat)
            if timedelta(0) <= now_dt - previous_dt <= timedelta(seconds=30):
                coverage_started_at = (
                    previous.get("coverage_started_at")
                    or previous.get("started_at")
                    or started_at
                )
        except ValueError:
            pass

    health.hset(health_key, mapping={
        "started_at": started_at,
        "coverage_started_at": coverage_started_at,
        "heartbeat_at": started_at,
        "status": "running",
    })
    health.close()

    def heartbeat():
        client = Redis.from_url(REDIS_URL, decode_responses=True)
        try:
            while query.isActive:
                client.hset(health_key, mapping={
                    "heartbeat_at": datetime.now(timezone.utc).isoformat(),
                    "status": "running",
                })
                time.sleep(10)

            client.hset(health_key, mapping={
                "heartbeat_at": datetime.now(timezone.utc).isoformat(),
                "status": "stopped",
            })
        finally:
            client.close()

    threading.Thread(
        target=heartbeat,
        name="redis-aggregation-health",
        daemon=True,
    ).start()

    query.awaitTermination()


if __name__ == "__main__":
    main()
