"""Consume QuickCart Kafka events and write event-time Parquet outputs."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


ITEM_SCHEMA = StructType(
    [
        StructField("sku_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
    ]
)

PAYLOAD_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("customer_lat", DoubleType(), True),
        StructField("customer_lon", DoubleType(), True),
        StructField("items", ArrayType(ITEM_SCHEMA), True),
        StructField("cart_value", DoubleType(), True),
        StructField("requested_at", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("sku_id", StringType(), True),
        StructField("quantity_delta", IntegerType(), True),
        StructField("reason", StringType(), True),
        StructField("rider_id", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True),
        StructField("speed_kmph", DoubleType(), True),
        StructField("status", StringType(), True),
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("schema_version", IntegerType(), True),
        StructField("event_time", StringType(), True),
        StructField("producer", StringType(), True),
        StructField("entity_id", StringType(), True),
        StructField("payload", PAYLOAD_SCHEMA, True),
    ]
)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--brokers", default="localhost:9092")
    parser.add_argument("--topics", default="order_event,inventory_event,rider_location")
    parser.add_argument("--output-dir", default="streaming/output")
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--watermark", default="10 minutes")
    return parser.parse_args()


def main():
    args = parse_args()
    output_dir = Path(args.output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("QuickCartStructuredStreaming")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_rows = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.brokers)
        .option("subscribe", args.topics)
        .option("startingOffsets", args.starting_offsets)
        .load()
    )

    decoded = kafka_rows.select(
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("ingest_ts"),
    ).withColumn("event", F.from_json("raw_json", EVENT_SCHEMA))

    parsed = decoded.select(
        "raw_json",
        "topic",
        "partition",
        "offset",
        "ingest_ts",
        F.col("event.event_id").alias("event_id"),
        F.col("event.event_type").alias("event_type"),
        F.col("event.schema_version").alias("schema_version"),
        F.col("event.event_time").alias("event_time"),
        F.col("event.producer").alias("producer"),
        F.col("event.entity_id").alias("entity_id"),
        F.col("event.payload").alias("payload"),
    ).withColumn("event_ts", F.to_timestamp("event_time"))

    base_valid = (
        F.col("event_id").isNotNull()
        & F.col("event_type").isNotNull()
        & F.col("schema_version").isNotNull()
        & F.col("event_ts").isNotNull()
        & F.col("producer").isNotNull()
        & F.col("entity_id").isNotNull()
        & F.col("payload").isNotNull()
    )

    order_valid = (
        (F.col("event_type") == "order_placed")
        & F.col("payload.order_id").isNotNull()
        & F.col("payload.customer_id").isNotNull()
        & F.col("payload.customer_lat").between(-90, 90)
        & F.col("payload.customer_lon").between(-180, 180)
        & (F.size(F.col("payload.items")) > 0)
        & F.col("payload.cart_value").isNotNull()
        & F.col("payload.requested_at").isNotNull()
    )
    inventory_valid = (
        (F.col("event_type") == "inventory_event")
        & F.col("payload.store_id").isNotNull()
        & F.col("payload.sku_id").isNotNull()
        & F.col("payload.quantity_delta").isNotNull()
        & (F.col("payload.quantity_delta") != 0)
        & F.col("payload.reason").isin(
            "sale", "restock", "damage", "return", "adjustment"
        )
    )
    rider_valid = (
        (F.col("event_type") == "rider_location")
        & F.col("payload.rider_id").isNotNull()
        & F.col("payload.lat").between(-90, 90)
        & F.col("payload.lon").between(-180, 180)
        & (F.col("payload.speed_kmph") >= 0)
        & F.col("payload.status").isNotNull()
    )
    valid_condition = base_valid & (order_valid | inventory_valid | rider_valid)

    malformed = parsed.filter(~F.coalesce(valid_condition, F.lit(False))).withColumn(
        "error_reason", F.lit("invalid_json_or_contract_fields")
    )
    valid = (
        parsed.filter(F.coalesce(valid_condition, F.lit(False)))
        .withWatermark("event_ts", args.watermark)
        .dropDuplicatesWithinWatermark(["event_id"])
        .withColumn("event_date", F.date_format("event_ts", "yyyy-MM-dd"))
    )

    queries = []
    queries.append(
        malformed.writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(output_dir / "malformed"))
        .option("checkpointLocation", str(output_dir / ".checkpoints" / "malformed"))
        .start()
    )
    # Stage 1: watermark-based event_id deduplication, persisted as Parquet.
    # Stage 2 reads these deduplicated files and performs window aggregations.
    # This avoids chaining two stateful operators in one Spark streaming query.
    events_path = output_dir / "events"
    events_path.mkdir(parents=True, exist_ok=True)
    queries.append(
        valid.writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(events_path))
        .option("checkpointLocation", str(output_dir / ".checkpoints" / "events"))
        .partitionBy("event_date")
        .start()
    )

    metrics_source = (
        spark.readStream.schema(valid.schema)
        .format("parquet")
        .load(str(events_path))
        .withWatermark("event_ts", args.watermark)
    )

    orders = (
        metrics_source.filter(F.col("event_type") == "order_placed")
        .groupBy(F.window("event_ts", "5 minutes").alias("window"))
        .agg(
            F.count("*").alias("order_count"),
            F.sum("payload.cart_value").alias("gross_order_value"),
            F.sum(F.size("payload.items")).alias("item_line_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "order_count",
            "gross_order_value",
            "item_line_count",
        )
    )
    queries.append(
        orders.writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(output_dir / "orders_5m"))
        .option("checkpointLocation", str(output_dir / ".checkpoints" / "orders_5m"))
        .start()
    )

    sku_sales = (
        metrics_source.filter(
            (F.col("event_type") == "inventory_event")
            & (F.col("payload.reason") == "sale")
            & (F.col("payload.quantity_delta") < 0)
        )
        .groupBy(
            F.window("event_ts", "5 minutes").alias("window"),
            F.col("payload.store_id").alias("store_id"),
            F.col("payload.sku_id").alias("sku_id"),
        )
        .agg(
            F.sum(-F.col("payload.quantity_delta")).alias("units_sold"),
            F.count("*").alias("sale_event_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "store_id",
            "sku_id",
            "units_sold",
            "sale_event_count",
        )
    )
    queries.append(
        sku_sales.writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(output_dir / "sku_velocity_5m"))
        .option(
            "checkpointLocation",
            str(output_dir / ".checkpoints" / "sku_velocity_5m"),
        )
        .start()
    )

    rider_metrics = (
        metrics_source.filter(F.col("event_type") == "rider_location")
        .groupBy(
            F.window("event_ts", "5 minutes").alias("window"),
            F.col("payload.rider_id").alias("rider_id"),
            F.col("payload.status").alias("status"),
        )
        .agg(
            F.avg("payload.lat").alias("avg_lat"),
            F.avg("payload.lon").alias("avg_lon"),
            F.avg("payload.speed_kmph").alias("avg_speed_kmph"),
            F.count("*").alias("location_event_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "rider_id",
            "status",
            "avg_lat",
            "avg_lon",
            "avg_speed_kmph",
            "location_event_count",
        )
    )
    queries.append(
        rider_metrics.writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(output_dir / "rider_status_5m"))
        .option(
            "checkpointLocation",
            str(output_dir / ".checkpoints" / "rider_status_5m"),
        )
        .start()
    )

    print(f"QuickCart streaming started. Parquet output: {output_dir}")
    print("Outputs: events, malformed, orders_5m, sku_velocity_5m, rider_status_5m")
    spark.streams.awaitAnyTermination()
    for query in queries:
        if query.isActive:
            query.stop()
    spark.stop()


if __name__ == "__main__":
    main()
