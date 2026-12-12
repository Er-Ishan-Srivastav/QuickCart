"""Build live Gold KPIs from Bronze Kafka Parquet events and record DQ evidence."""
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from batch.telemetry_metrics import update_batch_metrics

LAKE = os.getenv("DATA_LAKE_DIR", "/app/data/lake")
DATASET = os.getenv("DATASET_DIR", "/app/data/raw/quickcart_freshretailnet_reference_dataset")
BRONZE = f"{LAKE}/bronze/events"


def main():
    spark = SparkSession.builder.appName("QuickCart-Live-Gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        bronze_path = Path(BRONZE)
        if not bronze_path.exists() or not any(bronze_path.rglob("*.parquet")):
            print(
                f"No Bronze event Parquet files at {BRONZE}; live Gold will run after streaming data arrives.",
                flush=True,
            )
            return

        raw = spark.read.parquet(BRONZE)
        events = (
            raw.select("topic", "raw_json")
            .withColumn("event_id", F.get_json_object("raw_json", "$.event_id"))
            .withColumn("event_type", F.get_json_object("raw_json", "$.event_type"))
            .withColumn("event_time", F.to_timestamp(F.get_json_object("raw_json", "$.event_time")))
            .withColumn(
                "payload_store",
                F.coalesce(
                    F.get_json_object("raw_json", "$.payload.selected_store_id"),
                    F.get_json_object("raw_json", "$.payload.store_id"),
                ),
            )
            .withColumn("order_id", F.get_json_object("raw_json", "$.payload.order_id"))
            .withColumn("status", F.get_json_object("raw_json", "$.payload.status"))
            .withColumn("promised_by", F.to_timestamp(F.get_json_object("raw_json", "$.payload.promised_by")))
            .withColumn("cart_value", F.get_json_object("raw_json", "$.payload.cart_value").cast("double"))
            .withColumn("sku_id", F.get_json_object("raw_json", "$.payload.sku_id"))
        )

        source_events = events.count()
        missing_ids = events.filter(F.col("event_id").isNull()).count()
        missing_event_times = events.filter(F.col("event_time").isNull()).count()
        checks = {
            "bronze_source_has_events": source_events > 0,
            "event_ids_present": missing_ids == 0,
            "event_timestamps_parse": missing_event_times == 0,
        }
        failed = [name for name, passed in checks.items() if not passed]
        if failed:
            raise RuntimeError(f"Live Bronze data-quality checks failed: {failed}")

        events = events.dropDuplicates(["event_id"]).withColumn("dt", F.to_date("event_time")).withColumn(
            "hour", F.hour("event_time")
        )

        orders = (
            events.filter(
                (F.col("topic") == "order_event")
                & (F.col("event_type") == "order_placed")
                & F.col("payload_store").isNotNull()
            )
            .groupBy("dt", "payload_store", "hour")
            .agg(
                F.countDistinct("order_id").alias("orders"),
                F.sum("cart_value").alias("revenue_inr"),
            )
            .withColumnRenamed("payload_store", "store_id")
        )
        orders_rows = orders.count()
        orders.write.mode("overwrite").partitionBy("dt").parquet(
            f"{LAKE}/gold/live_orders_revenue_by_store_hour"
        )

        delivered = (
            events.filter(
                (F.col("topic") == "order_status")
                & (F.col("event_type") == "order_status_changed")
                & (F.col("status") == "delivered")
                & F.col("promised_by").isNotNull()
                & F.col("payload_store").isNotNull()
            )
            .withColumn("on_time", F.col("event_time") <= F.col("promised_by"))
            .groupBy("dt", "payload_store", "hour")
            .agg(
                F.countDistinct("order_id").alias("delivered_orders"),
                F.sum(F.col("on_time").cast("int")).alias("on_time_orders"),
            )
            .withColumn(
                "sla_adherence_pct",
                F.when(
                    F.col("delivered_orders") > 0,
                    F.round(F.col("on_time_orders") / F.col("delivered_orders") * 100, 2),
                ).otherwise(0.0),
            )
            .withColumnRenamed("payload_store", "store_id")
        )
        delivered_rows = delivered.count()
        delivered.write.mode("overwrite").partitionBy("dt").parquet(
            f"{LAKE}/gold/live_sla_adherence_by_store_hour"
        )

        stockouts = (
            events.filter(
                (F.col("topic") == "quickcart_alerts")
                & (F.col("event_type") == "stock_out")
                & F.col("payload_store").isNotNull()
                & F.col("sku_id").isNotNull()
            )
            .groupBy("dt", "payload_store", "hour")
            .agg(F.countDistinct("sku_id").alias("stockout_skus"))
            .withColumnRenamed("payload_store", "store_id")
        )
        capacity_path = f"{DATASET}/store_sku_capacity.csv"
        capacity = (
            spark.read.option("header", True).csv(capacity_path)
            .filter(F.col("assortment_active_flag").cast("int") == 1)
            .groupBy("store_id")
            .agg(F.countDistinct("sku_id").alias("active_assortment_skus"))
        )
        stockout_rate = (
            stockouts.join(capacity, "store_id", "left")
            .withColumn(
                "stockout_sku_rate_pct",
                F.when(
                    F.col("active_assortment_skus") > 0,
                    F.round(F.col("stockout_skus") / F.col("active_assortment_skus") * 100, 4),
                ).otherwise(0.0),
            )
        )
        stockout_rows = stockout_rate.count()
        stockout_rate.write.mode("overwrite").partitionBy("dt").parquet(
            f"{LAKE}/gold/live_stockout_rate_by_store_hour"
        )

        gold_rows = orders_rows + delivered_rows + stockout_rows
        update_batch_metrics(LAKE, "live", {
            "gold_rows": gold_rows,
            "dq_checks_passed": sum(bool(value) for value in checks.values()),
            "dq_checks_total": len(checks),
            "checks": checks,
            "bronze_source_events": source_events,
            "gold_tables": {
                "live_orders_revenue_by_store_hour": orders_rows,
                "live_sla_adherence_by_store_hour": delivered_rows,
                "live_stockout_rate_by_store_hour": stockout_rows,
            },
        })
        print(
            f"Live Gold outputs written: rows={gold_rows}, "
            f"dq_checks={sum(bool(value) for value in checks.values())}/{len(checks)}",
            flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
