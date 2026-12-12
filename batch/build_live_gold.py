"""Build QuickCart live Gold KPIs from Bronze Kafka Parquet events.

The historical synthetic source has no actual delivery-completion timestamps.
This job therefore computes delivery SLA adherence only from live simulator /
application order_status events, and derives stock-out rates from explicit
stock_out alerts produced by the operational inventory path.
"""
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

LAKE = os.getenv("DATA_LAKE_DIR", "/app/data/lake")
DATASET = os.getenv("DATASET_DIR", "/app/data/raw/quickcart_freshretailnet_reference_dataset")
BRONZE = f"{LAKE}/bronze/events"


def main():
    spark = SparkSession.builder.appName("QuickCart-Live-Gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if not Path(BRONZE).exists():
        print(f"No Bronze event path at {BRONZE}; start Spark streaming and simulator before running live Gold.")
        spark.stop()
        return

    raw = spark.read.parquet(BRONZE)
    events = (raw.select("topic", "raw_json")
        .withColumn("event_id", F.get_json_object("raw_json", "$.event_id"))
        .withColumn("event_type", F.get_json_object("raw_json", "$.event_type"))
        .withColumn("event_time", F.to_timestamp(F.get_json_object("raw_json", "$.event_time")))
        .withColumn("payload_store", F.coalesce(F.get_json_object("raw_json", "$.payload.selected_store_id"),
                                                  F.get_json_object("raw_json", "$.payload.store_id")))
        .withColumn("order_id", F.get_json_object("raw_json", "$.payload.order_id"))
        .withColumn("status", F.get_json_object("raw_json", "$.payload.status"))
        .withColumn("promised_by", F.to_timestamp(F.get_json_object("raw_json", "$.payload.promised_by")))
        .withColumn("cart_value", F.get_json_object("raw_json", "$.payload.cart_value").cast("double"))
        .withColumn("sku_id", F.get_json_object("raw_json", "$.payload.sku_id"))
        .withColumn("dt", F.to_date("event_time"))
        .withColumn("hour", F.hour("event_time"))
        .dropDuplicates(["event_id"]))

    orders = (events.filter((F.col("topic") == "order_event") & (F.col("event_type") == "order_placed")
                            & F.col("payload_store").isNotNull())
        .groupBy("dt", "payload_store", "hour")
        .agg(F.countDistinct("order_id").alias("orders"), F.sum("cart_value").alias("revenue_inr"))
        .withColumnRenamed("payload_store", "store_id"))
    orders.write.mode("overwrite").partitionBy("dt").parquet(f"{LAKE}/gold/live_orders_revenue_by_store_hour")

    delivered = (events.filter((F.col("topic") == "order_status") & (F.col("event_type") == "order_status_changed")
                                & (F.col("status") == "delivered") & F.col("promised_by").isNotNull()
                                & F.col("payload_store").isNotNull())
        .withColumn("on_time", F.col("event_time") <= F.col("promised_by"))
        .groupBy("dt", "payload_store", "hour")
        .agg(F.countDistinct("order_id").alias("delivered_orders"),
             F.sum(F.col("on_time").cast("int")).alias("on_time_orders"))
        .withColumn("sla_adherence_pct", F.when(F.col("delivered_orders") > 0,
                  F.round(F.col("on_time_orders") / F.col("delivered_orders") * 100, 2)).otherwise(0.0))
        .withColumnRenamed("payload_store", "store_id"))
    delivered.write.mode("overwrite").partitionBy("dt").parquet(f"{LAKE}/gold/live_sla_adherence_by_store_hour")

    stockouts = (events.filter((F.col("topic") == "quickcart_alerts") & (F.col("event_type") == "stock_out")
                               & F.col("payload_store").isNotNull() & F.col("sku_id").isNotNull())
        .groupBy("dt", "payload_store", "hour")
        .agg(F.countDistinct("sku_id").alias("stockout_skus"))
        .withColumnRenamed("payload_store", "store_id"))
    capacity_path = f"{DATASET}/store_sku_capacity.csv"
    capacity = (spark.read.option("header", True).csv(capacity_path)
        .filter(F.col("assortment_active_flag").cast("int") == 1)
        .groupBy("store_id").agg(F.countDistinct("sku_id").alias("active_assortment_skus")))
    stockout_rate = (stockouts.join(capacity, "store_id", "left")
        .withColumn("stockout_sku_rate_pct", F.when(F.col("active_assortment_skus") > 0,
                  F.round(F.col("stockout_skus") / F.col("active_assortment_skus") * 100, 4)).otherwise(0.0)))
    stockout_rate.write.mode("overwrite").partitionBy("dt").parquet(f"{LAKE}/gold/live_stockout_rate_by_store_hour")

    print("Live Gold outputs written:")
    print(f" - {LAKE}/gold/live_orders_revenue_by_store_hour")
    print(f" - {LAKE}/gold/live_sla_adherence_by_store_hour")
    print(f" - {LAKE}/gold/live_stockout_rate_by_store_hour")
    spark.stop()


if __name__ == "__main__":
    main()
