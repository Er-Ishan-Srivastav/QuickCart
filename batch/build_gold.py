"""Build typed Silver hourly facts and Gold business summaries using PySpark."""
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

from batch.telemetry_metrics import update_batch_metrics

ROOT = os.getenv("DATASET_DIR", "/app/data/raw/quickcart_freshretailnet_reference_dataset")
LAKE = os.getenv("DATA_LAKE_DIR", "/app/data/lake")


def main():
    spark = SparkSession.builder.appName("QuickCart-Batch-Gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        bronze_panel = Path(f"{LAKE}/bronze/historical_store_sku_daily")
        panel = (
            spark.read.parquet(str(bronze_panel))
            if bronze_panel.exists()
            else spark.read.option("header", True).csv(
                f"{ROOT}/historical_store_sku_daily.csv.gz"
            )
        )
        ints = F.from_json(F.col("hours_sale"), T.ArrayType(T.IntegerType()))
        stocks = F.from_json(F.col("hours_stock_status"), T.ArrayType(T.IntegerType()))
        typed = (
            panel
            .withColumn("dt", F.to_date("dt"))
            .withColumn("sale_amount", F.col("sale_amount").cast("long"))
            .withColumn("latent_demand_units", F.col("latent_demand_units").cast("long"))
            .withColumn("stockout_lost_units", F.col("stockout_lost_units").cast("long"))
            .withColumn("hours_sale_arr", ints)
            .withColumn("hours_stock_arr", stocks)
            .withColumn("discount", F.col("discount").cast("double"))
            .withColumn("precpt", F.col("precpt").cast("double"))
        )

        profile = typed.agg(
            F.count("*").alias("rows"),
            F.sum(F.when(F.col("dt").isNull(), 1).otherwise(0)).alias("null_dates"),
            F.sum(F.when(F.col("store_id").isNull() | F.col("sku_id").isNull(), 1).otherwise(0)).alias("null_keys"),
            F.sum(F.when(F.col("hours_sale_arr").isNull() | (F.size("hours_sale_arr") != 24), 1).otherwise(0)).alias("invalid_hour_profiles"),
            F.sum(F.when(
                F.col("sale_amount").isNull()
                | F.col("latent_demand_units").isNull()
                | F.col("stockout_lost_units").isNull()
                | (F.col("sale_amount") < 0)
                | (F.col("latent_demand_units") < 0)
                | (F.col("stockout_lost_units") < 0),
                1,
            ).otherwise(0)).alias("invalid_sales_metrics"),
        ).first()

        typed_rows = int(profile["rows"] or 0)
        duplicate_keys = (
            typed.groupBy("dt", "store_id", "sku_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )
        checks = {
            "source_rows_nonzero": typed_rows > 0,
            "date_and_dimension_keys_present": int(profile["null_dates"] or 0) == 0
                and int(profile["null_keys"] or 0) == 0,
            "store_sku_day_unique": duplicate_keys == 0,
            "hourly_sales_arrays_have_24_values": int(profile["invalid_hour_profiles"] or 0) == 0,
            "sales_measures_non_null_and_non_negative": int(profile["invalid_sales_metrics"] or 0) == 0,
        }
        failed = [name for name, passed in checks.items() if not passed]
        if failed:
            raise RuntimeError(f"Historical Silver input failed data-quality checks: {failed}")

        typed.write.mode("overwrite").partitionBy("dt").parquet(
            f"{LAKE}/silver/store_sku_daily"
        )
        hourly = (
            typed.select(
                "dt", "store_id", "sku_id", "sale_amount",
                "latent_demand_units", "stockout_lost_units",
                F.posexplode("hours_sale_arr").alias("hour", "units_sold"),
            )
            .withColumn("hour", F.col("hour").cast("int"))
        )
        hourly_rows = hourly.count()
        checks["hourly_fact_has_24_rows_per_source_row"] = hourly_rows == typed_rows * 24
        if not checks["hourly_fact_has_24_rows_per_source_row"]:
            raise RuntimeError(
                f"Hourly fact cardinality mismatch: {hourly_rows} != {typed_rows} * 24"
            )
        hourly.write.mode("overwrite").partitionBy("dt").parquet(
            f"{LAKE}/silver/hourly_sales"
        )

        by_store = (
            hourly.groupBy("dt", "store_id", "hour")
            .agg(
                F.sum("units_sold").alias("units_sold"),
                F.countDistinct("sku_id").alias("active_skus"),
            )
        )
        by_store_rows = by_store.count()
        by_store.write.mode("overwrite").partitionBy("dt").parquet(
            f"{LAKE}/gold/units_by_store_hour"
        )

        bronze_items = Path(f"{LAKE}/bronze/historical_order_items")
        order_items = (
            spark.read.parquet(str(bronze_items))
            if bronze_items.exists()
            else spark.read.option("header", True).csv(
                f"{ROOT}/historical_order_items.csv.gz"
            )
        )
        revenue = (
            order_items
            .withColumn("dt", F.to_date("order_date"))
            .withColumn("hour", F.col("hour_of_day").cast("int"))
            .withColumn("quantity", F.col("quantity").cast("long"))
            .withColumn("line_total_inr", F.col("line_total_inr").cast("double"))
            .groupBy("dt", "store_id", "hour")
            .agg(
                F.countDistinct("order_id").alias("orders"),
                F.sum("quantity").alias("units_sold"),
                F.sum("line_total_inr").alias("revenue_inr"),
            )
        )
        revenue_rows = revenue.count()
        revenue.write.mode("overwrite").partitionBy("dt").parquet(
            f"{LAKE}/gold/orders_revenue_by_store_hour"
        )

        stockout = (
            typed.groupBy("dt", "store_id")
            .agg(
                F.sum("stockout_lost_units").alias("lost_units"),
                F.sum("latent_demand_units").alias("latent_demand"),
                F.avg(F.col("stockout_flag").cast("double")).alias("sku_day_stockout_rate"),
            )
        )
        stockout_rows = stockout.count()
        stockout.write.mode("overwrite").partitionBy("dt").parquet(
            f"{LAKE}/gold/stockout_by_store_day"
        )

        forecast_features = (
            typed.groupBy("store_id", "sku_id")
            .agg(
                F.avg("sale_amount").alias("avg_daily_units"),
                F.avg("latent_demand_units").alias("avg_latent_daily_units"),
                F.avg("stockout_lost_units").alias("avg_lost_units"),
                F.avg(F.col("stockout_flag").cast("double")).alias("stockout_day_rate"),
            )
        )
        forecast_rows = forecast_features.count()
        forecast_features.write.mode("overwrite").parquet(
            f"{LAKE}/gold/store_sku_demand_profile"
        )

        gold_rows = by_store_rows + revenue_rows + stockout_rows + forecast_rows
        if gold_rows <= 0:
            raise RuntimeError("Historical Gold outputs are empty")

        update_batch_metrics(LAKE, "historical", {
            "gold_rows": gold_rows,
            "dq_checks_passed": sum(bool(value) for value in checks.values()),
            "dq_checks_total": len(checks),
            "checks": checks,
            "source_rows": typed_rows,
            "hourly_silver_rows": hourly_rows,
            "gold_tables": {
                "units_by_store_hour": by_store_rows,
                "orders_revenue_by_store_hour": revenue_rows,
                "stockout_by_store_day": stockout_rows,
                "store_sku_demand_profile": forecast_rows,
            },
        })
        print(json.dumps({
            "gold_rows": gold_rows,
            "dq_checks_passed": sum(bool(value) for value in checks.values()),
            "dq_checks_total": len(checks),
            "checks": checks,
            "output": LAKE,
        }, indent=2), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
