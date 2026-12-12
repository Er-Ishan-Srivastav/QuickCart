"""Land historical source files in the Bronze layer with ingestion metadata and DQ checks."""
import json
import os
from pyspark.sql import SparkSession, functions as F

from batch.telemetry_metrics import update_batch_metrics

ROOT = os.getenv("DATASET_DIR", "/app/data/raw/quickcart_freshretailnet_reference_dataset")
LAKE = os.getenv("DATA_LAKE_DIR", "/app/data/lake")


def validate_source(df, source_name, required_columns, key_columns):
    missing = sorted(set(required_columns) - set(df.columns))
    if missing:
        raise RuntimeError(f"{source_name} is missing required columns: {missing}")
    rows = df.count()
    null_keys = df.filter(
        F.expr(" OR ".join(f"{column} IS NULL" for column in key_columns))
    ).count()
    checks = {
        f"{source_name}_non_empty": rows > 0,
        f"{source_name}_required_keys_present": null_keys == 0,
    }
    failed = [name for name, passed in checks.items() if not passed]
    if failed:
        raise RuntimeError(f"Bronze DQ checks failed for {source_name}: {failed}")
    return rows, checks


def land_csv(spark, file_name, output_name, required_columns, key_columns):
    path = f"{ROOT}/{file_name}"
    df = spark.read.option("header", True).csv(path)
    rows, checks = validate_source(df, output_name, required_columns, key_columns)
    landed = (df
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(file_name))
        .withColumn("_record_layer", F.lit("bronze")))
    landed.write.mode("overwrite").parquet(f"{LAKE}/bronze/{output_name}")
    return rows, checks


def main():
    spark = SparkSession.builder.appName("QuickCart-Historical-Bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        panel_rows, panel_checks = land_csv(
            spark,
            "historical_store_sku_daily.csv.gz",
            "historical_store_sku_daily",
            ["dt", "store_id", "sku_id", "sale_amount", "hours_sale",
             "latent_demand_units", "stockout_lost_units"],
            ["dt", "store_id", "sku_id"],
        )
        item_rows, item_checks = land_csv(
            spark,
            "historical_order_items.csv.gz",
            "historical_order_items",
            ["order_id", "order_date", "store_id", "quantity", "line_total_inr"],
            ["order_id", "order_date", "store_id"],
        )
        checks = {**panel_checks, **item_checks}
        update_batch_metrics(LAKE, "bronze", {
            "gold_rows": 0,
            "dq_checks_passed": sum(bool(value) for value in checks.values()),
            "dq_checks_total": len(checks),
            "checks": checks,
            "historical_store_sku_daily_rows": panel_rows,
            "historical_order_items_rows": item_rows,
        })
        print(json.dumps({
            "bronze_rows": panel_rows + item_rows,
            "bronze_tables": {
                "historical_store_sku_daily": panel_rows,
                "historical_order_items": item_rows,
            },
            "dq_checks_passed": sum(bool(value) for value in checks.values()),
            "dq_checks_total": len(checks),
            "checks": checks,
        }, indent=2), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
