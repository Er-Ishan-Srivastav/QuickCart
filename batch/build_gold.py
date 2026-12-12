"""Build typed Silver hourly facts and Gold business summaries using PySpark."""
import os
from pyspark.sql import SparkSession,functions as F,types as T

ROOT=os.getenv("DATASET_DIR","/app/data/raw/quickcart_freshretailnet_reference_dataset")
LAKE=os.getenv("DATA_LAKE_DIR","/app/data/lake")

def main():
    spark=SparkSession.builder.appName("QuickCart-Batch-Gold").getOrCreate(); spark.sparkContext.setLogLevel("WARN")
    panel=spark.read.option("header",True).csv(f"{ROOT}/historical_store_sku_daily.csv.gz")
    ints=F.from_json(F.col("hours_sale"),T.ArrayType(T.IntegerType()))
    stocks=F.from_json(F.col("hours_stock_status"),T.ArrayType(T.IntegerType()))
    typed=(panel.withColumn("dt",F.to_date("dt")).withColumn("sale_amount",F.col("sale_amount").cast("long"))
      .withColumn("latent_demand_units",F.col("latent_demand_units").cast("long")).withColumn("stockout_lost_units",F.col("stockout_lost_units").cast("long"))
      .withColumn("hours_sale_arr",ints).withColumn("hours_stock_arr",stocks)
      .withColumn("discount",F.col("discount").cast("double")).withColumn("precpt",F.col("precpt").cast("double")))
    typed.write.mode("overwrite").partitionBy("dt").parquet(f"{LAKE}/silver/store_sku_daily")
    hourly=(typed.select("dt","store_id","sku_id","sale_amount","latent_demand_units","stockout_lost_units",F.posexplode("hours_sale_arr").alias("hour","units_sold"))
      .withColumn("hour",F.col("hour").cast("int")))
    hourly.write.mode("overwrite").partitionBy("dt").parquet(f"{LAKE}/silver/hourly_sales")
    by_store=(hourly.groupBy("dt","store_id","hour").agg(F.sum("units_sold").alias("units_sold"),F.countDistinct("sku_id").alias("active_skus")))
    by_store.write.mode("overwrite").partitionBy("dt").parquet(f"{LAKE}/gold/units_by_store_hour")
    order_items=spark.read.option("header",True).csv(f"{ROOT}/historical_order_items.csv.gz")
    revenue=(order_items.withColumn("dt",F.to_date("order_date")).withColumn("hour",F.col("hour_of_day").cast("int"))
      .withColumn("quantity",F.col("quantity").cast("long")).withColumn("line_total_inr",F.col("line_total_inr").cast("double"))
      .groupBy("dt","store_id","hour").agg(F.countDistinct("order_id").alias("orders"),F.sum("quantity").alias("units_sold"),F.sum("line_total_inr").alias("revenue_inr")))
    revenue.write.mode("overwrite").partitionBy("dt").parquet(f"{LAKE}/gold/orders_revenue_by_store_hour")
    stockout=(typed.groupBy("dt","store_id").agg(F.sum("stockout_lost_units").alias("lost_units"),F.sum("latent_demand_units").alias("latent_demand"),F.avg(F.col("stockout_flag").cast("double")).alias("sku_day_stockout_rate")))
    stockout.write.mode("overwrite").partitionBy("dt").parquet(f"{LAKE}/gold/stockout_by_store_day")
    forecast_features=(typed.groupBy("store_id","sku_id").agg(F.avg("sale_amount").alias("avg_daily_units"),F.avg("latent_demand_units").alias("avg_latent_daily_units"),
       F.avg("stockout_lost_units").alias("avg_lost_units"),F.avg(F.col("stockout_flag").cast("double")).alias("stockout_day_rate")))
    forecast_features.write.mode("overwrite").parquet(f"{LAKE}/gold/store_sku_demand_profile")
    print("Gold outputs written under",LAKE)
    spark.stop()

if __name__=="__main__": main()
