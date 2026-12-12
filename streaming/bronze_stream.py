"""Spark Structured Streaming ingestion to Bronze Parquet with basic metrics."""
import os
from pyspark.sql import SparkSession, functions as F
from redis import Redis

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092")
TOPICS = os.getenv("KAFKA_TOPICS", "order_event,inventory_event,rider_location,order_status,quickcart_alerts")
LAKE = os.getenv("DATA_LAKE_DIR", "/app/data/lake")
CHECKPOINT = os.getenv("SPARK_CHECKPOINT_DIR", "/app/data/checkpoints/bronze")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")


def write_microbatch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    count = batch_df.count()
    latency = batch_df.approxQuantile("processing_latency_ms", [0.95], 0.01)
    # One deterministic directory per Spark micro-batch makes foreachBatch replay
    # idempotent if the driver fails after writing but before checkpoint commit.
    (batch_df.write.format("parquet").mode("overwrite")
        .partitionBy("event_date", "topic").save(f"{LAKE}/bronze/events/batch_id={batch_id}"))
    client = Redis.from_url(REDIS_URL, decode_responses=True)
    marker = f"qc:spark:bronze:batch:{batch_id}"
    if not client.exists(marker):
        pipe = client.pipeline(transaction=True)
        pipe.set(marker, "1", ex=7 * 86400)
        pipe.incrby("qc:metrics:spark_processed", count)
        pipe.incrby("qc:telemetry:processed_total", count)
        pipe.set("qc:metrics:spark_last_batch_id", batch_id)
        bucket = int(__import__("time").time())
        rate_key = f"qc:metrics:events:{bucket}"
        pipe.incrby(rate_key, count)
        pipe.expire(rate_key, 120)
        if latency:
            pipe.set("qc:metrics:spark_processing_p95_ms", round(latency[0], 2))
        pipe.execute()
    client.close()


def main():
    spark = SparkSession.builder.appName("QuickCart-Bronze-Stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    raw = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPICS)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false").load())
    events = (raw.select(
        F.col("topic"), F.col("partition"), F.col("offset"),
        F.col("timestamp").alias("ingest_time"),
        F.col("key").cast("string").alias("message_key"),
        F.col("value").cast("string").alias("raw_json"))
        .withColumn("event_time_text", F.coalesce(F.get_json_object("raw_json", "$.event_time"), F.get_json_object("raw_json", "$.event_ts")))
        .withColumn("event_time", F.to_timestamp("event_time_text"))
        .withColumn("processing_latency_ms", (F.col("ingest_time").cast("double") - F.col("event_time").cast("double")) * 1000)
        .withColumn("event_date", F.to_date("ingest_time")))
    query = (events.writeStream.foreachBatch(write_microbatch)
        .option("checkpointLocation", CHECKPOINT).outputMode("append").start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
