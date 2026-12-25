"""
Kafka -> Delta Lake bronze layer (Spark Structured Streaming).

Reads every Bluesky topic from Kafka and appends the raw events to one Delta table,
with Kafka metadata for lineage. A checkpoint makes the job exactly-once: if it stops
or crashes, it restarts from the last committed Kafka offsets with no gaps and no
duplicate writes.

Bronze = a faithful, append-only copy of the source. No parsing beyond what is
needed to partition the table; that happens in the silver layer.
"""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
TOPIC_PATTERN = os.getenv("TOPIC_PATTERN", "bsky\\..*")      # all bsky.* topics
LAKE_PATH = os.getenv("LAKE_PATH", "/lake")
BRONZE_PATH = f"{LAKE_PATH}/bronze/events"
CHECKPOINT_PATH = f"{LAKE_PATH}/_checkpoints/bronze_events"
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "1 minute")
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "200000"))


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # A laptop-sized job: few shuffle partitions = fewer, larger files
        .config("spark.sql.shuffle.partitions", "4")
        # Let Delta merge small writes into bigger files automatically
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
        .getOrCreate()
    )


def to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Kafka rows -> bronze rows. Kept as a pure function so it can be unit tested
    on a static DataFrame without Kafka."""
    return kafka_df.select(
        F.col("key").cast("string").alias("did"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic"),
        F.regexp_replace("topic", "^bsky\\.", "").alias("event_type"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        # Jetstream's own event time (microseconds) - the time the event happened
        (F.get_json_object(F.col("value").cast("string"), "$.time_us").cast("long") / 1_000_000)
        .cast("timestamp").alias("event_time"),
        F.current_timestamp().alias("ingested_at"),
        F.to_date("timestamp").alias("event_date"),
    )


def main() -> None:
    spark = build_spark("bronze_events")
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribePattern", TOPIC_PATTERN)
        .option("startingOffsets", "earliest")        # first run: take all retained data
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)  # cap batch size
        .option("failOnDataLoss", "false")            # tolerate Kafka retention deletes
        .load()
    )

    query = (
        to_bronze(kafka_df)
        .writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .partitionBy("event_date", "event_type")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName("bronze_events")
        .start(BRONZE_PATH)
    )

    print(f"Streaming bronze -> {BRONZE_PATH} (trigger {TRIGGER_INTERVAL})", flush=True)
    # Log one line per micro-batch so progress is visible in `docker logs`
    while query.isActive:
        query.awaitTermination(60)
        p = query.lastProgress
        if p:
            print(f"batch={p['batchId']} rows={p['numInputRows']} "
                  f"in={p.get('inputRowsPerSecond', 0):.0f}/s "
                  f"processed={p.get('processedRowsPerSecond', 0):.0f}/s "
                  f"duration_ms={p['durationMs'].get('triggerExecution')}", flush=True)


if __name__ == "__main__":
    main()
