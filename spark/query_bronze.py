"""
Inspect the bronze Delta table: row counts, events per hour by type, table history.

Run (while the stack is up):  query_bronze.bat
"""

from bronze_stream import BRONZE_PATH, build_spark


def main() -> None:
    spark = build_spark("query_bronze")
    spark.sparkContext.setLogLevel("ERROR")

    spark.read.format("delta").load(BRONZE_PATH).createOrReplaceTempView("bronze")

    print("\n=== Total rows ===")
    spark.sql("SELECT COUNT(*) AS rows, MIN(event_time) AS first_event, "
              "MAX(event_time) AS last_event FROM bronze").show(truncate=False)

    print("=== Rows by event type ===")
    spark.sql("SELECT event_type, COUNT(*) AS rows FROM bronze "
              "GROUP BY event_type ORDER BY rows DESC").show()

    print("=== Events per hour (last 24 h) ===")
    spark.sql("""
        SELECT date_trunc('hour', event_time) AS hour,
               SUM(CASE WHEN event_type = 'likes'   THEN 1 ELSE 0 END) AS likes,
               SUM(CASE WHEN event_type = 'posts'   THEN 1 ELSE 0 END) AS posts,
               SUM(CASE WHEN event_type = 'reposts' THEN 1 ELSE 0 END) AS reposts,
               SUM(CASE WHEN event_type = 'follows' THEN 1 ELSE 0 END) AS follows,
               COUNT(*) AS total
        FROM bronze
        WHERE event_time >= current_timestamp() - INTERVAL 24 HOURS
        GROUP BY 1 ORDER BY 1 DESC
    """).show(24, truncate=False)

    print("=== Duplicate check (same Kafka offset written twice = exactly-once broken) ===")
    spark.sql("""
        SELECT COUNT(*) AS duplicate_offsets FROM (
          SELECT topic, kafka_partition, kafka_offset FROM bronze
          GROUP BY 1, 2, 3 HAVING COUNT(*) > 1)
    """).show()

    print("=== Delta table history (last 5 commits) ===")
    spark.sql(f"DESCRIBE HISTORY delta.`{BRONZE_PATH}` LIMIT 5") \
        .select("version", "timestamp", "operation", "operationMetrics.numOutputRows") \
        .show(truncate=False)


if __name__ == "__main__":
    main()
