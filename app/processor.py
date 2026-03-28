"""
processor.py — PySpark Structured Streaming pipeline.

Reads JSON clickstream events from 'input-topic', applies transformations,
and writes filtered results to 'output-topic'.

Key Concepts
-------------
Checkpointing
    Spark persists streaming progress (consumer offsets + operator state)
    to `checkpointLocation`.  If the job crashes and restarts it resumes
    from the last checkpoint — no duplicate processing, no data loss.

Trigger Interval
    `trigger(processingTime="10 seconds")` tells Spark to poll Kafka and
    process a micro-batch every 10 seconds.  Lower values give lower
    latency; higher values improve throughput by batching more records.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, struct, to_json
from pyspark.sql.types import StringType, StructField, StructType

from config import (
    CHECKPOINT_DIR,
    INPUT_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    OUTPUT_TOPIC,
    SPARK_KAFKA_PACKAGE,
    TRIGGER_INTERVAL,
    create_topics,
    ensure_topics_ready,
    wait_for_kafka,
)


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------
def create_spark_session():
    """Initialize a local SparkSession with the Kafka connector JAR."""
    return (
        SparkSession.builder
        .appName("kafka-spark-processor")
        .master("local[*]")
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
# def event_schema():
#     """Schema matching the JSON events produced by producer.py."""
#     return StructType([
#         StructField("user_id", StringType()),
#         StructField("page", StringType()),
#         StructField("action", StringType()),
#         StructField("timestamp", StringType()),
#         StructField("duration_sec", StringType()),  # string on purpose
#     ])

## EXPERIMENT-9
def event_schema():
    return StructType([
        StructField("sensor_id", StringType()),
        StructField("type", StringType()),
        StructField("value", StringType()),
        StructField("unit", StringType()),
        StructField("timestamp", StringType()),
    ])

# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------
def main():
    # Ensure Kafka is up, topics exist, and broker can serve requests
    wait_for_kafka()
    create_topics()
    ensure_topics_ready()

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    schema = event_schema()

    # ---- Read stream from Kafka ----
    # Kafka messages expose key, value, topic, partition, offset, timestamp.
    # We only need `value` which carries our JSON payload as bytes.
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # ---- Parse JSON ----
    parsed = (
        raw_stream
        .select(from_json(col("value").cast("string"), schema).alias("data"))
        .select("data.*")
    )

    # ---- Transform ----
    # 1. Cast duration_sec from string -> integer  (column cast)
    # 2. Keep only "click" events with duration > 5 seconds  (filter)
    # transformed = (
    #     parsed
    #     .withColumn("duration_sec", col("duration_sec").cast("integer"))
    #     .filter(col("action") == "click")
    #     .filter(col("duration_sec") > 5)
    # )

    ## EXPERIMENT-9
    # Transform: cast value to float, keep only temperature readings above 50
    transformed = (
        parsed
        .withColumn("value", col("value").cast("float"))
        .filter(col("type") == "temperature")
        .filter(col("value") > 50.0)
    )

    # ---- Write stream to Kafka ----
    # * checkpointLocation — stores offsets + state for exactly-once resume.
    # * trigger(processingTime=...) — micro-batch cadence.
    query = (
        transformed
        .select(to_json(struct("*")).alias("value"))
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", OUTPUT_TOPIC)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    print(f"\nStreaming: '{INPUT_TOPIC}' -> '{OUTPUT_TOPIC}'")
    print(f"Trigger interval: {TRIGGER_INTERVAL}")
    print("Press Ctrl+C to stop.\n")
    query.awaitTermination()


if __name__ == "__main__":
    main()
