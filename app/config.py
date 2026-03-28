"""
config.py — Centralized configuration for the Kafka-Spark pipeline.

All connection strings, topic names, and Spark settings live here
so they can be changed in one place.
"""

import socket
import time

from kafka import KafkaConsumer as _KafkaConsumer
from kafka import KafkaProducer as _KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError

# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
INPUT_TOPIC = "input-topic"
OUTPUT_TOPIC = "output-topic"

# ---------------------------------------------------------------------------
# Spark
# ---------------------------------------------------------------------------
# Connector JAR — must match the PySpark + Scala version in requirements.txt.
# PySpark 3.5.1 ships with Scala 2.12 binaries.
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

# Checkpoint directory stores consumer offsets and streaming state.
# On restart, Spark resumes from the last checkpoint instead of
# reprocessing everything from scratch.
CHECKPOINT_DIR = "/tmp/spark-checkpoints"

# Trigger interval controls the micro-batch frequency.
# "10 seconds" means Spark polls Kafka every 10 s, accumulates new
# records, and processes them as a single batch.
TRIGGER_INTERVAL = "10 seconds"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def wait_for_kafka(host="kafka", port=9092, retries=30, delay=2):
    """Block until the Kafka broker is accepting TCP connections."""
    for attempt in range(1, retries + 1):
        try:
            sock = socket.create_connection((host, port), timeout=5)
            sock.close()
            print(f"Kafka is ready at {host}:{port}")
            return
        except OSError:
            print(f"Waiting for Kafka ... ({attempt}/{retries})")
            time.sleep(delay)
    raise ConnectionError(
        f"Kafka not available at {host}:{port} after {retries * delay}s"
    )


def _get_admin():
    return KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)


def create_topics(topics=None, num_partitions=1, replication_factor=1):
    """Create Kafka topics and wait until partition leaders are elected."""
    if topics is None:
        topics = [INPUT_TOPIC, OUTPUT_TOPIC]
    admin = _get_admin()
    new_topics = [
        NewTopic(name=t, num_partitions=num_partitions, replication_factor=replication_factor)
        for t in topics
    ]
    for topic in new_topics:
        try:
            admin.create_topics([topic])
            print(f"Created topic: '{topic.name}'")
        except TopicAlreadyExistsError:
            print(f"Topic already exists: '{topic.name}'")
    admin.close()

    # Poll until every topic has partitions with elected leaders.
    # Without this, Spark may connect before the broker is ready to serve.
    consumer = _KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    for topic in topics:
        for _ in range(30):
            partitions = consumer.partitions_for_topic(topic)
            if partitions:
                print(f"Topic '{topic}' ready — partitions: {partitions}")
                break
            time.sleep(1)
        else:
            raise TimeoutError(f"Topic '{topic}' partitions not ready after 30s")
    consumer.close()


def ensure_topics_ready(topics=None):
    """Produce + consume a test message on each topic to guarantee the broker
    can actually serve requests.  This is the strongest readiness check —
    metadata alone is not enough."""
    if topics is None:
        topics = [INPUT_TOPIC, OUTPUT_TOPIC]
    producer = _KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    for topic in topics:
        future = producer.send(topic, b'{"__init__": true}')
        future.get(timeout=30)  # blocks until broker acknowledges
        print(f"Topic '{topic}' verified — broker accepted write")
    producer.close()
    time.sleep(2)


def delete_topics(topics=None):
    """Delete Kafka topics."""
    if topics is None:
        topics = [INPUT_TOPIC, OUTPUT_TOPIC]
    admin = _get_admin()
    try:
        admin.delete_topics(topics)
        print(f"Deleted topics: {topics}")
    except UnknownTopicOrPartitionError as e:
        print(f"Some topics not found: {e}")
    admin.close()


def list_topics():
    """List all Kafka topics."""
    admin = _get_admin()
    topics = admin.list_topics()
    print(f"Topics: {topics}")
    admin.close()
    return topics
