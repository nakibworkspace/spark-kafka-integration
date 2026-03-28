"""
consumer.py — Reads processed events from Kafka 'output-topic'.

Run this after the processor is streaming to verify that filtered,
transformed records arrive on the output topic.
"""

import json

from kafka import KafkaConsumer

from config import KAFKA_BOOTSTRAP_SERVERS, OUTPUT_TOPIC, wait_for_kafka


def create_consumer():
    return KafkaConsumer(
        OUTPUT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        group_id="output-consumer-group",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )


def main():
    wait_for_kafka()
    consumer = create_consumer()
    print(f"Listening on '{OUTPUT_TOPIC}' ... (Ctrl+C to stop)\n")

    try:
        for message in consumer:
            print(f"[partition={message.partition} offset={message.offset}] {message.value}")
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
