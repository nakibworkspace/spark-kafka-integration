"""
producer.py — Sends simulated clickstream events to Kafka 'input-topic'.

Each event is a JSON object with user_id, page, action, timestamp, and
duration_sec (deliberately stored as a string so the processor can
demonstrate a column cast).
"""

import json
import random
import time

from kafka import KafkaProducer

from config import KAFKA_BOOTSTRAP_SERVERS, INPUT_TOPIC, wait_for_kafka

PAGES = ["/home", "/products", "/cart", "/checkout", "/profile"]
ACTIONS = ["click", "scroll", "hover", "click", "click"]  # weighted toward clicks
NUM_EVENTS = 50
SEND_INTERVAL = 0.5  # seconds between events


def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


# def generate_event():
#     return {
#         "user_id": f"user_{random.randint(1, 10)}",
#         "page": random.choice(PAGES),
#         "action": random.choice(ACTIONS),
#         "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
#         "duration_sec": str(random.randint(1, 30)),
#     }

## EXPERIMENT-9
SENSOR_TYPES = ["temperature", "humidity", "pressure"]

def generate_event():
    return {
        "sensor_id": f"sensor_{random.randint(1, 5)}",
        "type": random.choice(SENSOR_TYPES),
        "value": str(round(random.uniform(10.0, 100.0), 2)),
        "unit": "celsius" if random.random() > 0.5 else "fahrenheit",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }

def main():
    wait_for_kafka()
    producer = create_producer()
    print(f"Sending {NUM_EVENTS} events to '{INPUT_TOPIC}' ...\n")

    for i in range(1, NUM_EVENTS + 1):
        event = generate_event()
        producer.send(INPUT_TOPIC, value=event)
        print(f"[{i}/{NUM_EVENTS}] Sent: {event}")
        time.sleep(SEND_INTERVAL)

    producer.flush()
    producer.close()
    print(f"\nDone. {NUM_EVENTS} events sent to '{INPUT_TOPIC}'.")


if __name__ == "__main__":
    main()
