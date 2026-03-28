# Integrating Kafka with Spark

Using python-kafka and Pyspark for this project, where the spark cluster will read from `input-topic` of kafka, process them and write the outputs to `output-topic` of kafka again. This solves the modern real-time data processing problems with a huge amount of data as pyspark is capable of process data in distributed way.

---

## Prerequisites

| Tool           | Minimum Version |
|----------------|-----------------|
| Docker         | 20.10+          |
| Docker Compose | v2.0+           |

```bash
docker --version
docker compose version
```

---

## Project Structure

```
spark-kafka-integration/
├── docker-compose.yml      # Kafka (KRaft mode) + App service
├── Dockerfile              # Python 3.11 + Java 17 + PySpark image
├── requirements.txt        # pyspark, kafka-python
├── app/
│   ├── config.py           # Settings + topic management helpers
│   ├── producer.py         # Sends clickstream JSON to input-topic
│   ├── processor.py        # Spark Structured Streaming: filter + cast
│   └── consumer.py         # Reads from output-topic to verify flow
└── README.md               # (this file)
```

---

## Architecture

# Run this project

```bash
git clone https://github.com/nakibworkspace/spark-kafka-integration.git
```

# Part 1 — Core Pipeline

## Step 1 — Build the Docker Image

```bash
docker compose build
cd spark-kafka-integration
```

## Step 2 — Start Kafka

```bash
docker compose up -d kafka
```

Wait until Kafka is healthy:

```bash
docker compose ps
```

You should see `kafka` with status **(healthy)** before proceeding.

## Step 3 — Start the Spark Processor (Terminal 1)

```bash
docker compose run --rm app python processor.py
```

Expected output:

```
Kafka is ready at kafka:9092
Created topic: 'input-topic'
Created topic: 'output-topic'
Topic 'input-topic' verified — broker accepted write
Topic 'output-topic' verified — broker accepted write

Streaming: 'input-topic' -> 'output-topic'
Trigger interval: 10 seconds
Press Ctrl+C to stop.
```

Leave this terminal running.

## Step 4 — Start the Consumer (Terminal 2)

```bash
docker compose run --rm app python consumer.py
```

Leave this running — it prints processed events as they arrive.

## Step 5 — Run the Producer (Terminal 3)

```bash
docker compose run --rm app python producer.py
```

## Step 6 — Verify the Pipeline

Switch to **Terminal 2** (consumer). Within ~10 seconds you should see events:

```
[partition=0 offset=1] {"user_id": "user_3", "page": "/cart", "action": "click", "timestamp": "...", "duration_sec": 22}
```

**Checklist:**

- [ ] Only `"action": "click"` events appear (scrolls/hovers filtered out)
- [ ] `duration_sec` is an integer, not a string (column cast applied)
- [ ] Only events with `duration_sec > 5` appear (threshold filter applied)

---

# Part 2 — Experiments

> Keep the pipeline running from Part 1. Each experiment tells you
> what to change, what to observe, and what to learn.

---

## Experiment 1: Peek at Raw Kafka Data

**Goal:** See the unprocessed messages on `input-topic` before Spark touches them.

Open a **new terminal** and run the Kafka console consumer directly inside the broker container:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic input-topic \
  --from-beginning
```

Now run the producer again in another terminal:

```bash
docker compose run --rm app python producer.py
```

**Observe:**
- Raw messages include ALL actions (`click`, `scroll`, `hover`)
- `duration_sec` is a **string** (`"3"` not `3`)
- Compare this with `output-topic` in the consumer — only filtered, cast events remain

Stop with `Ctrl+C`. Try the same for `output-topic`:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic output-topic \
  --from-beginning
```

**What you learn:** Kafka stores raw bytes. The transformation only exists
in Spark's processing layer, not in Kafka itself.

---

## Experiment 2: Send Custom Events via Python REPL

**Goal:** Hand-craft specific events and watch them flow through the pipeline.

```bash
docker compose run --rm app python
```

Inside the Python shell:

```python
import json
from kafka import KafkaProducer
from config import KAFKA_BOOTSTRAP_SERVERS, INPUT_TOPIC

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# This SHOULD pass the filter (click + duration > 5)
producer.send(INPUT_TOPIC, {
    "user_id": "experiment_user",
    "page": "/secret-page",
    "action": "click",
    "duration_sec": "99"
}).get(timeout=10)

# This SHOULD be filtered out (action is "scroll")
producer.send(INPUT_TOPIC, {
    "user_id": "experiment_user",
    "page": "/secret-page",
    "action": "scroll",
    "duration_sec": "99"
}).get(timeout=10)

# This SHOULD be filtered out (duration <= 5)
producer.send(INPUT_TOPIC, {
    "user_id": "experiment_user",
    "page": "/secret-page",
    "action": "click",
    "duration_sec": "2"
}).get(timeout=10)

producer.close()
print("Sent 3 test events!")
```

**Observe in Terminal 2 (consumer):**
- Only the first event (`click` + `duration_sec: 99`) should appear
- The other two are filtered out by the processor

**What you learn:** You can verify exact filter logic by crafting boundary-case events.

---

## Experiment 3: Send Malformed Data

**Goal:** See what happens when Spark receives data that doesn't match the schema.

```bash
docker compose run --rm app python
```

```python
import json
from kafka import KafkaProducer
from config import KAFKA_BOOTSTRAP_SERVERS, INPUT_TOPIC

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# Missing fields
producer.send(INPUT_TOPIC, {"user_id": "broken_user"}).get(timeout=10)

# Completely wrong shape
producer.send(INPUT_TOPIC, {"foo": "bar", "baz": 123}).get(timeout=10)

# Extra fields (not in schema)
producer.send(INPUT_TOPIC, {
    "user_id": "extra_user",
    "page": "/test",
    "action": "click",
    "duration_sec": "15",
    "timestamp": "2025-01-01T00:00:00Z",
    "extra_field": "this is not in the schema"
}).get(timeout=10)

producer.close()
print("Sent malformed events!")
```

**Observe:**
- Events with missing fields parse as `null` for those fields — Spark does NOT crash
- Wrong-shape events produce all-null rows — filtered out by `action == "click"`
- Extra fields are silently ignored — only schema-defined fields are parsed
- The third event (with extra_field) still passes through because it has valid core fields

**What you learn:** `from_json` with a fixed `StructType` schema is resilient.
Unknown fields are dropped, missing fields become `null`.

---

## Experiment 4: Change the Trigger Interval

**Goal:** See how micro-batch frequency affects latency and throughput.

Stop the processor (`Ctrl+C` in Terminal 1). Edit `config.py`:

```python
# Try these values one at a time:
TRIGGER_INTERVAL = "2 seconds"    # low latency, more overhead
TRIGGER_INTERVAL = "30 seconds"   # high latency, fewer batches
```

Rebuild and restart:

```bash
docker compose build
docker compose run --rm app python processor.py
```

Run the producer again and watch the consumer:

```bash
docker compose run --rm app python producer.py
```

**Observe:**
- With `"2 seconds"` — events appear in the consumer almost immediately
- With `"30 seconds"` — events arrive in bulk after a ~30s delay

**What you learn:** `trigger(processingTime=...)` is a latency-vs-throughput knob.
Production pipelines typically use 5-30 seconds. Sub-second triggers exist
(`trigger(processingTime="500 milliseconds")`) but add CPU overhead.

---

## Experiment 5: Change the Filter Logic

**Goal:** Modify what the processor keeps and observe the output change.

Stop the processor. Edit `processor.py`, find the transform section (~line 98):

```python
# ORIGINAL:
transformed = (
    parsed
    .withColumn("duration_sec", col("duration_sec").cast("integer"))
    .filter(col("action") == "click")
    .filter(col("duration_sec") > 5)
)
```

Try these variations:

**A) Keep ALL actions, only filter by duration:**
```python
transformed = (
    parsed
    .withColumn("duration_sec", col("duration_sec").cast("integer"))
    .filter(col("duration_sec") > 10)
)
```

**B) Keep only events on specific pages:**
```python
transformed = (
    parsed
    .withColumn("duration_sec", col("duration_sec").cast("integer"))
    .filter(col("page").isin("/cart", "/checkout"))
)
```

**C) Keep everything (passthrough — no filter):**
```python
transformed = parsed.withColumn(
    "duration_sec", col("duration_sec").cast("integer")
)
```

Rebuild, restart, and send events:

```bash
docker compose build
docker compose down -v --remove-orphans   # clear old checkpoints
docker compose up -d kafka
docker compose run --rm app python processor.py
# (other terminals) consumer + producer
```

**What you learn:** The processor is the only place where business logic lives.
Kafka is just the transport. You can change what gets filtered without touching
the producer or consumer.

---

## Experiment 6: Add a New Column in the Processor

**Goal:** Enrich events with a computed column before writing to output.

Stop the processor. Edit `processor.py` — add an import at the top:

```python
from pyspark.sql.functions import col, from_json, struct, to_json, upper, lit, current_timestamp
```

Change the transform:

```python
transformed = (
    parsed
    .withColumn("duration_sec", col("duration_sec").cast("integer"))
    .filter(col("action") == "click")
    .filter(col("duration_sec") > 5)
    .withColumn("page_upper", upper(col("page")))
    .withColumn("processed_at", current_timestamp().cast("string"))
)
```

Rebuild and restart (clear checkpoints first):

```bash
docker compose build
docker compose down -v --remove-orphans
docker compose up -d kafka
docker compose run --rm app python processor.py
```

**Observe in consumer:** Each output event now has two extra fields:
```json
{"user_id": "user_3", "page": "/cart", "page_upper": "/CART", "processed_at": "2025-...", ...}
```

**What you learn:** Structured Streaming supports the full Spark SQL API —
you can add computed columns, joins, aggregations, and UDFs.

---

## Experiment 7: Checkpoint Recovery (Crash Simulation)

**Goal:** Prove that Spark resumes from where it left off after a crash.

1. Start the full pipeline (processor + consumer + producer).
2. Wait for some events to appear in the consumer.
3. **Kill the processor** with `Ctrl+C` mid-stream (while producer is still sending).
4. Note the last offset shown in the consumer.
5. Restart the processor (do NOT clear checkpoints):

```bash
docker compose run --rm app python processor.py
```

6. Run the producer again.

**Observe:**
- The processor picks up from the **last committed offset**, not from the beginning
- No events are duplicated or lost
- Check `/tmp/spark-checkpoints` inside the container:

```bash
docker compose run --rm app ls -la /tmp/spark-checkpoints/offsets/
```

Each numbered file is a micro-batch commit log.

**What you learn:** Checkpointing is what makes Structured Streaming fault-tolerant.
The `checkpointLocation` stores Kafka offsets + operator state. On restart,
Spark reads the latest checkpoint and resumes exactly where it left off.

---

## Experiment 8: Topic Management from the CLI

**Goal:** Use `config.py` helpers to manage topics interactively.

```bash
docker compose run --rm app python
```

```python
from config import *

# List all topics on the broker
list_topics()

# Create a brand new topic
create_topics(["experiment-topic"], num_partitions=3)

# Verify it exists
list_topics()

# Delete it
delete_topics(["experiment-topic"])

# Verify it's gone
list_topics()
```

**What you learn:** `KafkaAdminClient` gives you full programmatic control
over topics — create, delete, describe, alter configs. In production, topic
management is typically done via Terraform or CI/CD, not manually.

---

## Experiment 9: Produce Different Data Shapes (Sensor Data)

**Goal:** Swap clickstream for IoT sensor data — see how schema changes propagate.

This requires editing **both** producer.py and processor.py.

**producer.py** — replace `generate_event()`:

```python
SENSOR_TYPES = ["temperature", "humidity", "pressure"]

def generate_event():
    return {
        "sensor_id": f"sensor_{random.randint(1, 5)}",
        "type": random.choice(SENSOR_TYPES),
        "value": str(round(random.uniform(10.0, 100.0), 2)),
        "unit": "celsius" if random.random() > 0.5 else "fahrenheit",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
```

**processor.py** — update the schema and transform:

```python
def event_schema():
    return StructType([
        StructField("sensor_id", StringType()),
        StructField("type", StringType()),
        StructField("value", StringType()),
        StructField("unit", StringType()),
        StructField("timestamp", StringType()),
    ])
```

```python
# Transform: cast value to float, keep only temperature readings above 50
transformed = (
    parsed
    .withColumn("value", col("value").cast("float"))
    .filter(col("type") == "temperature")
    .filter(col("value") > 50.0)
)
```

Rebuild and restart (clear checkpoints):

```bash
docker compose build
docker compose down -v --remove-orphans
docker compose up -d kafka
# run processor, consumer, producer in separate terminals
```

**What you learn:** The pipeline is schema-driven. Changing the data shape
only requires updating the producer's `generate_event()` and the processor's
`event_schema()` + transform. Kafka and the consumer don't care — they just
move bytes.

---

# Cleanup

```bash
docker compose down -v --remove-orphans
```

The `-v` flag removes the checkpoint volume so you start completely fresh.

---

# Troubleshooting

| Problem | Fix |
|---------|-----|
| `Kafka not available` errors | Wait for the `kafka` container to become healthy: `docker compose ps` |
| No events in consumer | Processor must be running before the producer sends. Events use `startingOffsets: latest`. |
| Processor `WARN` logs | Normal — Spark logs at WARN level. Look for the `Streaming: ...` line. |
| Want to reprocess all events | `docker compose down -v --remove-orphans` to clear checkpoints, then restart. |
| Port 9092 already in use | Stop any local Kafka, or change the host port in `docker-compose.yml`. |
| Changes not taking effect | You must `docker compose build` after editing any file in `app/`. |
