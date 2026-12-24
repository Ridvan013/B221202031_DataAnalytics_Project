"""
producer.py - replays data/stream.csv into Kafka, one JSON message per row.

Every row of the held-out stream becomes one message on topic
"machine-events". The message key is the product id; Kafka hashes the key
to choose the partition, so the readings are spread evenly over the 3
partitions (and any repeated key would always go to the same partition).
An event_time (UTC, time of sending) is added to each message.

Environment variables
  KAFKA_BOOTSTRAP        broker list                    (kafka-1:19092,...)
  KAFKA_TOPIC            topic name                     (machine-events)
  STREAM_FILE            csv to replay                  (/data/stream.csv)
  MESSAGES_PER_SECOND    sending rate                   (2)
  MAX_MESSAGES           stop after N messages, 0 = all (0)
"""
import csv
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "machine-events")
STREAM_FILE = os.getenv("STREAM_FILE", "/data/stream.csv")
RATE = float(os.getenv("MESSAGES_PER_SECOND", "2"))
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "0"))

INT_COLS = {"udi", "machine_failure", "twf", "hdf", "pwf", "osf", "rnf"}
FLOAT_COLS = {"air_temp_k", "process_temp_k", "rot_speed_rpm", "torque_nm", "tool_wear_min"}

running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)


def log(msg):
    print(f"[producer {datetime.now():%H:%M:%S}] {msg}", flush=True)


def convert(row):
    out = {}
    for k, v in row.items():
        if v is None or v == "":
            out[k] = None                       # missing value -> JSON null
        elif k in INT_COLS:
            out[k] = int(v)
        elif k in FLOAT_COLS:
            out[k] = float(v)
        else:
            out[k] = v
    return out


def wait_for_topic(admin, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            md = admin.list_topics(timeout=5)
            if TOPIC in md.topics and not md.topics[TOPIC].error:
                parts = md.topics[TOPIC].partitions
                log(f"topic '{TOPIC}' found with {len(parts)} partitions; leaders: "
                    + ", ".join(f"P{p}->broker {parts[p].leader}" for p in sorted(parts)))
                return
        except KafkaException as exc:
            log(f"waiting for Kafka: {exc}")
        time.sleep(2)
    raise SystemExit(f"topic {TOPIC} not available after {timeout}s")


def main():
    conf = {
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "ai4i-producer",
        "acks": "all",                 # wait for all in-sync replicas
        "enable.idempotence": True,    # no duplicates on producer retries
        "linger.ms": 5,
        "compression.type": "lz4",
    }
    wait_for_topic(AdminClient({"bootstrap.servers": BOOTSTRAP}))
    producer = Producer(conf)

    stats = {"ok": 0, "err": 0}
    per_partition = {}

    def on_delivery(err, msg):
        if err is not None:
            stats["err"] += 1
            log(f"delivery failed: {err}")
        else:
            stats["ok"] += 1
            per_partition[msg.partition()] = per_partition.get(msg.partition(), 0) + 1

    with open(STREAM_FILE, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    total = len(rows) if MAX_MESSAGES <= 0 else min(MAX_MESSAGES, len(rows))
    log(f"replaying {total} rows from {STREAM_FILE} at {RATE:g} msg/s "
        f"(~{total / RATE / 60:.1f} min) to topic '{TOPIC}'")

    interval = 1.0 / RATE if RATE > 0 else 0.0
    next_send = time.monotonic()
    sent = 0
    for row in rows[:total]:
        if not running:
            break
        event = convert(row)
        event["event_time"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        producer.produce(TOPIC, key=event["product_id"],
                         value=json.dumps(event).encode("utf-8"),
                         on_delivery=on_delivery)
        producer.poll(0)
        sent += 1
        if sent % 100 == 0:
            log(f"sent {sent}/{total}  delivered={stats['ok']} errors={stats['err']} "
                f"per partition={dict(sorted(per_partition.items()))}")
        next_send += interval
        delay = next_send - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    producer.flush(30)
    log(f"finished: sent={sent} delivered={stats['ok']} errors={stats['err']} "
        f"per partition={dict(sorted(per_partition.items()))}")
    return 0 if stats["err"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
