"""
archive_consumer.py - consumer group B: saves every raw Kafka event to PostgreSQL.

It runs independently of Spark (its own consumer group, so it receives every
message as well). Offsets are committed only after the rows are stored, so a
crash never loses a message; the primary key (partition, offset) makes a
re-delivery harmless (at-least-once delivery + idempotent insert).
"""
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import Json, execute_values
from confluent_kafka import Consumer, KafkaError

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "machine-events")
GROUP = os.getenv("GROUP_ID", "archive-consumer-group-b")
PG_DSN = os.getenv("PG_DSN", "host=postgres dbname=analytics user=spark password=spark")
BATCH = int(os.getenv("BATCH_SIZE", "50"))

running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)


def log(msg):
    print(f"[archiver {datetime.now():%H:%M:%S}] {msg}", flush=True)


def connect_db():
    for attempt in range(30):
        try:
            conn = psycopg2.connect(PG_DSN)
            conn.autocommit = False
            return conn
        except psycopg2.OperationalError as exc:
            log(f"waiting for PostgreSQL ({attempt + 1}/30): {exc}".strip())
            time.sleep(2)
    raise SystemExit("PostgreSQL not reachable")


def main():
    conn = connect_db()
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "client.id": "ai4i-archiver",
    })
    consumer.subscribe([TOPIC],
                       on_assign=lambda c, parts: log(
                           "assigned partitions: " + ", ".join(str(p.partition) for p in parts)))
    log(f"consuming '{TOPIC}' as group '{GROUP}'")

    stored = 0
    while running:
        msgs = consumer.consume(num_messages=BATCH, timeout=1.0)
        rows = []
        for m in msgs:
            if m.error():
                if m.error().code() != KafkaError._PARTITION_EOF:
                    log(f"consumer error: {m.error()}")
                continue
            try:
                payload = json.loads(m.value())
            except (TypeError, ValueError):
                payload = {"_unparsable": m.value().decode("utf-8", "replace")}
            _, ts_ms = m.timestamp()
            rows.append((m.partition(), m.offset(),
                         m.key().decode() if m.key() else None,
                         payload.get("udi"), Json(payload),
                         datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)))
        if not rows:
            continue
        with conn.cursor() as cur:
            execute_values(cur,
                           "INSERT INTO raw_events (kafka_partition, kafka_offset, msg_key, udi, "
                           "payload, kafka_ts) VALUES %s "
                           "ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING", rows)
        conn.commit()
        consumer.commit(asynchronous=False)        # commit offsets only after the DB commit
        stored += len(rows)
        if stored % 200 < len(rows):
            log(f"archived {stored} raw events")

    consumer.close()
    conn.close()
    log(f"stopped after archiving {stored} events")
    return 0


if __name__ == "__main__":
    sys.exit(main())
