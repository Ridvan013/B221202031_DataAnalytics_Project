"""
archive_consumer.py - tüketici grubu B: her ham Kafka mesajını PostgreSQL'e kaydeder.

Spark'tan bağımsız çalışır (ayrı tüketici grubu olduğu için o da bütün
mesajları alır). Okunan konum ancak satırlar kaydedildikten sonra bildirilir;
çökme olursa mesaj kaybolmaz. Birincil anahtar (bölüm, offset) sayesinde
aynı mesajın yeniden gelmesi ikinci kayıt oluşturmaz (en az bir kez teslim).
"""
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

# PostgreSQL bağlantısı ve toplu ekleme aracı
import psycopg2
from psycopg2.extras import Json, execute_values
# Kafka'dan okuyan taraf (consumer)
from confluent_kafka import Consumer, KafkaError

# Ayarlar: Kafka adresi, konu, grup adı, veritabanı bağlantısı
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "machine-events")
# Spark'tan farklı grup adı: iki servis aynı mesajları ayrı ayrı okur
GROUP = os.getenv("GROUP_ID", "archive-consumer-group-b")
PG_DSN = os.getenv("PG_DSN", "host=postgres dbname=analytics user=spark password=spark")
# Bir seferde en çok 50 mesaj alınır
BATCH = int(os.getenv("BATCH_SIZE", "50"))

# False olursa okuma döngüsü durur
running = True


# Kapatma sinyali gelince döngüyü düzgünce bitirir
def stop(*_):
    global running
    running = False


# Docker'ın durdurma sinyali ve Ctrl+C bu fonksiyona bağlanır
signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)


def log(msg):
    # Ekrana saatli bilgi mesajı yazar
    print(f"[archiver {datetime.now():%H:%M:%S}] {msg}", flush=True)


# PostgreSQL hazır olana kadar 2 saniye arayla en çok 30 kez dener
def connect_db():
    for attempt in range(30):
        try:
            conn = psycopg2.connect(PG_DSN)
            # Kayıtlar yalnızca commit() çağrılınca kesinleşsin
            conn.autocommit = False
            return conn
        except psycopg2.OperationalError as exc:
            log(f"waiting for PostgreSQL ({attempt + 1}/30): {exc}".strip())
            time.sleep(2)
    raise SystemExit("PostgreSQL not reachable")


def main():
    conn = connect_db()
    # Kafka tüketicisi burada tanımlanır
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        # Kayıtlı konum yoksa en baştaki mesajdan başla
        "auto.offset.reset": "earliest",
        # Okunan konumu otomatik bildirme, kayıttan sonra kendimiz bildireceğiz
        "enable.auto.commit": False,
        "client.id": "ai4i-archiver",
    })
    # Konuya abone ol, hangi bölümlerin verildiğini ekrana yaz
    consumer.subscribe([TOPIC],  # <<<<<< ADIM 8: ARŞİV KAFKA'DAN OKUYOR
                       on_assign=lambda c, parts: log(
                           "assigned partitions: " + ", ".join(str(p.partition) for p in parts)))
    log(f"consuming '{TOPIC}' as group '{GROUP}'")

    # Şimdiye kadar kaydedilen mesaj sayısı
    stored = 0
    while running:
        # Kafka'dan bir grup mesaj al (en çok 1 saniye bekle)
        msgs = consumer.consume(num_messages=BATCH, timeout=1.0)
        rows = []
        for m in msgs:
            # Hatalı mesajı atla
            if m.error():
                if m.error().code() != KafkaError._PARTITION_EOF:
                    log(f"consumer error: {m.error()}")
                continue
            # JSON'u oku; bozuksa ham metin olarak sakla
            try:
                payload = json.loads(m.value())
            except (TypeError, ValueError):
                payload = {"_unparsable": m.value().decode("utf-8", "replace")}
            # Mesajın Kafka'daki zamanı (milisaniye)
            _, ts_ms = m.timestamp()
            # Kaydedilecek satır: bölüm, offset, anahtar, udi, ham veri, zaman
            rows.append((m.partition(), m.offset(),
                         m.key().decode() if m.key() else None,
                         payload.get("udi"), Json(payload),
                         datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)))
        # Yeni mesaj yoksa okumaya devam et
        if not rows:
            continue
        with conn.cursor() as cur:
            execute_values(cur,
                           "INSERT INTO raw_events (kafka_partition, kafka_offset, msg_key, udi, "
                           "payload, kafka_ts) VALUES %s "
                           "ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING", rows)
        conn.commit()
        consumer.commit(asynchronous=False)        # commit offsets only after the DB commit
        # Sayacı artır, yaklaşık her 200 kayıtta bir durum yaz
        stored += len(rows)
        if stored % 200 < len(rows):
            log(f"archived {stored} raw events")

    # Döngü bitti: Kafka ve veritabanı bağlantılarını kapat
    consumer.close()
    conn.close()
    log(f"stopped after archiving {stored} events")
    return 0


if __name__ == "__main__":
    sys.exit(main())
