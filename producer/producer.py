"""
producer.py - data/stream.csv dosyasını Kafka'ya gönderir, her satır bir JSON mesajı.

Akışa ayrılan her satır "machine-events" konusuna bir mesaj olarak gider.
Mesaj anahtarı ürün kimliğidir. Kafka anahtarın özetine (hash) göre bölüm
seçer; ölçümler 3 bölüme yaklaşık eşit dağılır, aynı anahtar her zaman
aynı bölüme gider.
Her mesaja event_time (UTC, gönderilme zamanı) eklenir.

Ortam değişkenleri
  KAFKA_BOOTSTRAP        broker listesi                 (kafka-1:19092,...)
  KAFKA_TOPIC            konu adı                       (machine-events)
  STREAM_FILE            gönderilecek CSV               (/data/stream.csv)
  MESSAGES_PER_SECOND    saniyedeki mesaj sayısı        (2)
  MAX_MESSAGES           N mesajdan sonra dur, 0 = hepsi (0)
"""
import csv
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

# Kafka'ya bağlanan Python kütüphanesi
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient

# Ayarlar: ortam değişkeni verilmezse ikinci değer kullanılır
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "machine-events")
STREAM_FILE = os.getenv("STREAM_FILE", "/data/stream.csv")
# Gönderim hızı: saniyede kaç mesaj (varsayılan 2)
RATE = float(os.getenv("MESSAGES_PER_SECOND", "2"))
# En çok kaç mesaj gönderilsin (0 = hepsi)
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "0"))

# Tam sayıya ve ondalık sayıya çevrilecek sütunlar
INT_COLS = {"udi", "machine_failure", "twf", "hdf", "pwf", "osf", "rnf"}
FLOAT_COLS = {"air_temp_k", "process_temp_k", "rot_speed_rpm", "torque_nm", "tool_wear_min"}

# False olursa gönderim döngüsü durur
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
    print(f"[producer {datetime.now():%H:%M:%S}] {msg}", flush=True)


# CSV'deki metinleri doğru tipe çevirir (CSV'de her şey metindir)
def convert(row):
    out = {}
    for k, v in row.items():
        if v is None or v == "":
            # Boş değer JSON'da null olur
            out[k] = None
        elif k in INT_COLS:
            out[k] = int(v)
        elif k in FLOAT_COLS:
            out[k] = float(v)
        else:
            out[k] = v
    return out


# Kafka konusu hazır olana kadar bekler (en çok 120 saniye)
def wait_for_topic(admin, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            # Kafka'ya sor: konu var mı, sorunsuz mu?
            md = admin.list_topics(timeout=5)
            if TOPIC in md.topics and not md.topics[TOPIC].error:
                # Konu hazır: bölüm sayısını ve lider sunucuları yaz
                parts = md.topics[TOPIC].partitions
                log(f"topic '{TOPIC}' found with {len(parts)} partitions; leaders: "
                    + ", ".join(f"P{p}->broker {parts[p].leader}" for p in sorted(parts)))
                return
        except KafkaException as exc:
            log(f"waiting for Kafka: {exc}")
        # Hazır değilse 2 saniye sonra yeniden dene
        time.sleep(2)
    raise SystemExit(f"topic {TOPIC} not available after {timeout}s")


def main():
    # Producer ayarları
    conf = {
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "ai4i-producer",
        "acks": "all",                 # wait for all in-sync replicas
        "enable.idempotence": True,    # no duplicates on producer retries
        "linger.ms": 5,
        "compression.type": "lz4",
    }
    # Önce konuyu bekle, sonra producer'ı oluştur
    wait_for_topic(AdminClient({"bootstrap.servers": BOOTSTRAP}))
    producer = Producer(conf)

    # Sayaçlar: başarılı, hatalı ve bölüm başına mesaj sayısı
    stats = {"ok": 0, "err": 0}
    per_partition = {}

    # Kafka her mesaj için onay veya hata döndürünce çağrılır
    def on_delivery(err, msg):
        if err is not None:
            stats["err"] += 1
            log(f"delivery failed: {err}")
        else:
            stats["ok"] += 1
            per_partition[msg.partition()] = per_partition.get(msg.partition(), 0) + 1

    # Gönderilecek satırları CSV'den oku
    with open(STREAM_FILE, newline="", encoding="utf-8") as f:  # <<<<<< ADIM 5: CSV OKUNUYOR
        rows = list(csv.DictReader(f))
    # MAX_MESSAGES verildiyse o kadarını gönder
    total = len(rows) if MAX_MESSAGES <= 0 else min(MAX_MESSAGES, len(rows))
    # Kaç mesajın hangi hızla gideceğini ekrana yaz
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
        producer.produce(TOPIC, key=event["product_id"],  # <<<<<< ADIM 5: KAFKA'YA GÖNDERİLİYOR
                         value=json.dumps(event).encode("utf-8"),
                         on_delivery=on_delivery)
        producer.poll(0)
        # Sayacı artır, her 100 mesajda bir durum yaz
        sent += 1
        if sent % 100 == 0:
            log(f"sent {sent}/{total}  delivered={stats['ok']} errors={stats['err']} "
                f"per partition={dict(sorted(per_partition.items()))}")
        # Bir sonraki mesajın zamanına kadar bekle (hız sabit kalsın)
        next_send += interval
        delay = next_send - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    # Bekleyen mesajların gitmesi için en çok 30 saniye bekle
    producer.flush(30)
    log(f"finished: sent={sent} delivered={stats['ok']} errors={stats['err']} "
        f"per partition={dict(sorted(per_partition.items()))}")
    # Hata yoksa 0, varsa 1 koduyla çık
    return 0 if stats["err"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
