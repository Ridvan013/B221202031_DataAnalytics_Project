"""
export_run.py - çalışan sistemden canlı akışın sonuçlarını dışarı aktarır.

output/ klasörüne yazdıkları:
  stream_batches.csv     her Spark grubu için bir satır (batch_metrics tablosu)
  stream_stats.json      canlı doğruluk, hız ve gecikme özeti
  consumer_groups.txt    arşiv grubunun durumu ve tüketici gruplarının listesi
  topic_describe.txt     konunun bölüm liderleri, kopyaları ve güncel kopyaları (ISR)

Sistem çalışırken veya akış bitince çalıştırın:  python analysis/export_run.py
"""
import csv
import io
import json
import os
import subprocess

# Proje klasörü ve çıktı klasörü
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "output")
os.makedirs(OUT, exist_ok=True)
# Kafka komutlarının yeri ve bağlanılacak sunucu (kapsayıcı içinde)
KAFKA_BIN = "/opt/kafka/bin"
BOOT = "kafka-1:19092"


# Bir komut çalıştırır ve çıktısını döndürür
def sh(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True).stdout


# PostgreSQL sorgusunu kapsayıcıda çalıştırır, sonucu satır listesi yapar
def psql_csv(sql):
    txt = sh("docker", "exec", "postgres", "psql", "-U", "spark", "-d", "analytics",
             "-c", f"COPY ({sql}) TO STDOUT WITH CSV HEADER")
    return list(csv.DictReader(io.StringIO(txt)))


# Tek satırlık sonuç döndüren sorgular için
def one(sql):
    return psql_csv(sql)[0]


# Bütün Spark gruplarını CSV dosyasına yaz
batches = psql_csv("SELECT * FROM batch_metrics ORDER BY batch_id")
with open(os.path.join(OUT, "stream_batches.csv"), "w", newline="") as f:
    if batches:
        w = csv.DictWriter(f, fieldnames=batches[0].keys())
        w.writeheader()
        w.writerows(batches)

# Canlı tahminlerin özeti: karışıklık matrisi ve gecikme değerleri
conf = one("SELECT count(*) n, count(DISTINCT udi) n_distinct, sum(prediction) alerts, "
           "sum(actual_failure) failures, "
           "sum(CASE WHEN prediction=1 AND actual_failure=1 THEN 1 ELSE 0 END) tp, "
           "sum(CASE WHEN prediction=1 AND actual_failure=0 THEN 1 ELSE 0 END) fp, "
           "sum(CASE WHEN prediction=0 AND actual_failure=0 THEN 1 ELSE 0 END) tn, "
           "sum(CASE WHEN prediction=0 AND actual_failure=1 THEN 1 ELSE 0 END) fn, "
           "min(event_time) first_event, max(event_time) last_event, "
           "percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM processed_at-event_time)) lat_p50, "
           "percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM processed_at-event_time)) lat_p95, "
           "max(extract(epoch FROM processed_at-event_time)) lat_max FROM predictions")
# Spark gruplarının özeti: satır sayısı ve işlem süresi
bstats = one("SELECT count(*) n, percentile_cont(0.5) WITHIN GROUP (ORDER BY num_rows) rows_p50, "
             "max(num_rows) rows_max, percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) dur_p50, "
             "percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) dur_p95, max(duration_ms) dur_max "
             "FROM batch_metrics")
# Arşivlenen ham mesaj sayısı
raw = one("SELECT count(*) n, count(DISTINCT udi) n_distinct FROM raw_events")
# Bölüm başına ölçüm sayısı
parts = psql_csv("SELECT kafka_partition p, count(*) n FROM predictions GROUP BY 1 ORDER BY 1")
# Arıza türüne göre toplam ve yakalanan
modes = psql_csv("SELECT failure_mode mode, count(*) n, sum(prediction) detected FROM predictions "
                 "WHERE actual_failure=1 GROUP BY 1 ORDER BY 1")

# Sorgudan gelen metinleri sayıya çevir
tp, fp, tn, fn = (int(conf[k]) for k in ("tp", "fp", "tn", "fn"))
# Bütün sonuçları tek sözlükte topla
stats = {
    "predictions": int(conf["n"]), "distinct_udi": int(conf["n_distinct"]),
    "alerts": int(conf["alerts"]), "failures": int(conf["failures"]),
    "tp": tp, "fp": fp, "tn": tn, "fn": fn,
    # Canlı precision, recall, F1 ve doğruluk
    "precision": tp / (tp + fp) if tp + fp else None,
    "recall": tp / (tp + fn) if tp + fn else None,
    "f1": 2 * tp / (2 * tp + fp + fn) if tp else None,
    "accuracy": (tp + tn) / max(1, tp + fp + tn + fn),
    "first_event": conf["first_event"], "last_event": conf["last_event"],
    # Uçtan uca gecikme (saniye): ortanca, %95 ve en yüksek
    "latency_s_p50": float(conf["lat_p50"]), "latency_s_p95": float(conf["lat_p95"]),
    "latency_s_max": float(conf["lat_max"]),
    "batches": int(bstats["n"]), "rows_per_batch_p50": float(bstats["rows_p50"]),
    "rows_per_batch_max": int(bstats["rows_max"]),
    "batch_ms_p50": float(bstats["dur_p50"]), "batch_ms_p95": float(bstats["dur_p95"]),
    "batch_ms_max": int(bstats["dur_max"]),
    "raw_events": int(raw["n"]), "raw_distinct_udi": int(raw["n_distinct"]),
    "per_partition": {r["p"]: int(r["n"]) for r in parts},
    "modes": {r["mode"]: {"failures": int(r["n"]), "detected": int(r["detected"])} for r in modes},
}
# Özeti output/stream_stats.json dosyasına yaz
with open(os.path.join(OUT, "stream_stats.json"), "w") as f:
    json.dump(stats, f, indent=2)
print(json.dumps(stats, indent=2))

# Kafka tüketici gruplarının durumunu al
groups = ""
for g in ("archive-consumer-group-b",):
    groups += sh("docker", "exec", "kafka-1", f"{KAFKA_BIN}/kafka-consumer-groups.sh",
                 "--bootstrap-server", BOOT, "--describe", "--group", g)
groups += "\n" + sh("docker", "exec", "kafka-1", f"{KAFKA_BIN}/kafka-consumer-groups.sh",
                    "--bootstrap-server", BOOT, "--list")
with open(os.path.join(OUT, "consumer_groups.txt"), "w") as f:
    f.write(groups)
# Konunun bölüm ve kopya bilgisini dosyaya yaz
with open(os.path.join(OUT, "topic_describe.txt"), "w") as f:
    f.write(sh("docker", "exec", "kafka-1", f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server",
               BOOT, "--describe", "--topic", "machine-events"))
    # Bölümlerin son offset değerleri (mesaj sayıları)
    f.write(sh("docker", "exec", "kafka-1", f"{KAFKA_BIN}/kafka-get-offsets.sh", "--bootstrap-server",
               BOOT, "--topic", "machine-events"))
print(groups)
