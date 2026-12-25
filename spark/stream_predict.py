"""
stream_predict.py - canlı tahmin yapan Spark Structured Streaming kodu (tüketici A).

  Kafka konusu "machine-events"  --readStream-->  JSON'u sütunlara ayır
      --> eğitilmiş MLlib PipelineModel (eğitimdekiyle aynı ön işleme)
      --> arıza skoru + alarm (skor >= seçilen eşik)
      --> foreachBatch: PostgreSQL "predictions" tablosuna tekrarsız kayıt
                        + her grup için "batch_metrics" tablosuna bir satır

Her 5 saniyede bir veri grubu işlenir. Okunan konum checkpoint klasöründe
saklanır; iş yeniden başlarsa kaldığı yerden sürer. ON CONFLICT DO NOTHING
aynı ölçümün ikinci kez kaydedilmesini önler.
"""
import json
import os
import time
from datetime import datetime, timezone

# Kaydedilmiş, eğitilmiş zinciri yüklemek için
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Ortak ayarlar ve mesaj şeması
import common as C

CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/checkpoints/predictions")
READY_FILE = "/tmp/stream_ready"          # used by the docker healthcheck
TRIGGER = os.getenv("TRIGGER_INTERVAL", "5 seconds")
MAX_OFFSETS = os.getenv("MAX_OFFSETS_PER_TRIGGER", "500")

# predictions tablosuna yazılacak sütunlar
OUT_COLS = ["udi", "product_id", "type", "air_temp_k", "process_temp_k",
            "rot_speed_rpm", "torque_nm", "tool_wear_min", "temp_diff_k",
            "power_w", "strain_nm_min", "failure_prob", "prediction",
            "actual_failure", "failure_mode", "event_time", "kafka_partition",
            "kafka_offset", "kafka_ts", "processed_at", "batch_id"]


def log(msg):
    # Ekrana saatli bilgi mesajı yazar
    print(f"[stream {datetime.now():%H:%M:%S}] {msg}", flush=True)


def jdbc_exec(spark, sql):
    """PostgreSQL'de tek bir SQL komutu çalıştırır (JDBC sürücüsüyle)."""
    # Python'dan Spark'ın Java tarafına ulaş
    jvm = spark.sparkContext._jvm
    # Kullanıcı adı ve şifreyle veritabanına bağlan
    props = jvm.java.util.Properties()
    props.setProperty("user", C.PG_USER)
    props.setProperty("password", C.PG_PASSWORD)
    conn = jvm.java.sql.DriverManager.getConnection(C.PG_URL, props)
    # SQL'i çalıştır; hata olsa bile bağlantıyı kapat
    try:
        stmt = conn.createStatement()
        stmt.execute(sql)
        stmt.close()
    finally:
        conn.close()


def main():
    # Önceki çalışmadan kalan "hazırım" dosyasını sil
    if os.path.exists(READY_FILE):
        os.remove(READY_FILE)
    with open(C.META_PATH) as f:
        meta = json.load(f)
    threshold = float(meta["threshold"])

    spark = (SparkSession.builder.appName("machine-failure-streaming")  # <<<<<< ADIM 7: SPARK BAŞLIYOR
             .config("spark.sql.shuffle.partitions", "3")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.metricsEnabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    model = PipelineModel.load(C.MODEL_PATH)  # <<<<<< ADIM 7: MODEL YÜKLENİYOR
    log(f"loaded {meta['model']} pipeline from {C.MODEL_PATH} "
        f"(alert threshold {threshold:.2f}, trained {meta['trained_at']})")

    # ---------------------------------------------------------------- Kafka'dan okuma
    kafka = (spark.readStream.format("kafka")  # <<<<<< ADIM 7: SPARK KAFKA'YA BAĞLANIYOR
             .option("kafka.bootstrap.servers", C.KAFKA_BOOTSTRAP)
             .option("subscribe", C.KAFKA_TOPIC)
             .option("startingOffsets", "earliest")
             .option("maxOffsetsPerTrigger", MAX_OFFSETS)
             .option("groupIdPrefix", "spark-consumer-group-a")
             .option("failOnDataLoss", "false")
             .load())

    # ---------------------------------------------------------------- parse
    events = (kafka
              .select(F.from_json(F.col("value").cast("string"), C.EVENT_SCHEMA).alias("e"),
                      F.col("partition").alias("kafka_partition"),
                      F.col("offset").alias("kafka_offset"),
                      F.col("timestamp").alias("kafka_ts"))
              .select("e.*", "kafka_partition", "kafka_offset", "kafka_ts")
              .filter(F.col("udi").isNotNull())                 # drop malformed messages
              .withColumn("event_time", F.to_timestamp("event_time")))

    # ---------------------------------------------------------------- predict
    scored = model.transform(events)  # <<<<<< ADIM 7: TAHMİN
    modes = [F.when(F.col(m) == 1, F.lit(m.upper())) for m in ["twf", "hdf", "pwf", "osf", "rnf"]]
    predictions = (scored
                   .withColumn("failure_prob", vector_to_array("probability")[1])
                   .withColumn("prediction", (F.col("failure_prob") >= threshold).cast("int"))  # <<<<<< ADIM 7: ALARM KARARI (eşik 0,84)
                   .withColumn("actual_failure", F.col(C.LABEL))
                   .withColumn("failure_mode",
                               F.when(F.col(C.LABEL) == 1,
                                      F.coalesce(F.nullif(F.concat_ws(",", *modes), F.lit("")),
                                                 F.lit("UNKNOWN")))
                               .otherwise(F.lit("NONE"))))

    # ---------------------------------------------------------------- PostgreSQL'e yazma
    # Veritabanı bağlantı bilgileri. truncate: tabloyu silme, yalnızca içini boşalt.
    jdbc_props = {"user": C.PG_USER, "password": C.PG_PASSWORD,
                  "driver": "org.postgresql.Driver", "truncate": "true"}
    # SQL'de kullanılacak sütun listesi
    col_list = ", ".join(OUT_COLS)

    # Spark her veri grubunda (yaklaşık 5 sn'de bir) bu fonksiyonu çağırır
    def write_batch(batch_df, batch_id):
        # Süreyi ölç (monotonic: bilgisayar saatinin değişmesinden etkilenmez)
        started = time.monotonic()
        started_ts = datetime.now(timezone.utc).isoformat(sep=" ")
        # İşlenme zamanını ve grup numarasını ekle, sonucu bellekte tut
        out = (batch_df
               .withColumn("processed_at", F.current_timestamp())
               .withColumn("batch_id", F.lit(batch_id).cast("long"))
               .select(*OUT_COLS)
               .persist())
        # grubun özeti tek seferde: satır sayısı, alarm sayısı, ortalama gecikme (ms)
        stats = out.agg(F.count(F.lit(1)).alias("n"),
                        F.sum("prediction").alias("alerts"),
                        F.avg((F.col("processed_at").cast("double")
                               - F.col("event_time").cast("double")) * 1000).alias("lat")).first()
        # Grup boşsa yazacak bir şey yok, çık
        n = stats["n"]
        if n == 0:
            out.unpersist()
            return

        # 1) staging table (overwrite + truncate keeps its schema)  2) idempotent upsert
        out.write.jdbc(C.PG_URL, "predictions_stage", mode="overwrite", properties=jdbc_props)  # <<<<<< ADIM 7: VERİTABANINA YAZMA
        jdbc_exec(spark, f"INSERT INTO predictions ({col_list}) "
                         f"SELECT {col_list} FROM predictions_stage "
                         f"ON CONFLICT (udi) DO NOTHING")
        duration_ms = int((time.monotonic() - started) * 1000)
        # Grubun istatistiklerini batch_metrics tablosuna ekle
        jdbc_exec(spark,
                  "INSERT INTO batch_metrics (batch_id, started_at, finished_at, num_rows, "
                  "num_alerts, duration_ms, avg_latency_ms) VALUES "
                  f"({batch_id}, '{started_ts}', now(), {n}, {int(stats['alerts'] or 0)}, "
                  f"{duration_ms}, {float(stats['lat'] or 0):.1f}) "
                  "ON CONFLICT (batch_id) DO NOTHING")

        # Grup özetini ve en yüksek skorlu 5 ölçümü ekrana yaz
        print("-" * 60, f"\nBatch: {batch_id}   ({n} records, {int(stats['alerts'] or 0)} alerts, "
              f"{duration_ms} ms)\n" + "-" * 60, flush=True)
        (out.select("udi", "product_id", "type", "torque_nm", "rot_speed_rpm",
                    "tool_wear_min", F.round("failure_prob", 3).alias("probability"),
                    "prediction", "actual_failure")
         .orderBy(F.desc("probability")).show(5, truncate=False))
        # Bellekte tutulan veriyi bırak
        out.unpersist()

    query = (predictions.writeStream
             .queryName("machine_failure_predictions")
             .foreachBatch(write_batch)
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .start())
    # Akışın başladığını ekrana yaz
    log(f"streaming query started: topic={C.KAFKA_TOPIC}, trigger={TRIGGER}, "
        f"checkpoint={CHECKPOINT}")
    # Bu dosya oluşunca Docker servisi "healthy" sayar ve producer başlar
    open(READY_FILE, "w").close()
    # Program kapanmasın, akış sürekli çalışsın
    query.awaitTermination()


if __name__ == "__main__":
    main()
