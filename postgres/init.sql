-- Sonuç veritabanı (yalnızca PostgreSQL ilk kez açılırken bir defa çalışır)

-- canlı tahminler: her ölçüm için bir satır, Spark yazar (tüketici grubu A)
CREATE TABLE IF NOT EXISTS predictions (  -- <<<<<< ADIM 9: VERİTABANI TABLOSU (tahminler)
    -- Ölçümün benzersiz numarası. PRIMARY KEY: aynı ölçüm ikinci kez eklenemez.
    udi              INTEGER PRIMARY KEY,
    -- Ürün kimliği ve kalite tipi (L / M / H)
    product_id       TEXT,
    type             TEXT,
    -- Sensörden gelen ham ölçümler
    air_temp_k       DOUBLE PRECISION,
    process_temp_k   DOUBLE PRECISION,
    rot_speed_rpm    DOUBLE PRECISION,
    torque_nm        DOUBLE PRECISION,
    tool_wear_min    DOUBLE PRECISION,
    -- Hesaplanan özellikler: sıcaklık farkı, güç, zorlanma
    temp_diff_k      DOUBLE PRECISION,
    power_w          DOUBLE PRECISION,
    strain_nm_min    DOUBLE PRECISION,
    -- Modelin verdiği arıza skoru (0 ile 1 arası)
    failure_prob     DOUBLE PRECISION,
    -- Tahmin: 1 = arıza alarmı
    prediction       INTEGER,
    -- Gerçek etiket: canlı recall ve precision hesabı için
    actual_failure   INTEGER,
    -- Gerçek arıza türü: NONE / TWF / HDF / PWF / OSF / RNF / UNKNOWN
    failure_mode     TEXT,
    -- Producer'ın ölçümü gönderdiği zaman
    event_time       TIMESTAMPTZ NOT NULL,
    -- Mesajın Kafka'daki yeri: bölüm, sıra numarası, zaman
    kafka_partition  INTEGER,
    kafka_offset     BIGINT,
    kafka_ts         TIMESTAMPTZ,
    -- Spark'ın ölçümü işlediği zaman (gecikme buradan hesaplanır)
    processed_at     TIMESTAMPTZ,
    -- Hangi veri grubunda işlendiği
    batch_id         BIGINT
);
-- Zamana göre sorgular hızlansın diye indeks
CREATE INDEX IF NOT EXISTS predictions_event_time_idx ON predictions (event_time);

-- geçici tablo: Spark önce buraya yazar, sonra tekrarsız olarak predictions'a aktarılır
CREATE TABLE IF NOT EXISTS predictions_stage (LIKE predictions);

-- her Spark veri grubu (micro-batch) için bir satır
CREATE TABLE IF NOT EXISTS batch_metrics (
    batch_id        BIGINT PRIMARY KEY,
    -- Grubun yazılmaya başladığı ve bittiği zaman
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    -- Gruptaki ölçüm ve alarm sayısı
    num_rows        INTEGER,
    num_alerts      INTEGER,
    -- Yazma süresi ve ortalama gecikme (milisaniye)
    duration_ms     INTEGER,
    avg_latency_ms  DOUBLE PRECISION
);

-- arşiv servisinin sakladığı ham mesajlar (tüketici grubu B)
CREATE TABLE IF NOT EXISTS raw_events (  -- <<<<<< ADIM 9: VERİTABANI TABLOSU (ham mesajlar)
    -- Mesajın Kafka'daki bölümü ve sırası
    kafka_partition INTEGER,
    kafka_offset    BIGINT,
    -- Mesaj anahtarı (ürün kimliği) ve ölçüm numarası
    msg_key         TEXT,
    udi             INTEGER,
    -- Mesajın tamamı JSON olarak
    payload         JSONB,
    -- Kafka'ya geldiği ve arşive yazıldığı zaman
    kafka_ts        TIMESTAMPTZ,
    archived_at     TIMESTAMPTZ DEFAULT now(),
    -- Aynı bölüm + offset ikinci kez eklenemez
    PRIMARY KEY (kafka_partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS raw_events_archived_idx ON raw_events (archived_at);

-- modelin offline test sonuçları, train_model.py yazar
CREATE TABLE IF NOT EXISTS model_metrics (
    -- Ölçüm adı, sayısal değeri ve metin değeri
    metric     TEXT,
    value      DOUBLE PRECISION,
    text       TEXT,
    updated_at TIMESTAMPTZ
);

-- Grafana için yalnızca okuma yetkili kullanıcı
DO $$
BEGIN
    -- Kullanıcı daha önce oluşturulmadıysa oluştur
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana') THEN
        CREATE ROLE grafana LOGIN PASSWORD 'grafana';
    END IF;
END $$;
-- Mevcut ve ileride eklenecek tablolarda yalnızca SELECT izni ver
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana;
