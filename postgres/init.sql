-- Results store for the streaming system (runs once, on first start of PostgreSQL)

-- one row per streamed machine reading, written by Spark (consumer group A)
CREATE TABLE IF NOT EXISTS predictions (
    udi              INTEGER PRIMARY KEY,         -- unique id of the reading
    product_id       TEXT,
    type             TEXT,                        -- product quality variant L / M / H
    air_temp_k       DOUBLE PRECISION,
    process_temp_k   DOUBLE PRECISION,
    rot_speed_rpm    DOUBLE PRECISION,
    torque_nm        DOUBLE PRECISION,
    tool_wear_min    DOUBLE PRECISION,
    temp_diff_k      DOUBLE PRECISION,            -- engineered features
    power_w          DOUBLE PRECISION,
    strain_nm_min    DOUBLE PRECISION,
    failure_prob     DOUBLE PRECISION,            -- model output P(failure)
    prediction       INTEGER,                     -- 1 = failure alert
    actual_failure   INTEGER,                     -- ground truth (for live evaluation)
    failure_mode     TEXT,                        -- NONE / TWF / HDF / PWF / OSF / RNF / ...
    event_time       TIMESTAMPTZ NOT NULL,        -- time the producer sent the reading
    kafka_partition  INTEGER,
    kafka_offset     BIGINT,
    kafka_ts         TIMESTAMPTZ,
    processed_at     TIMESTAMPTZ,                 -- time Spark wrote the prediction
    batch_id         BIGINT
);
CREATE INDEX IF NOT EXISTS predictions_event_time_idx ON predictions (event_time);

-- staging table for the idempotent upsert done in foreachBatch
CREATE TABLE IF NOT EXISTS predictions_stage (LIKE predictions);

-- one row per Spark micro-batch
CREATE TABLE IF NOT EXISTS batch_metrics (
    batch_id        BIGINT PRIMARY KEY,
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    num_rows        INTEGER,
    num_alerts      INTEGER,
    duration_ms     INTEGER,
    avg_latency_ms  DOUBLE PRECISION
);

-- raw events archived by the plain Python consumer (consumer group B)
CREATE TABLE IF NOT EXISTS raw_events (
    kafka_partition INTEGER,
    kafka_offset    BIGINT,
    msg_key         TEXT,
    udi             INTEGER,
    payload         JSONB,
    kafka_ts        TIMESTAMPTZ,
    archived_at     TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (kafka_partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS raw_events_archived_idx ON raw_events (archived_at);

-- offline test-set metrics of the deployed model, written by train_model.py
CREATE TABLE IF NOT EXISTS model_metrics (
    metric     TEXT,
    value      DOUBLE PRECISION,
    text       TEXT,
    updated_at TIMESTAMPTZ
);

-- read-only user for Grafana
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana') THEN
        CREATE ROLE grafana LOGIN PASSWORD 'grafana';
    END IF;
END $$;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana;
