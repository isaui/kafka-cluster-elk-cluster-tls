-- ============================================================
-- PostgreSQL Initialization Script for Logstash Sink Database
-- ============================================================

-- Create dedicated schema for Logstash sink artifacts
CREATE SCHEMA IF NOT EXISTS logstash_sink;

-- Generic log table
CREATE TABLE IF NOT EXISTS logstash_sink.logs (
    id               BIGSERIAL PRIMARY KEY,
    kafka_topic      TEXT        NOT NULL,
    kafka_partition  INTEGER,
    kafka_offset     BIGINT,
    log_type         TEXT,
    source           TEXT,
    payload          JSONB       NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT logs_uq_kafka UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_logs_topic ON logstash_sink.logs(kafka_topic);
CREATE INDEX IF NOT EXISTS idx_logs_received_at ON logstash_sink.logs(received_at);

DO $$
BEGIN
    RAISE NOTICE 'Logstash sink schema initialized: table logstash_sink.logs';
END $$;


