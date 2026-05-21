-- ============================================================================
-- PostgreSQL schema — Real-Time Customer Heartbeat Monitoring
-- Optimized for real-time ingestion, anomaly detection, and historical tracking
-- ============================================================================

CREATE TABLE IF NOT EXISTS customer_heartbeats (
    id               SERIAL       PRIMARY KEY,
    customer_id      VARCHAR(50)  NOT NULL,
    event_timestamp  TIMESTAMPTZ  NOT NULL,
    heart_rate       INT          NOT NULL CHECK (heart_rate BETWEEN 20 AND 240),
    activity_label   VARCHAR(50),
    is_anomaly       BOOLEAN      NOT NULL DEFAULT FALSE,
    anomaly_reason   VARCHAR(255),
    ingested_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    valid_from       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    valid_to         TIMESTAMPTZ,
    current_flag     BOOLEAN      NOT NULL DEFAULT TRUE,
    CONSTRAINT uq_customer_ts_current UNIQUE (customer_id, event_timestamp, current_flag)
);

-- Indexes
CREATE INDEX IF NOT EXISTS idx_customer_time
    ON customer_heartbeats (customer_id, event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_event_time
    ON customer_heartbeats (event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_anomaly_time
    ON customer_heartbeats (is_anomaly, event_timestamp DESC)
    WHERE is_anomaly = TRUE;

CREATE INDEX IF NOT EXISTS idx_current_flag
    ON customer_heartbeats (current_flag)
    WHERE current_flag = TRUE;

-- Comments
COMMENT ON TABLE  customer_heartbeats                IS 'Customer heart rate readings with SCD-2 tracking and anomaly flags';
COMMENT ON COLUMN customer_heartbeats.current_flag   IS 'TRUE = latest valid record';
COMMENT ON COLUMN customer_heartbeats.valid_from     IS 'Row validity start (SCD-2)';
COMMENT ON COLUMN customer_heartbeats.valid_to       IS 'Row validity end; NULL = current';
COMMENT ON COLUMN customer_heartbeats.is_anomaly     IS 'TRUE when heart_rate < bpm_critical_low or > bpm_critical_high';
COMMENT ON COLUMN customer_heartbeats.ingested_at    IS 'Timestamp when record was written by consumer';
