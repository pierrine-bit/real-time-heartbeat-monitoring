-- postgres/init.sql
-- Runs once when the PostgreSQL container is first created.
-- NOTE: heart_rate bounds are 20–240 (physical limits) so anomalous readings
-- are stored and flagged by the application rather than rejected by the DB.

-- ── Main table ────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS customer_heartbeats (
    id               SERIAL       PRIMARY KEY,
    customer_id      VARCHAR(50)  NOT NULL,
    event_timestamp  TIMESTAMPTZ  NOT NULL,

    -- Physical human bounds; application layer flags bradycardia/tachycardia
    heart_rate       INT          NOT NULL CHECK (heart_rate BETWEEN 20 AND 240),

    activity_label   VARCHAR(50),
    is_anomaly       BOOLEAN      NOT NULL DEFAULT FALSE,
    anomaly_reason   VARCHAR(255),
    session_id       VARCHAR(36),
    sequence_num     INT,
    ingested_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    -- SCD Type-2 historical tracking fields
    valid_from       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    valid_to         TIMESTAMPTZ,
    current_flag     BOOLEAN      NOT NULL DEFAULT TRUE,

    -- Must match ON CONFLICT target in consumer INSERT
    CONSTRAINT uq_customer_ts_current UNIQUE (customer_id, event_timestamp, current_flag)
);

-- ── Indexes ───────────────────────────────────────────────────────────────────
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

-- ── Live stats view (used by Grafana stat panels) ─────────────────────────────
CREATE OR REPLACE VIEW v_heartbeat_stats_1h AS
SELECT
    COUNT(*)                                                            AS total_readings,
    COUNT(DISTINCT customer_id)                                         AS active_customers,
    ROUND(
        (100.0 * SUM(is_anomaly::int) / NULLIF(COUNT(*), 0))::numeric, 2
    )                                                                   AS anomaly_rate_pct,
    ROUND(
        (PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY heart_rate))::numeric, 1
    )                                                                   AS p95_bpm,
    ROUND(AVG(heart_rate)::numeric, 1)                                  AS avg_bpm,
    SUM(is_anomaly::int)                                                AS anomaly_count,
    MAX(event_timestamp)                                                AS latest_reading_at
FROM customer_heartbeats
WHERE event_timestamp >= NOW() - INTERVAL '1 hour'
  AND current_flag = TRUE;
