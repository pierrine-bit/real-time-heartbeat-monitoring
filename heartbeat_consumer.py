from __future__ import annotations
import json, logging, signal, sys, threading, time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any
import psycopg2, psycopg2.extras
from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable
from config import settings

# ------------------------
# Logging configuration
# ------------------------
logging.basicConfig(
    stream=sys.stdout,
    level=getattr(logging, settings.log_level, logging.INFO),
    format="%(asctime)s %(levelname)-8s [consumer] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("consumer")

# ------------------------
# Batch & DB settings
# ------------------------
BATCH_SIZE = 50          
BATCH_TIMEOUT_S = 5.0    
DB_MAX_ATTEMPTS = 10     

# ------------------------
# Health HTTP server
# ------------------------
class _HealthHandler(BaseHTTPRequestHandler):
    """
    Minimal HTTP server for Docker healthcheck.
    Returns 200 OK at /health.
    """

    def do_GET(self):
        if self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, *_) -> None:
        # Suppress default logging
        pass

def _start_health_server() -> None:
    """
    Start health HTTP endpoint on configured port.
    Runs in a daemon thread.
    """
    try:
        server = HTTPServer(("0.0.0.0", settings.health_port), _HealthHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        log.info("Health endpoint listening on :%d/health", settings.health_port)
    except OSError as exc:
        log.warning("Health server bind failed: %s", exc)

# ------------------------
# Database connection
# ------------------------
def _connect_db(max_attempts: int = DB_MAX_ATTEMPTS) -> psycopg2.extensions.connection:
    """
    Connect to PostgreSQL using exponential backoff.
    Returns a live connection or exits if unable.
    """
    for attempt in range(1, max_attempts + 1):
        try:
            conn = psycopg2.connect(settings.postgres_dsn)
            conn.autocommit = False
            log.info("Connected to PostgreSQL (attempt %d)", attempt)
            return conn
        except psycopg2.OperationalError as exc:
            delay = min(2 ** attempt, 60)
            log.warning("DB not reachable (attempt %d/%d): %s — retry in %ds",
                        attempt, max_attempts, exc, delay)
            time.sleep(delay)
    log.error("Could not connect to PostgreSQL — exiting")
    sys.exit(1)

def _ensure_connection(conn: psycopg2.extensions.connection | None) -> psycopg2.extensions.connection:
    """
    Return an active DB connection.
    Reconnect if the connection is closed or lost.
    """
    if conn is None or conn.closed:
        return _connect_db()
    try:
        conn.cursor().execute("SELECT 1")
        return conn
    except psycopg2.Error:
        try: conn.close()
        except Exception: pass
        return _connect_db()

# ------------------------
# Batch flush to DB
# ------------------------
def _flush(records: list[dict[str, Any]], conn: psycopg2.extensions.connection) -> psycopg2.extensions.connection:
    """
    Persist a batch to PostgreSQL using SCD-2 style upsert.
    - Expires existing current records for the same customer_id & timestamp
    - Inserts new records; skips duplicates (idempotent)
    """
    if not records:
        return conn

    conn = _ensure_connection(conn)
    cur = conn.cursor()
    now = datetime.now(timezone.utc)

    try:
        # Expire previous current rows
        for r in records:
            cur.execute(
                "UPDATE customer_heartbeats SET current_flag=FALSE, valid_to=%s "
                "WHERE customer_id=%s AND event_timestamp=%s AND current_flag=TRUE",
                (now, r["customer_id"], r["event_timestamp"])
            )

        # Insert new rows
        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO customer_heartbeats "
            "(customer_id, event_timestamp, heart_rate, activity_label, is_anomaly, anomaly_reason, valid_from, current_flag) "
            "VALUES %s ON CONFLICT (customer_id, event_timestamp, current_flag) DO NOTHING",
            [(r["customer_id"], r["event_timestamp"], r["heart_rate"], r.get("activity_label"),
              r["is_anomaly"], r.get("anomaly_reason"), now, True) for r in records]
        )
        conn.commit()
        log.info("Flushed %d records to PostgreSQL.", len(records))
    except psycopg2.Error as exc:
        log.error("DB write failed: %s — rolling back", exc)
        try: conn.rollback()
        except Exception: pass
        conn = _connect_db()
    finally:
        cur.close()
    return conn

# ------------------------
# Validation & anomaly detection
# ------------------------
def _validate(raw: dict[str, Any]) -> dict[str, Any] | None:
    """
    Validate raw Kafka message.
    Returns enriched record or None if malformed.
    Flags anomalies but keeps them for processing.
    """
    try:
        heart_rate = float(raw["heart_rate"])
        customer_id = str(raw["customer_id"])
        event_timestamp = datetime.fromisoformat(raw["timestamp"])
    except (KeyError, ValueError, TypeError) as exc:
        log.warning("Malformed record dropped (%s): %s", exc, raw)
        return None

    is_anomaly = not (settings.bpm_critical_low <= heart_rate <= settings.bpm_critical_high)
    anomaly_reason: str | None = None
    if heart_rate < settings.bpm_critical_low:
        anomaly_reason = f"Bradycardia: {heart_rate:.1f} bpm < {settings.bpm_critical_low}"
        log.warning("ANOMALY customer=%s heart_rate=%.1f — %s", customer_id, heart_rate, anomaly_reason)
    elif heart_rate > settings.bpm_critical_high:
        anomaly_reason = f"Tachycardia: {heart_rate:.1f} bpm > {settings.bpm_critical_high}"
        log.warning("ANOMALY customer=%s heart_rate=%.1f — %s", customer_id, heart_rate, anomaly_reason)

    return {
        "customer_id": customer_id,
        "event_timestamp": event_timestamp,
        "heart_rate": round(heart_rate),
        "activity_label": raw.get("activity_label"),
        "is_anomaly": is_anomaly,
        "anomaly_reason": anomaly_reason,
    }

# ------------------------
# Kafka consumer
# ------------------------
def _create_consumer(max_attempts: int = 12) -> KafkaConsumer:
    """
    Create and subscribe Kafka consumer.
    Retries connection if brokers are unavailable.
    """
    servers = settings.kafka_bootstrap_servers.split(",")
    for attempt in range(1, max_attempts + 1):
        try:
            consumer = KafkaConsumer(
                settings.kafka_topic,
                bootstrap_servers=servers,
                group_id=settings.kafka_group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                consumer_timeout_ms=1_000,
            )
            log.info("Subscribed to Kafka topic '%s' at %s", settings.kafka_topic, settings.kafka_bootstrap_servers)
            return consumer
        except NoBrokersAvailable:
            delay = min(2 ** attempt, 60)
            log.warning("Kafka not reachable (attempt %d/%d), retrying in %ds", attempt, max_attempts, delay)
            time.sleep(delay)
    log.error("Could not connect to Kafka — exiting")
    sys.exit(1)

# ------------------------
# Main consumer loop
# ------------------------
def main() -> None:
    """
    Main execution loop:
    - Starts health endpoint
    - Initializes Kafka consumer & DB connection
    - Validates messages, detects anomalies
    - Batch upserts to PostgreSQL
    """
    _start_health_server()
    shutdown = threading.Event()

    def _on_signal(sig: int, _) -> None:
        log.info("Received %s — shutting down", signal.Signals(sig).name)
        shutdown.set()

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    consumer = _create_consumer()
    conn: psycopg2.extensions.connection | None = _connect_db()

    batch: list[dict[str, Any]] = []
    t_last_flush = time.monotonic()
    t_last_throughput_log = time.monotonic()
    processed = anomalies = 0
    throughput_window = 0
    THROUGHPUT_LOG_INTERVAL_S = 60.0

    log.info("Consumer started — BATCH_SIZE=%d BATCH_TIMEOUT_S=%.1fs", BATCH_SIZE, BATCH_TIMEOUT_S)

    try:
        while not shutdown.is_set():
            for message in consumer:
                if shutdown.is_set(): break
                record = _validate(message.value)
                if record is None: continue

                batch.append(record)
                processed += 1
                throughput_window += 1
                if record["is_anomaly"]: anomalies += 1

                age = time.monotonic() - t_last_flush
                if len(batch) >= BATCH_SIZE or age >= BATCH_TIMEOUT_S:
                    conn = _flush(batch, conn)
                    batch.clear()
                    t_last_flush = time.monotonic()

            if batch and (time.monotonic() - t_last_flush) >= BATCH_TIMEOUT_S:
                conn = _flush(batch, conn)
                batch.clear()
                t_last_flush = time.monotonic()

            elapsed = time.monotonic() - t_last_throughput_log
            if elapsed >= THROUGHPUT_LOG_INTERVAL_S:
                rate = throughput_window / elapsed
                anomaly_pct = (anomalies / processed * 100) if processed else 0.0
                log.info("Throughput: %.2f msg/s | total=%d anomalies=%d (%.1f%%)",
                         rate, processed, anomalies, anomaly_pct)
                throughput_window = 0
                t_last_throughput_log = time.monotonic()
    except KafkaError as exc:
        log.error("Kafka error: %s", exc)
    finally:
        if batch:
            log.info("Flushing %d remaining records before exit.", len(batch))
            _flush(batch, conn)
        consumer.close()
        if conn and not conn.closed: conn.close()
        log.info("Consumer stopped. processed=%d anomalies=%d", processed, anomalies)

if __name__ == "__main__":
    main()