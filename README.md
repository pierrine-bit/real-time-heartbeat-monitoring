# Real-Time Heartbeat Monitoring

## Project Overview

This project is a real-time data engineering pipeline that simulates, streams, processes, stores, and visualizes customer heart rate data.

The system demonstrates core concepts including:

* Real-time data simulation
* Apache Kafka streaming
* Stream processing with consumers
* PostgreSQL time-series storage with SCD Type-2 historical tracking
* Data validation and anomaly detection
* Real-time dashboard visualization using Grafana

---

# System Architecture

```
┌──────────────────────────────┐
│  Data Generator              │
└──────────────┬───────────────┘
               ▼
┌──────────────────────────────┐
│  Apache Kafka                │
└──────────────┬───────────────┘
               ▼
┌──────────────────────────────┐
│  Heartbeat Consumer          │
└──────────────┬───────────────┘
               ▼
┌──────────────────────────────┐
│  PostgreSQL 16               │
└──────────────┬───────────────┘
               ▼
┌──────────────────────────────┐
│  Grafana Dashboard           │
└──────────────────────────────┘
```

---

# Technology Stack

* **Python 3.12**
* **Apache Kafka + Zookeeper** (Confluent 7.6)
* **PostgreSQL 16**
* **Docker & Docker Compose**
* **Grafana OSS 10.4**
* **psycopg2-binary · pydantic-settings · kafka-python-ng**
* **pytest**

---

# Project Structure

```
Real-Time-Heartbeat-Monitoring/
├── customer_heartbeat_generator.py
├── heartbeat_consumer.py
├── config.py
├── schema.sql
├── docker-compose.yml
├── .env
├── postgres/
│   └── init.sql
├── grafana/
│   ├── dashboards/
│   │   └── heartbeat_monitor.json
│   └── provisioning/
│       ├── datasources/postgres.yml
│       ├── dashboards/dashboard.yml
│       └── alerting/anomaly_alert.yml
└── tests/
    ├── test_generator.py
    └── test_consumer.py
```

---

# Setup Instructions

## 1. Start Infrastructure

```bash
docker compose up -d
```

Verify all containers are healthy:

```bash
docker compose ps
```

---

## 2. Create Virtual Environment & Install Dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install kafka-python-ng psycopg2-binary pydantic-settings
```

---

## 3. Run Data Producer

```bash
python3 customer_heartbeat_generator.py
```

The producer:

* Generates synthetic heart rate readings per customer
* Applies per-customer baseline BPM, noise, and activity cycles
* Injects random anomaly spikes at a configurable probability
* Publishes JSON messages to the Kafka topic continuously

---

## 4. Run Kafka Consumer

```bash
python3 heartbeat_consumer.py
```

The consumer:

* Reads messages from the Kafka topic
* Validates schema and data types
* Detects bradycardia and tachycardia anomalies
* Batch-upserts records into PostgreSQL using SCD Type-2

---

## 5. Open Grafana Dashboard

```
http://localhost:3000
```

Login: `admin / admin123s` → **Dashboards → Heartbeat → Heartbeat Monitor**

---

# Database Schema

Schema file: `schema.sql` · Initialisation: `postgres/init.sql`

The schema is created automatically when the PostgreSQL container starts for the first time.

## Table Definition

```sql
CREATE TABLE customer_heartbeats (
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
```

## Main Columns

| Column | Type | Description |
|---|---|---|
| `customer_id` | VARCHAR(50) | Unique customer identifier |
| `event_timestamp` | TIMESTAMPTZ | UTC timestamp of the heart rate event |
| `heart_rate` | INT | Heart rate in BPM — physical range enforced by CHECK constraint |
| `activity_label` | VARCHAR(50) | Derived activity level: `resting`, `light_activity`, `moderate_activity`, `intense_activity` |
| `is_anomaly` | BOOLEAN | `TRUE` when BPM falls outside the configured clinical threshold |
| `anomaly_reason` | VARCHAR(255) | Human-readable description, e.g. `Bradycardia: 28 bpm < 30.0` |
| `valid_from` / `valid_to` | TIMESTAMPTZ | SCD-2 validity window — `valid_to` is NULL on the current record |
| `current_flag` | BOOLEAN | `TRUE` on the latest version of each event |

## Design Considerations

* `CHECK (heart_rate BETWEEN 20 AND 240)` stores anomalous readings rather than rejecting them — flagging is the application's responsibility
* SCD Type-2 fields enable full historical auditing and idempotent reprocessing
* `TIMESTAMPTZ` ensures timezone-aware timestamps for distributed environments
* Partial indexes on `is_anomaly` and `current_flag` optimise Grafana query performance

---

# Screenshots

## Docker Containers Running

![Docker Running](screenshots/docker_running.png)

All services (Zookeeper, Kafka, PostgreSQL, Grafana) running successfully via Docker Compose.

---

## Kafka Producer Output

![Producer Output](screenshots/producer_output.png)

The producer continuously generates and publishes synthetic heart rate events to the Kafka topic.

---

## Kafka Consumer Output

![Consumer Output](screenshots/consumer_output.png)

The consumer processes streaming messages, flags anomalies, and batch-upserts validated records into PostgreSQL.

---

## Dashboard Overview

![Dashboard Overview](screenshots/dashboard_overview.png)


---

# Dashboard Overview

The Grafana dashboard is fully provisioned automatically — no manual setup is needed after the containers start. It auto-refreshes every 5 seconds and provides:

| Panel | Type | Description |
|---|---|---|
| Total Readings (1h) | Stat | Total records ingested in the last hour |
| Active Customers (1h) | Stat | Distinct customers sending data |
| Anomaly Rate % | Stat | Percentage of bradycardia / tachycardia readings |
| P95 BPM (1h) | Stat | 95th-percentile heart rate |
| Avg BPM (1h) | Stat | Mean heart rate across all customers |
| Total Anomalies (1h) | Stat | Raw anomaly count |
| Ingestion Throughput | Time series | Readings per minute — pipeline health indicator |
| Heart Rate per Customer | Time series | Per-customer BPM over the last 30 minutes |
| Activity Breakdown | Donut chart | Distribution across activity labels |
| Anomaly Rate Over Time | Time series | Minute-by-minute anomaly rate percentage |
| BPM Distribution | Bar chart | Frequency histogram of heart rate ranges |
| Anomalies by Customer | Bar chart | Anomaly count ranked by customer |
| Recent Anomalies | Table | Latest flagged readings with colour-coded BPM cells |

An alert rule fires automatically when the anomaly rate exceeds **5%** for one consecutive minute.

---

# Running Tests

Unit tests cover the generator and consumer independently — no running infrastructure required.

```bash
source .venv/bin/activate
pytest tests/ -v
```

Expected output:

```
tests/test_generator.py    xx passed
tests/test_consumer.py     xx passed
──────────────────────────────────────
xx passed
```

---

# Conclusion

This project implements a real-time heartbeat monitoring pipeline from data simulation through to live visualization. It demonstrates modern data engineering architecture streaming ingestion, anomaly detection, SCD Type-2 historical tracking, and operational dashboarding using patterns applicable to production IoT and health-monitoring systems.
