from __future__ import annotations
import json
import logging
import math
import random
import signal
import sys
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import ClassVar

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable
from config import settings

# ------------------------
# Logging configuration
# ------------------------
logging.basicConfig(
    stream=sys.stdout,
    level=getattr(logging, settings.log_level, logging.INFO),
    format="%(asctime)s %(levelname)-8s [generator] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("generator")

# ------------------------
# Domain model
# ------------------------
@dataclass
class HeartbeatReading:
    """
    Represents a single synthetic heartbeat reading for a customer.
    """
    customer_id: str
    timestamp: str
    heart_rate: float
    session_id: str
    sequence_num: int
    activity_label: str

@dataclass
class CustomerProfile:
    """
    Physiological profile for a customer, generating heartbeats with noise,
    activity cycles, and optional anomalies.
    """
    customer_id: str
    baseline_bpm: float = field(default_factory=lambda: random.uniform(60, 80))
    noise_std: float = field(default_factory=lambda: random.uniform(2, 6))
    phase_offset: float = field(default_factory=lambda: random.uniform(0, 2 * math.pi))
    cycle_period_s: float = field(default_factory=lambda: random.uniform(60, 300))
    session_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    sequence_num: int = 0

    # Mapping of BPM thresholds to activity labels
    ACTIVITY_MAP: ClassVar[list[tuple[float, str]]] = [
        (60,  "bradycardic"),
        (75,  "resting"),
        (100, "light_activity"),
        (140, "moderate_activity"),
        (180, "intense_activity"),
    ]

    def activity_label(self, bpm: float) -> str:
        """
        Determine activity label based on current heart rate.
        """
        for threshold, label in self.ACTIVITY_MAP:
            if bpm < threshold:
                return label
        return "tachycardic"

    def next_reading(self, t: float) -> HeartbeatReading:
        """
        Generate the next synthetic heartbeat reading, including
        optional anomaly injection.
        """
        # Base cycle + noise
        cycle = 20 * math.sin(2 * math.pi * t / self.cycle_period_s + self.phase_offset)
        bpm = self.baseline_bpm + cycle + random.gauss(0, self.noise_std)

        # Inject anomalies randomly
        if random.random() < settings.anomaly_probability:
            bpm = (
                random.uniform(25, settings.bpm_critical_low - 1)
                if random.random() < 0.5
                else random.uniform(settings.bpm_critical_high + 1, 220)
            )

        bpm = round(max(20.0, min(240.0, bpm)), 2)
        self.sequence_num += 1

        return HeartbeatReading(
            customer_id=self.customer_id,
            timestamp=datetime.now(timezone.utc).isoformat(),
            heart_rate=bpm,
            session_id=self.session_id,
            sequence_num=self.sequence_num,
            activity_label=self.activity_label(bpm),
        )

# ------------------------
# Kafka producer
# ------------------------
def create_producer(max_attempts: int = 12) -> KafkaProducer:
    """
    Create a Kafka producer with retries and error handling.
    """
    servers = settings.kafka_bootstrap_servers.split(",")
    for attempt in range(1, max_attempts + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=5,
                compression_type="gzip",
                linger_ms=50,
                batch_size=16_384,
            )
            log.info("Connected to Kafka at %s", settings.kafka_bootstrap_servers)
            return producer
        except NoBrokersAvailable:
            delay = min(2**attempt, 60)
            log.warning(
                "Kafka not reachable (attempt %d/%d), retrying in %ds",
                attempt, max_attempts, delay,
            )
            time.sleep(delay)

    log.error("Could not connect to Kafka after %d attempts — exiting.", max_attempts)
    sys.exit(1)

# ------------------------
# Main loop
# ------------------------
def main() -> None:
    """
    Main generator loop:
    - Initializes customer profiles
    - Sends heartbeat readings to Kafka
    - Periodically reports throughput
    - Handles graceful shutdown
    """
    shutdown = threading.Event()

    def _on_signal(sig: int, _) -> None:
        log.info("Received %s — shutting down gracefully.", signal.Signals(sig).name)
        shutdown.set()

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    # Initialize customer profiles
    profiles = [
        CustomerProfile(customer_id=f"customer_{i:03d}")
        for i in range(1, settings.num_customers + 1)
    ]

    producer = create_producer()
    sent = 0
    t_start = time.monotonic()
    t_last_report = t_start

    log.info(
        "Generating heartbeats for %d customers → topic '%s'",
        len(profiles), settings.kafka_topic,
    )

    try:
        while not shutdown.is_set():
            profile = random.choice(profiles)
            reading = profile.next_reading(time.monotonic())

            # Send reading to Kafka
            try:
                producer.send(
                    settings.kafka_topic,
                    key=reading.customer_id,
                    value=asdict(reading),
                ).add_errback(lambda exc: log.error("Delivery failure: %s", exc))
                sent += 1
            except KafkaError as exc:
                log.error("Send error: %s", exc)

            # Report throughput every 30s
            now = time.monotonic()
            if now - t_last_report >= 30:
                elapsed = now - t_start
                log.info(
                    "Throughput report: sent=%d, rate=%.2f msg/s",
                    sent, sent / elapsed,
                )
                t_last_report = now

            shutdown.wait(timeout=random.uniform(settings.min_sleep_s, settings.max_sleep_s))

    finally:
        log.info("Flushing producer (sent=%d total)…", sent)
        producer.flush(timeout=15)
        producer.close()
        log.info("Generator stopped.")

if __name__ == "__main__":
    main()