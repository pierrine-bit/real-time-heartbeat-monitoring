"""
config.py
=========
Centralized configuration loaded from environment variables.
"""

from __future__ import annotations
from pathlib import Path
from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_ROOT = Path(__file__).parent

class Settings(BaseSettings):
    """
    Application-wide settings for Kafka, PostgreSQL, generator behavior,
    anomaly thresholds, logging, and Grafana integration.
    """
    model_config = SettingsConfigDict(
        env_file=str(_ROOT / ".env"),
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ------------------------
    # PostgreSQL
    # ------------------------
    postgres_url: str = (
        "postgresql+psycopg2://heartbeat_user:heartbeat_pass"
        "@localhost:5432/heartbeat_db"
    )
    postgres_dsn: str = (
        "host=localhost port=5432 dbname=heartbeat_db"
        " user=heartbeat_user password=heartbeat_pass"
    )

    # ------------------------
    # Kafka
    # ------------------------
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "customer-heartbeat"
    kafka_group_id: str = "heartbeat-consumer-group"

    # ------------------------
    # Generator settings
    # ------------------------
    num_customers: int = 10
    min_sleep_s: float = 0.5
    max_sleep_s: float = 3.0
    anomaly_probability: float = 0.03

    # ------------------------
    # Anomaly thresholds
    # ------------------------
    bpm_critical_low: float = 30.0
    bpm_critical_high: float = 180.0

    # ------------------------
    # Observability
    # ------------------------
    log_level: str = "INFO"
    health_port: int = 8080      # HTTP health server for consumer

    # ------------------------
    # Grafana
    # ------------------------
    grafana_user: str = "admin"
    grafana_password: str = "admin"

    # ------------------------
    # Validators
    # ------------------------
    @field_validator("num_customers")
    @classmethod
    def _positive_customers(cls, v: int) -> int:
        """Ensure at least one customer is simulated."""
        if v < 1:
            raise ValueError("num_customers must be >= 1")
        return v

    @field_validator("anomaly_probability")
    @classmethod
    def _valid_probability(cls, v: float) -> float:
        """Ensure probability is between 0.0 and 1.0"""
        if not 0.0 <= v <= 1.0:
            raise ValueError("anomaly_probability must be between 0.0 and 1.0")
        return v

    @field_validator("log_level")
    @classmethod
    def _valid_log_level(cls, v: str) -> str:
        """Ensure log level is a recognized standard level."""
        valid = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        upper = v.upper()
        if upper not in valid:
            raise ValueError(f"log_level must be one of {valid}")
        return upper

# Singleton instance for app-wide access
settings = Settings()