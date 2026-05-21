"""
tests/test_consumer.py
======================
Unit tests for heartbeat_consumer.py — validation, anomaly detection, and DB flush.
External services (Kafka, PostgreSQL) are mocked so tests run without infrastructure.

Run with: pytest tests/
"""
import sys
from datetime import datetime, timezone
from unittest.mock import MagicMock, call, patch

import pytest

# ── Isolate external dependencies before import ──────────────────────────────
sys.modules.setdefault("kafka", MagicMock())
sys.modules.setdefault("kafka.errors", MagicMock())
psycopg2_mock = MagicMock()
sys.modules["psycopg2"] = psycopg2_mock
sys.modules["psycopg2.extras"] = psycopg2_mock.extras

from heartbeat_consumer import _flush, _validate  # noqa: E402


# ── Helpers ───────────────────────────────────────────────────────────────────
def _make_raw(
    heart_rate: float = 72.0,
    customer_id: str = "customer_001",
    timestamp: str | None = None,
    activity_label: str = "resting",
) -> dict:
    ts = timestamp or datetime.now(timezone.utc).isoformat()
    return {
        "customer_id": customer_id,
        "timestamp": ts,
        "heart_rate": heart_rate,
        "activity_label": activity_label,
        "session_id": "abc-123",
        "sequence_num": 1,
    }


# ── _validate: happy path ─────────────────────────────────────────────────────

class TestValidateHappyPath:
    def test_normal_reading_not_anomaly(self):
        result = _validate(_make_raw(heart_rate=72.0))
        assert result is not None
        assert result["is_anomaly"] is False
        assert result["anomaly_reason"] is None

    def test_fields_populated_correctly(self):
        ts = "2026-05-20T10:00:00+00:00"
        result = _validate(_make_raw(heart_rate=80.0, customer_id="c_007", timestamp=ts))
        assert result["customer_id"] == "c_007"
        assert result["heart_rate"] == 80       # rounded to int
        assert isinstance(result["event_timestamp"], datetime)

    def test_heart_rate_stored_as_int(self):
        result = _validate(_make_raw(heart_rate=75.9))
        assert isinstance(result["heart_rate"], int)
        assert result["heart_rate"] == 76

    def test_activity_label_preserved(self):
        result = _validate(_make_raw(heart_rate=65.0, activity_label="light_activity"))
        assert result["activity_label"] == "light_activity"


# ── _validate: anomaly detection ─────────────────────────────────────────────

class TestValidateAnomalies:
    def test_bradycardia_flagged(self):
        with patch("heartbeat_consumer.settings") as s:
            s.bpm_critical_low = 30.0
            s.bpm_critical_high = 180.0
            result = _validate(_make_raw(heart_rate=25.0))
        assert result["is_anomaly"] is True
        assert "Bradycardia" in result["anomaly_reason"]

    def test_tachycardia_flagged(self):
        with patch("heartbeat_consumer.settings") as s:
            s.bpm_critical_low = 30.0
            s.bpm_critical_high = 180.0
            result = _validate(_make_raw(heart_rate=200.0))
        assert result["is_anomaly"] is True
        assert "Tachycardia" in result["anomaly_reason"]

    def test_boundary_values_not_flagged(self):
        with patch("heartbeat_consumer.settings") as s:
            s.bpm_critical_low = 30.0
            s.bpm_critical_high = 180.0
            low = _validate(_make_raw(heart_rate=30.0))
            high = _validate(_make_raw(heart_rate=180.0))
        assert low["is_anomaly"] is False
        assert high["is_anomaly"] is False

    def test_just_outside_boundary_flagged(self):
        with patch("heartbeat_consumer.settings") as s:
            s.bpm_critical_low = 30.0
            s.bpm_critical_high = 180.0
            low = _validate(_make_raw(heart_rate=29.9))
            high = _validate(_make_raw(heart_rate=180.1))
        assert low["is_anomaly"] is True
        assert high["is_anomaly"] is True


# ── _validate: malformed input ────────────────────────────────────────────────

class TestValidateMalformed:
    def test_missing_heart_rate_returns_none(self):
        raw = _make_raw()
        del raw["heart_rate"]
        assert _validate(raw) is None

    def test_missing_customer_id_returns_none(self):
        raw = _make_raw()
        del raw["customer_id"]
        assert _validate(raw) is None

    def test_missing_timestamp_returns_none(self):
        raw = _make_raw()
        del raw["timestamp"]
        assert _validate(raw) is None

    def test_invalid_timestamp_format_returns_none(self):
        result = _validate(_make_raw(timestamp="not-a-date"))
        assert result is None

    def test_non_numeric_heart_rate_returns_none(self):
        raw = _make_raw()
        raw["heart_rate"] = "fast"
        assert _validate(raw) is None

    def test_empty_dict_returns_none(self):
        assert _validate({}) is None


# ── _flush ────────────────────────────────────────────────────────────────────

class TestFlush:
    def _make_record(self, customer_id: str = "c_001", hr: int = 72) -> dict:
        return {
            "customer_id": customer_id,
            "event_timestamp": datetime.now(timezone.utc),
            "heart_rate": hr,
            "activity_label": "resting",
            "is_anomaly": False,
            "anomaly_reason": None,
        }

    def _mock_conn(self) -> MagicMock:
        conn = MagicMock()
        conn.closed = False
        cursor = MagicMock()
        conn.cursor.return_value = cursor
        return conn

    def test_empty_batch_returns_connection_unchanged(self):
        conn = self._mock_conn()
        result = _flush([], conn)
        assert result is conn
        conn.cursor.assert_not_called()

    def test_commit_called_on_success(self):
        conn = self._mock_conn()
        with patch("heartbeat_consumer._ensure_connection", return_value=conn):
            _flush([self._make_record()], conn)
        conn.commit.assert_called_once()

    def test_rollback_called_on_db_error(self):
        import psycopg2 as real_psycopg2
        conn = self._mock_conn()
        conn.cursor.return_value.execute.side_effect = Exception("DB error")
        with patch("heartbeat_consumer._ensure_connection", return_value=conn), \
             patch("heartbeat_consumer._connect_db", return_value=conn), \
             patch("heartbeat_consumer.psycopg2.Error", Exception):
            _flush([self._make_record()], conn)
        conn.rollback.assert_called()

    def test_update_executed_for_each_record(self):
        conn = self._mock_conn()
        records = [self._make_record("c_001"), self._make_record("c_002")]
        with patch("heartbeat_consumer._ensure_connection", return_value=conn):
            _flush(records, conn)
        # One UPDATE per record
        assert conn.cursor.return_value.execute.call_count == len(records)

    def test_execute_values_called_once(self):
        conn = self._mock_conn()
        records = [self._make_record(), self._make_record()]
        with patch("heartbeat_consumer._ensure_connection", return_value=conn), \
             patch("heartbeat_consumer.psycopg2.extras.execute_values") as mock_ev:
            _flush(records, conn)
        mock_ev.assert_called_once()
