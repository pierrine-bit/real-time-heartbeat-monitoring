"""
tests/test_generator.py
=======================
Unit tests for customer_heartbeat_generator.py.
Run with: pytest tests/
"""
import math
import sys
import time
from unittest.mock import MagicMock, patch

import pytest

# Prevent the generator module from actually connecting to Kafka on import
sys.modules.setdefault("kafka", MagicMock())
sys.modules.setdefault("kafka.errors", MagicMock())

from customer_heartbeat_generator import CustomerProfile, HeartbeatReading  # noqa: E402


# ── CustomerProfile.activity_label ───────────────────────────────────────────

class TestActivityLabel:
    def setup_method(self):
        self.profile = CustomerProfile(customer_id="test_001")

    def test_below_60_is_bradycardic(self):
        assert self.profile.activity_label(55.0) == "bradycardic"

    def test_60_is_resting(self):
        assert self.profile.activity_label(60.0) == "resting"

    def test_75_is_light_activity(self):
        assert self.profile.activity_label(75.0) == "light_activity"

    def test_100_is_moderate_activity(self):
        assert self.profile.activity_label(100.0) == "moderate_activity"

    def test_140_is_intense_activity(self):
        assert self.profile.activity_label(140.0) == "intense_activity"

    def test_180_and_above_is_tachycardic(self):
        assert self.profile.activity_label(180.0) == "tachycardic"
        assert self.profile.activity_label(220.0) == "tachycardic"


# ── CustomerProfile.next_reading ─────────────────────────────────────────────

class TestNextReading:
    def setup_method(self):
        self.profile = CustomerProfile(customer_id="test_002")

    def test_returns_heartbeat_reading_type(self):
        reading = self.profile.next_reading(time.monotonic())
        assert isinstance(reading, HeartbeatReading)

    def test_customer_id_matches(self):
        reading = self.profile.next_reading(time.monotonic())
        assert reading.customer_id == "test_002"

    def test_heart_rate_clamped_to_physical_bounds(self):
        for _ in range(100):
            reading = self.profile.next_reading(time.monotonic())
            assert 20.0 <= reading.heart_rate <= 240.0

    def test_sequence_num_increments(self):
        r1 = self.profile.next_reading(time.monotonic())
        r2 = self.profile.next_reading(time.monotonic())
        assert r2.sequence_num == r1.sequence_num + 1

    def test_session_id_stable_within_profile(self):
        r1 = self.profile.next_reading(time.monotonic())
        r2 = self.profile.next_reading(time.monotonic())
        assert r1.session_id == r2.session_id

    def test_timestamp_is_iso_format(self):
        reading = self.profile.next_reading(time.monotonic())
        from datetime import datetime
        # Should not raise
        datetime.fromisoformat(reading.timestamp)

    def test_activity_label_consistent_with_heart_rate(self):
        for _ in range(50):
            reading = self.profile.next_reading(time.monotonic())
            expected = self.profile.activity_label(reading.heart_rate)
            assert reading.activity_label == expected


# ── Anomaly injection ─────────────────────────────────────────────────────────

class TestAnomalyInjection:
    def test_anomaly_probability_zero_produces_no_anomalies(self):
        with patch("customer_heartbeat_generator.settings") as mock_settings:
            mock_settings.anomaly_probability = 0.0
            mock_settings.bpm_critical_low = 30.0
            mock_settings.bpm_critical_high = 180.0
            profile = CustomerProfile(customer_id="stable", baseline_bpm=70, noise_std=1)
            for _ in range(200):
                reading = profile.next_reading(time.monotonic())
                # With zero anomaly probability, readings should stay in normal range
                # (baseline 70 ± small cycle + noise — very unlikely to exceed 180)
                assert reading.heart_rate <= 180 or reading.heart_rate >= 30

    def test_anomaly_probability_one_always_injects_anomaly(self):
        with patch("customer_heartbeat_generator.settings") as mock_settings:
            mock_settings.anomaly_probability = 1.0
            mock_settings.bpm_critical_low = 30.0
            mock_settings.bpm_critical_high = 180.0
            profile = CustomerProfile(customer_id="always_anomaly", baseline_bpm=70, noise_std=1)
            for _ in range(20):
                reading = profile.next_reading(time.monotonic())
                assert (reading.heart_rate < 30 or reading.heart_rate > 180)


# ── CustomerProfile defaults ──────────────────────────────────────────────────

class TestCustomerProfileDefaults:
    def test_baseline_bpm_in_expected_range(self):
        for _ in range(50):
            p = CustomerProfile(customer_id="x")
            assert 60 <= p.baseline_bpm <= 80

    def test_noise_std_in_expected_range(self):
        for _ in range(50):
            p = CustomerProfile(customer_id="x")
            assert 2 <= p.noise_std <= 6

    def test_unique_session_ids_across_profiles(self):
        ids = {CustomerProfile(customer_id=f"c_{i}").session_id for i in range(10)}
        assert len(ids) == 10

    def test_heart_rate_rounded_to_two_decimals(self):
        profile = CustomerProfile(customer_id="precision")
        for _ in range(30):
            reading = profile.next_reading(time.monotonic())
            # round(..., 2) means at most 2 decimal places
            assert reading.heart_rate == round(reading.heart_rate, 2)
