"""Tests for the transaction consumer and fraud detection."""

import pytest
from datetime import datetime, timezone, timedelta
from consumer.transaction_consumer import FraudDetector, process_event
from config.settings import FRAUD_AMOUNT_THRESHOLD, FRAUD_FREQUENCY_SECONDS


@pytest.fixture
def fraud_detector():
    """Fixture providing a fresh FraudDetector instance."""
    return FraudDetector()


@pytest.fixture
def normal_transaction():
    """Fixture providing a normal transaction event."""
    return {
        "event_id": "evt-001",
        "user_id": "user_0001",
        "amount": 50.00,  # Below fraud threshold
        "merchant": "Starbucks",
        "category": "Food & Drink",
        "city": "New York",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }


@pytest.fixture
def high_value_transaction():
    """Fixture providing a high-value transaction."""
    return {
        "event_id": "evt-002",
        "user_id": "user_0002",
        "amount": 10000.00,  # Well above fraud threshold
        "merchant": "Jewelry Store",
        "category": "Shopping",
        "city": "New York",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }


def test_fraud_detector_normal_transaction_not_flagged(fraud_detector, normal_transaction):
    """Normal low-value transactions should not be flagged as fraud."""
    is_fraud, reason = fraud_detector.check(normal_transaction)
    assert not is_fraud, f"Normal transaction wrongly flagged as fraud: {reason}"


def test_fraud_detector_high_value_flagged(fraud_detector, high_value_transaction):
    """Transactions above fraud threshold should be flagged."""
    is_fraud, reason = fraud_detector.check(high_value_transaction)
    assert is_fraud, f"High-value transaction should be flagged: {high_value_transaction['amount']}"
    assert "amount" in reason.lower() or "high" in reason.lower()


def test_fraud_detector_velocity_detection(fraud_detector):
    """Three or more transactions within 30 seconds should be flagged."""
    user_id = "user_0003"
    now = datetime.now(timezone.utc)
    
    # First transaction: not fraud (first in window)
    txn1 = {
        "event_id": "evt-101",
        "user_id": user_id,
        "amount": 100.00,
        "timestamp": now.isoformat()
    }
    is_fraud1, _ = fraud_detector.check(txn1)
    assert not is_fraud1, "First transaction should not be flagged"
    
    # Second transaction: not fraud (only 2 total)
    txn2 = {
        "event_id": "evt-102",
        "user_id": user_id,
        "amount": 100.00,
        "timestamp": (now + timedelta(seconds=10)).isoformat()
    }
    is_fraud2, _ = fraud_detector.check(txn2)
    assert not is_fraud2, "Second transaction should not be flagged"
    
    # Third transaction: should be flagged (3+ within 30s window)
    txn3 = {
        "event_id": "evt-103",
        "user_id": user_id,
        "amount": 100.00,
        "timestamp": (now + timedelta(seconds=20)).isoformat()
    }
    is_fraud3, reason3 = fraud_detector.check(txn3)
    assert is_fraud3, f"Third transaction should trigger velocity flag: {reason3}"
    assert "velocity" in reason3.lower() or "3" in reason3


def test_fraud_detector_velocity_window_expires(fraud_detector):
    """Transactions outside the 30-second window should not count."""
    user_id = "user_0004"
    now = datetime.now(timezone.utc)
    
    # Transaction 1: old, outside window
    txn1 = {
        "event_id": "evt-201",
        "user_id": user_id,
        "amount": 100.00,
        "timestamp": (now - timedelta(seconds=40)).isoformat()
    }
    fraud_detector.check(txn1)
    
    # Transaction 2: recent
    txn2 = {
        "event_id": "evt-202",
        "user_id": user_id,
        "amount": 100.00,
        "timestamp": (now - timedelta(seconds=10)).isoformat()
    }
    fraud_detector.check(txn2)
    
    # Transaction 3: recent
    txn3 = {
        "event_id": "evt-203",
        "user_id": user_id,
        "amount": 100.00,
        "timestamp": now.isoformat()
    }
    is_fraud3, reason3 = fraud_detector.check(txn3)
    # Only 2 in window (txn2, txn3), so should not be flagged
    assert not is_fraud3, f"Should not flag when old transaction outside window: {reason3}"


def test_process_event_includes_fraud_fields(normal_transaction):
    """Processed event must include is_fraud and fraud_reason fields."""
    fraud_detector = FraudDetector()
    processed = process_event(normal_transaction, fraud_detector)
    assert "is_fraud" in processed, "Missing is_fraud field"
    assert "fraud_reason" in processed, "Missing fraud_reason field"
    assert isinstance(processed["is_fraud"], bool), "is_fraud must be boolean"
    assert processed["fraud_reason"] is None or isinstance(processed["fraud_reason"], str), "fraud_reason must be string or None"


def test_process_event_preserves_original_fields(normal_transaction):
    """Processed event must preserve core transaction fields."""
    fraud_detector = FraudDetector()
    processed = process_event(normal_transaction, fraud_detector)
    required_fields = ["event_id", "user_id", "amount", "merchant", "category", "city", "event_timestamp", "is_fraud", "fraud_reason"]
    for field in required_fields:
        assert field in processed, f"Field '{field}' missing from processed event"


def test_process_event_normal_transaction_not_fraud(normal_transaction):
    """Normal transaction after processing should have is_fraud=False."""
    fraud_detector = FraudDetector()
    processed = process_event(normal_transaction, fraud_detector)
    assert processed["is_fraud"] is False
    assert processed["fraud_reason"] is None


def test_process_event_high_value_is_fraud(high_value_transaction):
    """High-value transaction should be marked as fraud."""
    fraud_detector = FraudDetector()
    processed = process_event(high_value_transaction, fraud_detector)
    assert processed["is_fraud"] is True
    assert processed["fraud_reason"] is not None
    assert "high" in processed["fraud_reason"].lower() or "amount" in processed["fraud_reason"].lower()


def test_fraud_detector_different_users_independent(fraud_detector):
    """Fraud velocity for one user should not affect another user."""
    now = datetime.now(timezone.utc)
    
    # User 1: 2 transactions
    for i in range(2):
        txn = {
            "event_id": f"evt-301-{i}",
            "user_id": "user_0005",
            "amount": 100.00,
            "timestamp": (now + timedelta(seconds=i*5)).isoformat()
        }
        fraud_detector.check(txn)
    
    # User 2: 3 transactions (should be flagged)
    for i in range(3):
        txn = {
            "event_id": f"evt-302-{i}",
            "user_id": "user_0006",
            "amount": 100.00,
            "timestamp": (now + timedelta(seconds=i*5)).isoformat()
        }
        is_fraud, _ = fraud_detector.check(txn)
        if i == 2:
            assert is_fraud, f"User 0006's 3rd transaction should be flagged"
