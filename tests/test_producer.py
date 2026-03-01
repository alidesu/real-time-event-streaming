"""Tests for the transaction producer."""

import pytest
from producer.transaction_producer import generate_transaction


@pytest.fixture
def user_pool():
    """Fixture providing a small user pool for testing."""
    return [f"user_{i:04d}" for i in range(1, 11)]


def test_generate_transaction_has_required_fields(user_pool):
    """Each transaction must have all required fields."""
    txn = generate_transaction(user_pool)
    required_fields = ["event_id", "user_id", "amount", "merchant",
                       "category", "city", "timestamp"]
    for field in required_fields:
        assert field in txn, f"Missing field: {field}"


def test_generate_transaction_amount_is_positive(user_pool):
    """Transaction amount must be positive."""
    for _ in range(100):
        txn = generate_transaction(user_pool)
        assert txn["amount"] > 0, f"Amount must be positive, got {txn['amount']}"


def test_generate_transaction_user_from_pool(user_pool):
    """User ID must come from the provided pool."""
    for _ in range(100):
        txn = generate_transaction(user_pool)
        assert txn["user_id"] in user_pool, f"User {txn['user_id']} not in pool"


def test_generate_transaction_valid_category(user_pool):
    """Transaction category must be from valid merchants."""
    valid_categories = {"Shopping", "Food & Drink", "Travel", "Entertainment", "Finance"}
    for _ in range(50):
        txn = generate_transaction(user_pool)
        assert txn["category"] in valid_categories, f"Invalid category: {txn['category']}"


def test_generate_transaction_valid_merchant(user_pool):
    """Transaction merchant must be valid."""
    valid_merchants = {
        "Amazon", "Walmart", "Target", "Best Buy", "Costco",
        "Starbucks", "McDonald's", "Uber Eats", "DoorDash", "Chipotle",
        "Uber", "Lyft", "Delta Airlines", "Marriott", "Airbnb",
        "Netflix", "Spotify", "Steam", "AMC Theaters", "Ticketmaster",
        "Venmo", "PayPal", "Coinbase", "Robinhood", "Cash App"
    }
    for _ in range(50):
        txn = generate_transaction(user_pool)
        assert txn["merchant"] in valid_merchants, f"Invalid merchant: {txn['merchant']}"


def test_generate_transaction_valid_city(user_pool):
    """Transaction city must be from valid cities."""
    valid_cities = {
        "New York", "San Francisco", "Chicago", "Austin", "Seattle",
        "Miami", "Denver", "Boston", "Los Angeles", "Portland"
    }
    for _ in range(50):
        txn = generate_transaction(user_pool)
        assert txn["city"] in valid_cities, f"Invalid city: {txn['city']}"


def test_generate_transaction_timestamp_format(user_pool):
    """Transaction timestamp must be in ISO format."""
    from datetime import datetime
    txn = generate_transaction(user_pool)
    try:
        datetime.fromisoformat(txn["timestamp"])
    except ValueError:
        pytest.fail(f"Timestamp not in ISO format: {txn['timestamp']}")


def test_generate_transaction_event_id_unique(user_pool):
    """Each transaction should have a unique event_id."""
    event_ids = set()
    for _ in range(100):
        txn = generate_transaction(user_pool)
        event_id = txn["event_id"]
        assert event_id not in event_ids, f"Duplicate event_id: {event_id}"
        event_ids.add(event_id)
