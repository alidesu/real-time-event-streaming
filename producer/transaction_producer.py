"""
Kafka Producer: Simulates a stream of user transaction events.
Each event contains: event_id, user_id, amount, merchant, category, city, timestamp
"""

import json
import time
import uuid
import random
from datetime import datetime, timezone

from kafka import KafkaProducer
from faker import Faker

from config.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    EVENTS_PER_SECOND,
    TOTAL_USERS,
)

fake = Faker()

# Realistic merchant categories
MERCHANTS = {
    "Shopping": ["Amazon", "Walmart", "Target", "Best Buy", "Costco"],
    "Food & Drink": ["Starbucks", "McDonald's", "Uber Eats", "DoorDash", "Chipotle"],
    "Travel": ["Uber", "Lyft", "Delta Airlines", "Marriott", "Airbnb"],
    "Entertainment": ["Netflix", "Spotify", "Steam", "AMC Theaters", "Ticketmaster"],
    "Finance": ["Venmo", "PayPal", "Coinbase", "Robinhood", "Cash App"],
}

CITIES = ["New York", "San Francisco", "Chicago", "Austin", "Seattle",
          "Miami", "Denver", "Boston", "Los Angeles", "Portland"]


def generate_transaction(user_pool: list[str]) -> dict:
    """Generate a single realistic transaction event."""
    category = random.choice(list(MERCHANTS.keys()))
    merchant = random.choice(MERCHANTS[category])

    # 95% of transactions are normal ($1-$500), 5% are high-value ($1000-$15000)
    if random.random() < 0.05:
        amount = round(random.uniform(1000, 15000), 2)
    else:
        amount = round(random.uniform(1, 500), 2)

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": random.choice(user_pool),
        "amount": amount,
        "merchant": merchant,
        "category": category,
        "city": random.choice(CITIES),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def create_producer() -> KafkaProducer:
    """Create and return a Kafka producer instance."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",                  # Wait for all replicas to acknowledge
        retries=3,
        linger_ms=10,               # Small batch window for better throughput
    )


def run_producer():
    """Main loop: continuously produce transaction events to Kafka."""
    print(f"🚀 Starting producer — sending to topic '{KAFKA_TOPIC}'")
    print(f"   Rate: ~{EVENTS_PER_SECOND} events/sec | User pool: {TOTAL_USERS}")
    print("-" * 60)

    # Create a fixed pool of user IDs for realistic patterns
    user_pool = [f"user_{i:04d}" for i in range(1, TOTAL_USERS + 1)]

    producer = create_producer()
    events_sent = 0
    start_time = time.time()

    try:
        while True:
            transaction = generate_transaction(user_pool)

            # Use user_id as the key so same user's events go to same partition
            producer.send(
                KAFKA_TOPIC,
                key=transaction["user_id"],
                value=transaction,
            )

            events_sent += 1

            # Print progress every 100 events
            if events_sent % 100 == 0:
                elapsed = time.time() - start_time
                rate = events_sent / elapsed
                print(f"📤 Sent {events_sent} events | Rate: {rate:.1f} events/sec")

            # Throttle to target rate
            time.sleep(1 / EVENTS_PER_SECOND)

    except KeyboardInterrupt:
        elapsed = time.time() - start_time
        print(f"\n⏹️  Stopped. Sent {events_sent} events in {elapsed:.1f}s")
        print(f"   Average rate: {events_sent / elapsed:.1f} events/sec")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    run_producer()
