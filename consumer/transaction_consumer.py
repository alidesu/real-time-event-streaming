"""
Kafka Consumer: Reads transaction events, applies fraud detection,
enriches data, and sinks to PostgreSQL.
"""

import json
import time
from datetime import datetime, timezone
from collections import defaultdict

from kafka import KafkaConsumer

from config.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_CONSUMER_GROUP,
    FRAUD_AMOUNT_THRESHOLD,
    FRAUD_FREQUENCY_SECONDS,
)
from database.db_utils import get_connection, insert_transaction


class FraudDetector:
    """Simple rule-based fraud detection engine."""

    def __init__(self):
        # Track last transaction time per user for velocity checks
        self.user_last_txn: dict[str, datetime] = {}
        # Track transaction count per user in current window
        self.user_txn_counts: defaultdict[str, int] = defaultdict(int)
        self.flags_raised = 0

    def check(self, event: dict) -> tuple[bool, str | None]:
        """
        Check if a transaction is potentially fraudulent.
        Returns (is_fraud: bool, reason: str | None)
        """
        reasons = []
        user_id = event["user_id"]
        amount = event["amount"]
        timestamp = datetime.fromisoformat(event["timestamp"])

        # Rule 1: High-value transaction
        if amount > FRAUD_AMOUNT_THRESHOLD:
            reasons.append(f"High amount: ${amount:.2f} exceeds ${FRAUD_AMOUNT_THRESHOLD}")

        # Rule 2: Rapid successive transactions (velocity check)
        if user_id in self.user_last_txn:
            time_diff = (timestamp - self.user_last_txn[user_id]).total_seconds()
            if time_diff < FRAUD_FREQUENCY_SECONDS:
                self.user_txn_counts[user_id] += 1
                if self.user_txn_counts[user_id] >= 3:
                    reasons.append(
                        f"Velocity: {self.user_txn_counts[user_id]} transactions "
                        f"within {FRAUD_FREQUENCY_SECONDS}s"
                    )
            else:
                self.user_txn_counts[user_id] = 1
        else:
            self.user_txn_counts[user_id] = 1

        # Update tracking state
        self.user_last_txn[user_id] = timestamp

        is_fraud = len(reasons) > 0
        if is_fraud:
            self.flags_raised += 1

        return is_fraud, "; ".join(reasons) if reasons else None


def process_event(event: dict, fraud_detector: FraudDetector) -> dict:
    """Enrich a raw event with fraud detection results."""
    is_fraud, fraud_reason = fraud_detector.check(event)

    return {
        "event_id": event["event_id"],
        "user_id": event["user_id"],
        "amount": event["amount"],
        "merchant": event["merchant"],
        "category": event.get("category", "Unknown"),
        "city": event.get("city", "Unknown"),
        "is_fraud": is_fraud,
        "fraud_reason": fraud_reason,
        "event_timestamp": event["timestamp"],
    }


def create_consumer() -> KafkaConsumer:
    """Create and return a Kafka consumer instance."""
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_CONSUMER_GROUP,
        auto_offset_reset="earliest",      # Start from beginning if no offset
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )


def run_consumer():
    """Main loop: consume events, detect fraud, sink to PostgreSQL."""
    print(f"🔄 Starting consumer — reading from topic '{KAFKA_TOPIC}'")
    print(f"   Consumer group: {KAFKA_CONSUMER_GROUP}")
    print("-" * 60)

    consumer = create_consumer()
    fraud_detector = FraudDetector()
    conn = get_connection()

    events_processed = 0
    start_time = time.time()

    try:
        for message in consumer:
            event = message.value
            processed = process_event(event, fraud_detector)

            # Sink to PostgreSQL
            insert_transaction(conn, processed)

            events_processed += 1

            # Log progress and fraud alerts
            if processed["is_fraud"]:
                print(
                    f"🚨 FRAUD ALERT | User: {processed['user_id']} | "
                    f"Amount: ${processed['amount']:.2f} | "
                    f"Reason: {processed['fraud_reason']}"
                )

            if events_processed % 100 == 0:
                elapsed = time.time() - start_time
                rate = events_processed / elapsed
                print(
                    f"✅ Processed {events_processed} events | "
                    f"Rate: {rate:.1f}/sec | "
                    f"Frauds flagged: {fraud_detector.flags_raised}"
                )

    except KeyboardInterrupt:
        elapsed = time.time() - start_time
        print(f"\n⏹️  Stopped. Processed {events_processed} events in {elapsed:.1f}s")
        print(f"   Frauds flagged: {fraud_detector.flags_raised}")
    finally:
        consumer.close()
        conn.close()


def run_consumer_batched(batch_size: int = 50, batch_timeout_ms: int = 1000):
    """Optimized consumer with batch processing for higher throughput."""
    print(f"🔄 Starting BATCHED consumer — batch size: {batch_size}")
    print(f"   Consumer group: {KAFKA_CONSUMER_GROUP}")
    print("-" * 60)

    consumer = create_consumer()
    fraud_detector = FraudDetector()
    conn = get_connection()

    events_processed = 0
    start_time = time.time()

    try:
        while True:
            # Poll for a batch of messages
            raw_messages = consumer.poll(timeout_ms=batch_timeout_ms, max_records=batch_size)

            batch = []
            for _, messages in raw_messages.items():
                for message in messages:
                    processed = process_event(message.value, fraud_detector)
                    batch.append(processed)

                    if processed["is_fraud"]:
                        print(
                            f"🚨 FRAUD ALERT | User: {processed['user_id']} | "
                            f"Amount: ${processed['amount']:.2f} | "
                            f"Reason: {processed['fraud_reason']}"
                        )

            if batch:
                from database.db_utils import insert_transactions_batch
                insert_transactions_batch(conn, batch)
                events_processed += len(batch)

            if events_processed % 500 == 0 and events_processed > 0:
                elapsed = time.time() - start_time
                rate = events_processed / elapsed
                print(
                    f"✅ Processed {events_processed} events | "
                    f"Rate: {rate:.1f}/sec | "
                    f"Frauds flagged: {fraud_detector.flags_raised}"
                )

    except KeyboardInterrupt:
        elapsed = time.time() - start_time
        print(f"\n⏹️  Stopped. Processed {events_processed} events in {elapsed:.1f}s")
        if elapsed > 0:
            print(f"   Throughput: {events_processed / elapsed:.1f} events/sec")
        print(f"   Frauds flagged: {fraud_detector.flags_raised}")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    run_consumer_batched()
