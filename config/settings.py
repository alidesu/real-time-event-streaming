"""Centralized configuration for the pipeline."""

import os

from dotenv import load_dotenv

load_dotenv()

# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "user-transactions")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "transaction-processors")

# PostgreSQL
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "transactions_db")
DB_USER = os.getenv("DB_USER", "pipeline_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "pipeline_pass")

# Producer settings
EVENTS_PER_SECOND = int(os.getenv("EVENTS_PER_SECOND", "100"))
TOTAL_USERS = int(os.getenv("TOTAL_USERS", "500"))

# Fraud detection thresholds
FRAUD_AMOUNT_THRESHOLD = float(os.getenv("FRAUD_AMOUNT_THRESHOLD", "5000.0"))
FRAUD_FREQUENCY_SECONDS = int(os.getenv("FRAUD_FREQUENCY_SECONDS", "30"))
