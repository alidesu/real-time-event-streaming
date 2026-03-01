"""Centralized configuration for the pipeline."""

# Kafka
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "user-transactions"
KAFKA_CONSUMER_GROUP = "transaction-processors"

# PostgreSQL
DB_HOST = "localhost"
DB_PORT = 5432
DB_NAME = "transactions_db"
DB_USER = "pipeline_user"
DB_PASSWORD = "pipeline_pass"

# Producer settings
EVENTS_PER_SECOND = 100      # How many events to produce per second
TOTAL_USERS = 500            # Size of the simulated user pool

# Fraud detection thresholds
FRAUD_AMOUNT_THRESHOLD = 5000.00       # Flag transactions above this amount
FRAUD_FREQUENCY_SECONDS = 30           # Flag if same user transacts within this window
