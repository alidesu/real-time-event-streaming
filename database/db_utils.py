"""PostgreSQL helper functions."""

import psycopg2
from psycopg2.extras import execute_values
from config.settings import DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD


def get_connection():
    """Create and return a new database connection."""
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )


def insert_transaction(conn, transaction: dict):
    """Insert a single processed transaction into PostgreSQL."""
    query = """
        INSERT INTO transactions (event_id, user_id, amount, merchant, category, city,
                                  is_fraud, fraud_reason, event_timestamp)
        VALUES (%(event_id)s, %(user_id)s, %(amount)s, %(merchant)s, %(category)s,
                %(city)s, %(is_fraud)s, %(fraud_reason)s, %(event_timestamp)s)
        ON CONFLICT (event_id) DO NOTHING;
    """
    with conn.cursor() as cur:
        cur.execute(query, transaction)
    conn.commit()


def insert_transactions_batch(conn, transactions: list[dict]):
    """Bulk insert a batch of transactions (much faster)."""
    query = """
        INSERT INTO transactions (event_id, user_id, amount, merchant, category, city,
                                  is_fraud, fraud_reason, event_timestamp)
        VALUES %s
        ON CONFLICT (event_id) DO NOTHING;
    """
    values = [
        (
            t["event_id"], t["user_id"], t["amount"], t["merchant"],
            t["category"], t["city"], t["is_fraud"], t["fraud_reason"],
            t["event_timestamp"],
        )
        for t in transactions
    ]
    with conn.cursor() as cur:
        execute_values(cur, query, values)
    conn.commit()
