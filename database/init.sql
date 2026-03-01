-- Create the main transactions table
CREATE TABLE IF NOT EXISTS transactions (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(50) UNIQUE NOT NULL,
    user_id VARCHAR(20) NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    merchant VARCHAR(100) NOT NULL,
    category VARCHAR(50),
    city VARCHAR(50),
    is_fraud BOOLEAN DEFAULT FALSE,
    fraud_reason VARCHAR(200),
    event_timestamp TIMESTAMP NOT NULL,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create an index for fast dashboard queries
CREATE INDEX idx_transactions_timestamp ON transactions(event_timestamp);
CREATE INDEX idx_transactions_fraud ON transactions(is_fraud);

-- Aggregation table for per-minute stats
CREATE TABLE IF NOT EXISTS transaction_stats (
    id SERIAL PRIMARY KEY,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    total_count INTEGER DEFAULT 0,
    total_amount DECIMAL(12, 2) DEFAULT 0,
    fraud_count INTEGER DEFAULT 0,
    avg_amount DECIMAL(10, 2) DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_stats_window ON transaction_stats(window_start);
