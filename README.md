# 🔴 Real-Time Event Streaming Pipeline

Production-style real-time transaction processing with **Kafka**, **Python**, **PostgreSQL**, and **Streamlit**.

![Architecture](docs/architecture.png)

## Why this project matters

This repository demonstrates a practical event-driven data pipeline that can be reused as a starter for:

- fraud and anomaly detection systems
- real-time analytics and monitoring
- streaming ETL pipelines
- dashboard-first operational tooling

## Features

- Simulates high-volume financial transactions
- Streams events through Kafka with producer/consumer separation
- Enriches events with rule-based fraud detection
- Persists processed events to PostgreSQL
- Serves live metrics and fraud alerts in Streamlit
- Includes unit tests for producer and consumer logic

## End-to-end architecture

Producer (Python) → Kafka Topic → Consumer (Python + Fraud Detector) → PostgreSQL → Streamlit Dashboard

## Performance snapshot

Measured locally under sustained load:

| Metric                 | Result            |
| ---------------------- | ----------------- |
| Producer throughput    | ~94 events/sec    |
| Consumer throughput    | ~102.4 events/sec |
| Processed transactions | 16,757            |
| Fraud flags raised     | 6,480             |
| Fraud rate             | ~38.7%            |

## Fraud detection rules

1. **High-value rule**: transaction amount above `FRAUD_AMOUNT_THRESHOLD`
2. **Velocity rule**: 3+ rapid transactions by same user within `FRAUD_FREQUENCY_SECONDS`

## Quick start

### 1) Clone

```bash
git clone https://github.com/YOUR_USERNAME/real-time-event-streaming.git
cd real-time-event-streaming
```

### 2) Infrastructure

```bash
docker compose up -d
```

### 3) Python environment

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

### 4) Run the system (3 terminals)

**Terminal A: Consumer**

```bash
source venv/bin/activate
python -m consumer.transaction_consumer
```

**Terminal B: Producer**

```bash
source venv/bin/activate
python -m producer.transaction_producer
```

**Terminal C: Dashboard**

```bash
source venv/bin/activate
streamlit run dashboard/app.py
```

Open http://localhost:8501

## Configuration

Configuration is environment-driven via `.env` (loaded with `python-dotenv`).
See [.env.example](.env.example) for all supported variables.

## Testing

```bash
source venv/bin/activate
pytest tests/ -v
```

Current status: **17 tests passing**.

## Demo

![Dashboard Demo](docs/demo.gif)

## Repository structure

```text
real-time-event-streaming/
├── config/
├── consumer/
├── producer/
├── database/
├── dashboard/
├── tests/
├── docs/
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── CONTRIBUTING.md
├── LICENSE
└── README.md
```

## Tech stack

- Python 3.14
- Apache Kafka (Confluent Docker images)
- PostgreSQL 16
- Streamlit + Plotly
- Pytest

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

This project is licensed under the [MIT License](LICENSE).
