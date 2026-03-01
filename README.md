# 🔴 Real-Time Event Streaming Pipeline

A production-style real-time transaction processing pipeline built with Python, Apache Kafka, PostgreSQL, and Streamlit.

![Architecture](docs/architecture.png)

## 🎯 What This Project Does

- Simulates high-volume financial transaction events
- Streams events through Kafka for decoupled processing
- Applies real-time fraud detection rules in the consumer
- Persists enriched events to PostgreSQL
- Visualizes live metrics and fraud alerts in Streamlit

## 🏗️ Architecture

Producer (Python) → Kafka Topic → Consumer (Python + Fraud Detector) → PostgreSQL → Streamlit Dashboard

## 📊 Performance Snapshot

Based on local stress testing:

| Metric | Result |
|---|---|
| Producer throughput | ~94 events/sec |
| Consumer throughput | ~102.4 events/sec |
| Processed transactions | 16,757 |
| Fraud flags raised | 6,480 |
| Fraud rate | ~38.7% |

## 🧠 Fraud Detection Rules

1. **High-value rule**: mark transactions above configured threshold (`FRAUD_AMOUNT_THRESHOLD`)
2. **Velocity rule**: mark users with 3+ rapid transactions in the configured time window (`FRAUD_FREQUENCY_SECONDS`)

## 🚀 Quick Start

### 1) Clone repository

```bash
git clone https://github.com/YOUR_USERNAME/real-time-event-streaming.git
cd real-time-event-streaming
```

### 2) Start infrastructure

```bash
docker compose up -d
```

### 3) Create environment and install dependencies

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 4) Run services (separate terminals)

**Terminal 1 (Consumer)**
```bash
source venv/bin/activate
python -m consumer.transaction_consumer
```

**Terminal 2 (Producer)**
```bash
source venv/bin/activate
python -m producer.transaction_producer
```

**Terminal 3 (Dashboard)**
```bash
source venv/bin/activate
streamlit run dashboard/app.py
```

Then open: http://localhost:8501

## 🧪 Tests

```bash
source venv/bin/activate
pytest tests/ -v
```

Current test status: **17 passed**.

## 📁 Project Structure

```text
real-time-event-streaming/
├── docker-compose.yml
├── requirements.txt
├── config/
├── producer/
├── consumer/
├── database/
├── dashboard/
├── tests/
├── docs/
│   ├── architecture.png
│   └── demo.gif
└── README.md
```

## 📸 Demo

![Dashboard Demo](docs/demo.gif)

## 🛠️ Tech Stack

- Python 3.14
- Apache Kafka (Confluent images via Docker)
- PostgreSQL 16
- Streamlit + Plotly
- Pytest

## ✅ Day 8 Completion Checklist

- [x] README with architecture, performance metrics, quick start
- [x] Architecture diagram included
- [x] Demo GIF embedded
- [x] Project polished for portfolio/GitHub
