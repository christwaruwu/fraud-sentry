#  Real-Time Payment Fraud Sentry

> Sistem deteksi fraud kartu kredit secara real-time menggunakan 
> Apache Kafka, Spark Streaming, dan XGBoost — keputusan dalam <100ms.

## Problem Statement

Setiap tahun **$28.65 miliar** hilang akibat Card-Not-Present (CNP) fraud.
Sistem batch tradisional terlambat — project ini membangun pipeline
real-time yang mendeteksi fraud **sebelum settlement terjadi**.

## Key Results

| Metrik | Hasil |
|--------|-------|
| ROC-AUC Score | **0.9579** |
| Recall Fraud | **86.71%** |
| Precision (threshold 0.89) | **80.42%** |
| Throughput | **500 txn/50 detik** |
| Storage | **PostgreSQL real-time** |

## Architecture

[fraudTest.csv] → [Kafka Producer] → [Kafka Topic]
↓
[Spark Streaming]
↓
[XGBoost Fraud Detection]
↓
[BLOCK / MONITOR / ALLOW Decision]
↓
[PostgreSQL]

## Tech Stack

- **Apache Kafka** — Real-time message streaming
- **Apache Spark** — Structured Streaming processing  
- **XGBoost** — Fraud classification model
- **PostgreSQL** — Result storage
- **Docker** — Container orchestration
- **Python** — ML pipeline & producer

## Dataset

- `fraudTrain.csv` — 1,296,675 transaksi (training)
- `fraudTest.csv` — 555,719 transaksi (testing)
- Class imbalance: **172:1** (non-fraud vs fraud)
- 22 fitur: amount, location, merchant, demographics, dll

## Quick Start

### Prerequisites
- Python 3.11+
- Docker Desktop
- 8GB RAM minimum

### Installation

```bash
# Clone repository
git clone https://github.com/username/fraud-sentry
cd fraud-sentry

# Setup virtual environment
python -m venv fraud_env
source fraud_env/bin/activate

# Install dependencies
pip install -r requirements.txt

# Start infrastructure
docker-compose up -d

# Create Kafka topics
docker exec kafka kafka-topics --create \
  --bootstrap-server localhost:9093 \
  --topic transactions-raw --partitions 6 --replication-factor 1
```

### Run the System

```bash
# Terminal 1: Start Spark Streaming Consumer
python src/streaming/spark_consumer.py

# Terminal 2: Start Kafka Producer (Transaction Simulator)
python src/producer/kafka_producer.py
```

## Project Structure

fraud-sentry/
├── data/
│   ├── raw/          # fraudTrain.csv, fraudTest.csv
│   ├── processed/    # Preprocessed data
│   └── models/       # Saved ML models
├── notebooks/
│   ├── 01_EDA.ipynb
│   ├── 02_Preprocessing.ipynb
│   └── 03_Modeling.ipynb
├── src/
│   ├── producer/     # Kafka transaction simulator
│   └── streaming/    # Spark streaming consumer
├── docker-compose.yml
└── requirements.txt

## ML Model

- **Algorithm**: XGBoost Classifier
- **Handling Imbalance**: SMOTE (172:1 → 3.3:1)
- **Top Features**: `amt`, `is_night`, `log_amt`, `category_fraud_rate`
- **Optimal Threshold**: 0.89

## Key Insights from EDA

- Fraud amount rata-rata **8x lebih besar** dari transaksi normal
- Fraud **15x lebih sering** terjadi di jam 22:00-04:00
- Kategori `shopping_net` memiliki fraud rate tertinggi **(1.76%)**
- Jarak merchant-cardholder berkorelasi positif dengan fraud

## Author

**Christ Bastian Waruwu**  
Data Engineer & ML Engineer