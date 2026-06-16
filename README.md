# Webvory Assignment: Ingestion & Analytics Platform

This repository implements a backend service that ingests large volumes of data (1.3M records) from paginated Mock APIs, stores and aggregates them in PostgreSQL, and exposes high-performance analytics endpoints with response times consistently under 2 seconds.

## Tech Stack
- **Python / FastAPI**: High-performance asynchronous API framework.
- **Celery**: Background task runner for asynchronous ingestion parallelization.
- **Redis**: Message broker for Celery, progress state manager, and caching layer.
- **PostgreSQL 18**: Relational storage utilizing indexes and materialized views.
- **Docker & Docker Compose**: Complete environment orchestration.

---

## Architecture Overview

1. **Mock API**: Exposes the paginated generated data (100k customers, 1M orders, 200k refunds) loaded in memory at startup for zero disk read latency.
2. **Ingestion Engine**: Sequentially coordinates data ingestion stages using Celery Chords. First, Customers are ingested, followed by Orders, followed by Refunds. Each batch insert is performed in parallel (chunk size: 10,000) using bulk inserts with conflict handling (`ON CONFLICT DO NOTHING`).
3. **Database Views**: Pre-aggregates global stats, daily trends, and top customers using PostgreSQL Materialized Views.
4. **Caching Layer**: Caches analytics results in Redis and invalidates the cache when ingestion completes and views refresh.

---

## Setup & Running Instructions

### Prerequisites
- Docker and Docker Compose installed.

### 1. Build and Start Services
Configure environment variables in `.env` (already provided in the repository) and start the containers:
```bash
docker compose up -d --build
```
This boots 5 services:
- `db` (Postgres 18 on port `5432`)
- `redis` (Redis 8 on port `6379`)
- `mock-api` (Mock data service on port `8000`)
- `analytics-api` (Analytics server on port `8001`)
- `celery-worker` (Background worker)

### 2. Trigger Data Ingestion
Trigger the background ingestion workflow by hitting the trigger endpoint:
```bash
curl -X POST http://localhost:8001/ingestion/trigger
```

### 3. Monitor Ingestion Progress
You can check progress in real-time by polling the status endpoint:
```bash
curl http://localhost:8001/ingestion/status
```
It returns the percentage complete, current phase, and breakdown per record type. Once completed, it will show `"status": "completed"` and `"phase": "done"`.

---

## API Documentation

Interactive API documentation (Swagger UI) is available at:
- **Mock API Docs**: `http://localhost:8000/docs`
- **Analytics API Docs**: `http://localhost:8001/docs`

### Key Endpoints

#### Ingestion
- `POST /ingestion/trigger`: Triggers background ingestion of customers, orders, and refunds.
- `GET /ingestion/status`: Retrieves current progress percentage and processed counts.

#### Analytics
- `GET /analytics/global`: Retrieves Total Orders, Total Revenue, Total Refunds, Net Revenue, Average Order Value (AOV), and Repeat Customer Revenue.
- `GET /analytics/trends`: Retrieves daily order counts, total revenue, refunds, and net revenue.
- `GET /analytics/top-customers`: Retrieves paginated customers sorted by total spend (supports `limit` and `offset` query parameters).
- `POST /analytics/refresh`: Manually refreshes the PostgreSQL materialized views and clears Redis cache.

---

## Load Testing
A self-contained async load test script is included. To run the load test:

1. Activate your virtual environment and install requirements:
   ```bash
   pip install -r requirements.txt
   ```
2. Execute the load test:
   ```bash
   python load_test.py
   ```

### Performance Metrics Under Concurrent Load (50 Users, 1000 Requests)
- **RPS (Requests Per Second)**: ~158 req/s
- **Mean Latency**: ~284 ms
- **Median (p50) Latency**: ~164 ms
- **99th Percentile (p99) Latency**: ~1.57 s
- **Error Rate**: 0% (All requests returned 200 OK)
- **Sub-10ms Hits**: Redis cached requests take **4-8 ms**.
