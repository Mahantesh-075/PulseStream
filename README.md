# PulseStream: Real-Time Omnichannel Streaming Analytics & Lakehouse

PulseStream is an end-to-end Kappa/Lakehouse hybrid streaming platform built with **Redpanda**, **Bytewax**, **ClickHouse**, **MinIO + Parquet + DuckDB**, **FastAPI**, and **Next.js 14**.

## Architecture

```
[POS & Web Event Producer (Faker)]
        │ (50+ eps, 2% malformed, burst toggleable)
        ▼
[Redpanda Broker] ──► retail-events | dlq-events | alerts.stockout
        │
        ▼
[Bytewax Stream Processor]
   ├── Pydantic v2 Validation ──► dlq-events + ClickHouse fact_dlq_events
   ├── Stateful Inventory & 2m Failure Tracker ──► alerts.stockout
   ├── Hot Path (500ms micro-batch) ──► ClickHouse (ReplacingMergeTree + 1m MVs)
   └── Cold Path (60s / 1000-event Parquet) ──► MinIO (s3://pulsestream-lakehouse/)
        │
        ▼
[FastAPI Serving Layer] ──► ClickHouse OLAP + DuckDB Lakehouse SQL + SSE
        │
        ▼
[Next.js 14 Live Operations Dashboard]
```

## Quick Start

```bash
# 1. Start the entire stack
docker compose up -d --build

# 2. Verify end-to-end data flow
python tests/verify_pipeline.py
```

## Local Endpoints

| Service | URL |
|---|---|
| Live Operations Dashboard | http://localhost:3000 |
| FastAPI Swagger Docs | http://localhost:8000/docs |
| Redpanda Console | http://localhost:8080 |
| ClickHouse HTTP Interface | http://localhost:8123 |
| MinIO Console | http://localhost:9021 (S3 API: http://localhost:9020) |

