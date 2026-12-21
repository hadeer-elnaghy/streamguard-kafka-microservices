# StreamGuard — Real-Time Fintech Fraud Detection & Transaction Ledger Platform (Laravel 12 + Apache Kafka)

A production-grade, event-streaming microservices platform built with **Laravel 12 (PHP 8.3 + `ext-rdkafka`)**, **Apache Kafka (KRaft mode — no Zookeeper)**, **Redis**, **MySQL 8**, **Docker Compose**, **Kafka Exporter**, **Prometheus**, and **Grafana**.

Built as the **Apache Kafka companion** to [OrderFlow (RabbitMQ)](../orderflow-platform), demonstrating when and how to architect high-throughput partitioned event streaming in Laravel:
- **Keyed Partitioning (`key = account_id`)** across 6 partitions for strict chronological per-account balance ordering
- **Independent Consumer Groups (`fraud-group` & `ledger-group`)** reading the exact same immutable stream simultaneously
- **Producer Durability & Throughput** (`enable.idempotence=true`, `acks=all`, `linger.ms=10`, `batch.size=65536`, `compression.type=lz4`)
- **High-Throughput Batch Consumers** (micro-batches of 50 → 1 atomic MySQL transaction + bulk upserts + 1 manual offset commit)
- **Real-Time Fraud Velocity Detection** using Redis Sorted Sets (`ZADD` / `ZREMRANGEBYSCORE`) 10-second sliding windows
- **Time-Travel Disaster Recovery** (wipe `account_ledgers`, reset `ledger-group` offsets to `0`, rebuild 100% exact balances from Kafka's commit log!)
- **Non-Blocking Dead Letter Topic (`transactions.dlt`)** + `php artisan dlt:replay` CLI
- **Live Consumer Lag Monitoring** with `kafka-exporter` + Prometheus + pre-provisioned Grafana dashboard

---

## Architecture

![StreamGuard Apache Kafka Real-Time Event Streaming Architecture](docs/streamguard-architecture.svg)

## Event Streaming Sequence

```mermaid
sequenceDiagram
    autonumber
    actor Client as POS / Client
    participant Ingest as Ingestion Service (:8201)
    participant Kafka as Kafka (transactions.raw, 6P)
    participant Fraud as Fraud Engine (fraud-group + Redis)
    participant Ledger as Ledger Service (ledger-group)

    Client->>Ingest: POST /api/transactions (account_id, amount)
    Note over Ingest: DB TX: save transaction + outbox row
    Ingest-->>Client: 201 Created
    Ingest->>Kafka: Publish keyed batch (key=account_id, acks=all, LZ4)

    par Independent Consumer Group #1
        Kafka->>Fraud: Deliver batch (group=fraud-group)
        Note over Fraud: Redis 10s sliding window + >=$5,000 check
        Fraud->>Kafka: Emit fraud.detected -> topic: fraud.alerts
    and Independent Consumer Group #2
        Kafka->>Ledger: Deliver batch (group=ledger-group)
        Note over Ledger: Inbox dedupe + bulk balance upsert (1 TX)
        Ledger->>Kafka: Manual commit offset (1 commit / batch)
    end
```

---

## Kafka Topic & Consumer Group Topology

| Topic | Partitions | Key | Producers | Consumer Groups |
|---|---|---|---|---|
| `transactions.raw` | `6` | `account_id` | `ingestion-outbox` | `fraud-group` (Fraud Service), `ledger-group` (Ledger Service) |
| `fraud.alerts` | `3` | `account_id` | `fraud-worker` | Downstream alerting / Kafka UI inspection |
| `transactions.dlt` | `3` | `account_id` | `ledger-worker` (on poison pills) | Manual inspection + `php artisan dlt:replay` |

---

## Quick Start (2 Steps)

### 1. Generate Local Secrets (`.env` files — never committed to Git)
**Windows (PowerShell):**
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\setup.ps1
```
**macOS / Linux:**
```bash
bash ./scripts/setup.sh
```

### 2. Build & Start the Stack
```bash
docker compose build ingestion-api
docker compose up -d --no-build
```

All 3 MySQL databases (`ingest_db`, `fraud_db`, `ledger_db`) auto-migrate and all 3 Kafka topics auto-create on startup.

### Endpoints & Dashboards
| Service | URL | Notes |
|---|---|---|
| Ingestion Service API | `http://localhost:8201/api/transactions` | `GET`, `POST`, `POST /burst` |
| Fraud Alerts API | `http://localhost:8202/api/alerts` | Real-time velocity & high-value alerts |
| Account Ledger API | `http://localhost:8203/api/ledgers` | Live balances & `GET /ledgers/{accountId}` |
| Kafka UI | `http://localhost:8086` | Inspect partitions, offsets, consumer groups & lag |
| Prometheus | `http://localhost:9093` | Scrapes `kafka-exporter:9308` |
| Grafana (Pre-Provisioned) | `http://localhost:3004` | Credentials in generated `.env` (`StreamGuard` folder) |

---

## Live Demo Scenarios

### 1. Per-Account Ordered Burst & Batch Ledger Projection
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\demo-ordered-burst.ps1
```
Ingests 100 keyed deposits/withdrawals across 5 accounts, relays in LZ4 batches, and verifies bulk balance projections.

### 2. Real-Time Fraud Detection (Redis Sliding Window + High-Value Spike)
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\demo-fraud-detection.ps1
```
Fires 4 rapid withdrawals within 10s + one \$7,500 wire transfer on `acc-vip` → triggers both `VELOCITY_SPIKE` and `HIGH_VALUE_SPIKE` alerts and publishes to `fraud.alerts`.

### 3. Time-Travel Disaster Recovery (Wipe DB → Replay From Offset 0!)
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\demo-time-travel-replay.ps1
```
Stops `ledger-worker`, wipes `account_ledgers` and `processed_events`, resets `ledger-group` offsets to `--to-earliest`, restarts the worker, and proves **100% exact balances are reconstructed from Kafka's commit log**.

### 4. Non-Blocking Poison Pill Isolation & DLT Replay
```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8201/api/transactions" `
  -ContentType "application/json" `
  -Body '{"account_id":"acc-1","type":"deposit","amount_cents":1000,"simulate_poison":true}'

# Inspect dead-lettered message with original partition/offset/error headers:
docker exec streamguard-ingestion-api php artisan dlt:replay --inspect
```
