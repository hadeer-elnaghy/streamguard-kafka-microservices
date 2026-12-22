# StreamGuard — Real-Time Fintech Fraud Detection & Transaction Ledger Platform (Laravel 12 + Apache Kafka)

A production-grade, event-streaming microservices platform built with **Laravel 12 (PHP 8.3 + `ext-rdkafka`)**, **Apache Kafka (KRaft mode — no Zookeeper)**, **Redis**, **MySQL 8**, **Docker Compose**, **Kafka Exporter**, **Prometheus**, and **Grafana**.

Built as the **Apache Kafka companion** to **OrderFlow (RabbitMQ)**, demonstrating when and how to architect high-throughput partitioned event streaming in Laravel:
- **Keyed Partitioning (`key = account_id`)** across 6 partitions for strict chronological per-account balance ordering
- **Chained Preventive Fraud Pipeline**: `transactions.raw` → Fraud Gatekeeper (`fraud-group` + Redis 10s sliding window) → clean events flow to **`transactions.approved`** → Ledger (`ledger-group`), while fraudulent transactions are **blocked** and routed only to **`fraud.alerts`** (never touching account balances!)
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
    participant Raw as Kafka: transactions.raw (6P)
    participant Fraud as Fraud Gatekeeper (fraud-group + Redis)
    participant Approved as Kafka: transactions.approved (6P)
    participant Ledger as Ledger Service (ledger-group)

    Client->>Ingest: POST /api/transactions (account_id, amount)
    Note over Ingest: DB TX: save transaction + outbox row
    Ingest-->>Client: 201 Created
    Ingest->>Raw: Publish keyed batch (key=account_id, acks=all, LZ4)

    Raw->>Fraud: Deliver batch (group=fraud-group)
    Note over Fraud: Check Redis 10s velocity + >=$5,000 rules

    alt Clean Transaction
        Fraud->>Approved: Forward to transactions.approved (same key=account_id)
        Approved->>Ledger: Deliver batch (group=ledger-group)
        Note over Ledger: Inbox dedupe + bulk balance upsert (1 TX)
        Ledger->>Approved: Manual commit offset (1 commit / batch)
    else Fraud Detected (Blocked!)
        Fraud->>Fraud: Save alert in fraud_db & emit to topic: fraud.alerts
        Note over Ledger: NEVER receives blocked transaction -> balance safe!
    end
```

---

## Kafka Topic & Consumer Group Topology

| Topic | Partitions | Key | Producers | Consumer Groups |
|---|---|---|---|---|
| `transactions.raw` | `6` | `account_id` | `ingestion-outbox` | `fraud-group` (Preventive Fraud Gatekeeper) |
| `transactions.approved` | `6` | `account_id` | `fraud-worker` (clean txns only) | `ledger-group` (Batch Ledger Projection + Offset Replay) |
| `fraud.alerts` | `3` | `account_id` | `fraud-worker` (blocked txns) | Downstream risk alerting / Kafka UI inspection |
| `transactions.dlt` | `3` | `account_id` | `ledger-worker` (poison pills) | Manual inspection + `php artisan dlt:replay` |

---

## Quick Start (2 Steps)

### 1. Generate Local Secrets (`.env` files)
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

All 3 MySQL databases (`ingest_db`, `fraud_db`, `ledger_db`) auto-migrate and all 4 Kafka topics auto-create on startup.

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

### 2. Preventive Fraud Gatekeeper (Blocks Fraud BEFORE Ledger!)
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\demo-fraud-detection.ps1
```
Fires 4 rapid \$150 withdrawals within 10s + one \$7,500 wire on a fresh VIP account → Fraud Gatekeeper **blocks** the 4th withdrawal (`VELOCITY_SPIKE`) and the \$7,500 wire (`HIGH_VALUE_SPIKE`), emits them to `fraud.alerts`, and proves **only the 3 clean withdrawals (`-45000` cents) ever reach `account_ledgers`**.

### 3. Time-Travel Disaster Recovery (Wipe DB → Replay From Offset 0!)
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\demo-time-travel-replay.ps1
```
Stops `ledger-worker`, wipes `account_ledgers` and `processed_events`, resets `ledger-group` offsets on `transactions.approved` to `--to-earliest`, restarts the worker, and proves **100% exact balances are reconstructed from Kafka's commit log**.

### 4. Non-Blocking Poison Pill Isolation & DLT Replay
```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8201/api/transactions" `
  -ContentType "application/json" `
  -Body '{"account_id":"acc-1","type":"deposit","amount_cents":1000,"simulate_poison":true}'

# Inspect dead-lettered message with original partition/offset/error headers:
docker exec streamguard-ingestion-api php artisan dlt:replay --inspect
```

---

## Local Dev vs. Production Configuration

| Concern | This Local Docker Setup | Production Cluster Deployment |
|---|---|---|
| **Kafka Cluster & Replication** | Single KRaft broker (`RF=1`, `MIN_ISR=1`) | 3+ brokers with dedicated KRaft controllers (`RF=3`, `min.insync.replicas=2`) |
| **Transport Security** | `PLAINTEXT` listeners on isolated Docker network | `SASL_SSL` / mTLS encryption + per-service Kafka ACLs |
| **Worker Scaling** | 1 replica per worker (`6` partitions ready for scale) | Horizontal pod autoscaling (HPA) on Consumer Lag up to `6` replicas (even `1/2/3/6` split) |
| **Outbox Delivery** | Polling `outbox:relay` worker (`200` row batches) | **Debezium CDC** streaming MySQL `binlog` directly into Kafka with zero polling load |
| **Secrets & Rebalance** | Gitignored `.env` via `setup.ps1`, `rebalance_delay=0ms` | Cloud Secret Manager / Vault, `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=3000` |
