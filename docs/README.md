# Kafka Order-Sync Consumer (Reliability Debugging Lab)

A realistic Python 3.12 + Apache Kafka distributed order-synchronization service designed for hands-on investigation, observability, and progressive hardening.

## Overview

The system ingests order lifecycle events from Kafka (`order-events`) and synchronizes them to an external partner API (`partner-api`). To simulate real-world distributed systems bugs, the initial baseline intentionally exhibits four coupled reliability issues:

1. **Premature Kafka offset commits** (`enable.auto.commit=True` decoupled from worker completion)
2. **Lack of per-order concurrency isolation** (out-of-order event delivery across worker threads)
3. **Blocking `time.sleep()` retries on HTTP 429** (stalling `poll()` and triggering consumer group rebalances)
4. **Uncoordinated per-thread rate limiters** (aggregate fleet throughput exceeding the partner's RPS quota)

## Prerequisites

- Docker & Docker Compose v2+
- Python 3.12+ (optional, for running `pytest` locally outside Docker)

## Quick Start

1. **Copy environment defaults:**
   ```bash
   cp .env.example .env
   ```

2. **Start Kafka, the Partner API, and two Consumer instances:**
   ```bash
   docker compose up -d --build
   ```

3. **Verify services are healthy:**
   ```bash
   docker compose ps
   curl -s http://localhost:8000/health
   ```

4. **Produce an order backlog (e.g., 50 orders × 5 events = 250 events):**
   ```bash
   docker compose run --rm producer --orders 50 --events-per-order 5
   ```

5. **Observe consumer logs and partner API telemetry:**
   ```bash
   docker compose logs -f consumer-1 consumer-2 partner-api
   curl -s http://localhost:8000/api/v1/metrics | python3 -m json.tool
   ```

## Configuration Reference

| Variable | Default | Description |
| :--- | :--- | :--- |
| `KAFKA_TOPIC` | `order-events` | Kafka topic carrying JSON order events |
| `KAFKA_TOPIC_PARTITIONS` | `6` | Number of partitions created for `order-events` |
| `KAFKA_CONSUMER_GROUP` | `order-sync-group` | Consumer group shared by `consumer-1` and `consumer-2` |
| `CONSUMER_BATCH_SIZE` | `20` | Max messages fetched per `consumer.consume()` poll |
| `CONSUMER_WORKER_THREADS` | `4` | Worker threads per consumer instance |
| `CONSUMER_AUTO_COMMIT_INTERVAL_MS` | `1000` | Kafka background auto-commit interval |
| `CONSUMER_MAX_POLL_INTERVAL_MS` | `15000` | Max delay between polls before Kafka evicts the consumer |
| `PARTNER_RATE_LIMIT_RPS` | `10.0` | Partner API global quota AND per-thread limiter rate |
| `PARTNER_MAX_RETRIES` | `5` | Max retry attempts per event on HTTP 429 |
| `PARTNER_RETRY_BASE_DELAY_SEC` | `1.5` | Base exponential backoff delay on HTTP 429 |

## Useful Endpoints & Commands

- **Partner Metrics:** `GET http://localhost:8000/api/v1/metrics`
- **Order Event History:** `GET http://localhost:8000/api/v1/orders/ORD-00001`
- **Reset Partner State:** `POST http://localhost:8000/api/v1/reset`
- **Consumer Group Lag:**
  ```bash
  docker exec order-sync-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --group order-sync-group --describe
  ```
- **Run Unit Tests:**
  ```bash
  docker compose run --rm --entrypoint pytest partner-api -v
  ```
