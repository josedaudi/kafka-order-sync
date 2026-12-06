# Failure Investigation Guide

This guide describes the four intentional reliability defects present in the baseline codebase, the symptoms they produce in telemetry and logs, and how to reproduce each scenario. **Solutions are intentionally omitted** so you can diagnose and resolve them iteratively.

---

## Baseline Setup for Experiments

Before running each experiment, reset the partner API metrics and ensure consumers are running:

```bash
curl -s -X POST http://localhost:8000/api/v1/reset
docker compose up -d consumer-1 consumer-2
```

---

## Defect 1: Premature Kafka Offset Commits

- **Where to look:** `consumer/worker.py` (`OrderSyncConsumerService.__init__` and `run`)
- **Mechanism:** The Kafka consumer enables `enable.auto.commit=True` with `auto.commit.interval.ms=1000`. As soon as `consumer.consume()` hands a batch of messages to `ThreadPoolExecutor`, Kafka considers those offsets eligible for automatic commit on the next poll cycle—before worker threads finish calling the partner API.
- **Expected Symptoms:**
  - If a consumer crashes, restarts (`docker compose restart consumer-1`), or exhausts retries on HTTP 429, committed offsets advance past unprocessed or failed events.
  - `kafka-consumer-groups.sh --describe` reports `LAG = 0` even when `accepted_events` on `/api/v1/metrics` is lower than the total number of events produced to Kafka.
  - Consumer logs show `Failed to sync order event; message lost due to auto-commit`.
- **How to Reproduce:**
  1. Produce a backlog of 60 orders (`300` events):
     ```bash
     docker compose run --rm producer --orders 60 --events-per-order 5
     ```
  2. Immediately kill one consumer mid-flight while batches are queued:
     ```bash
     sleep 1 && docker compose kill consumer-1
     ```
  3. Restart `consumer-1` (`docker compose start consumer-1`), wait for draining to finish, and compare `accepted_events` in `GET /api/v1/metrics` against the `300` produced events.

---

## Defect 2: Out-of-Order Event Processing Per Order

- **Where to look:** `consumer/worker.py` (`OrderSyncConsumerService.run`)
- **Mechanism:** Even though `produce_backlog.py` keys every Kafka message by `order_id` (guaranteeing strict per-order ordering within a partition), the consumer dispatches all polled messages into an unpartitioned `ThreadPoolExecutor`. Multiple events belonging to the same `order_id` execute concurrently across threads and experience variable partner API latency (`20ms–180ms`).
- **Expected Symptoms:**
  - Partner API logs emit warnings with `arrival_status=GAP_DETECTED` or `arrival_status=OUT_OF_ORDER`.
  - `GET /api/v1/metrics` shows `out_of_order_events > 0` and populates `sample_out_of_order`.
  - Inspecting a specific order (`GET /api/v1/orders/ORD-00001`) shows `ORDER_SHIPPED` (seq 5) arriving before `PAYMENT_AUTHORIZED` (seq 2).
- **How to Reproduce:**
  1. Produce 30 orders (`150` events) with interleaved lifecycle steps:
     ```bash
     docker compose run --rm producer --orders 30 --events-per-order 5
     ```
  2. Query the metrics endpoint and inspect an affected order ID:
     ```bash
     curl -s http://localhost:8000/api/v1/metrics | python3 -m json.tool
     curl -s http://localhost:8000/api/v1/orders/ORD-00001 | python3 -m json.tool
     ```

---

## Defect 3: Blocking Retries on HTTP 429 & Rebalance Storms

- **Where to look:** `consumer/partner_client.py` (`PartnerAPIClient.send_order_event`) and `consumer/worker.py` (`OrderSyncConsumerService.run`)
- **Mechanism:** When the partner API returns `HTTP 429`, worker threads execute `time.sleep()` with exponential backoff (`1.5s`, `3s`, `6s`, `12s`...). Meanwhile, the consumer's main thread blocks waiting for the batch to finish before calling `consumer.consume()` again. When this stall exceeds `CONSUMER_MAX_POLL_INTERVAL_MS` (`15000ms`), Kafka's group coordinator assumes the consumer is dead and revokes its partitions.
- **Expected Symptoms:**
  - Consumer logs show `Partner API returned HTTP 429; blocking thread for retry backoff`.
  - Followed by `Batch processing stalled; returning to poll loop with uncompleted tasks`.
  - Followed by `Kafka partitions revoked (rebalance triggered)` and `Kafka partitions assigned` oscillation across `consumer-1` and `consumer-2`.
  - Duplicate deliveries (`duplicate_events > 0`) occur when revoked partitions are reassigned while old threads are still sleeping/retrying.
- **How to Reproduce:**
  1. Produce a burst backlog of 100 orders (`500` events):
     ```bash
     docker compose run --rm producer --orders 100 --events-per-order 5
     ```
  2. Watch consumer logs for rebalance warnings:
     ```bash
     docker compose logs -f consumer-1 consumer-2 | grep -E "429|stalled|revoked|assigned"
     ```

---

## Defect 4: Uncoordinated Per-Thread Rate Limiters

- **Where to look:** `consumer/rate_limiter.py` and `consumer/worker.py` (`_get_thread_rate_limiter`)
- **Mechanism:** Each worker thread lazily instantiates its own `TokenBucketRateLimiter` configured with `PARTNER_RATE_LIMIT_RPS` (`10.0`). Because `consumer-1` and `consumer-2` each spawn 4 worker threads, there are 8 independent rate limiters—each believing it owns the entire `10 RPS` quota.
- **Expected Symptoms:**
  - Consumer logs show 8 distinct `Initialized independent thread-local rate limiter` entries (`consumer-1:order-worker_0` through `consumer-2:order-worker_3`), each set to `configured_rps=10.0`.
  - Even though every consumer thread respects its local limiter, the partner API receives bursts up to `8 × 10 = 80 RPS` and rejects the excess with `HTTP 429`.
  - `GET /api/v1/metrics` shows a high `rejected_429` count immediately after any backlog is produced.
- **How to Reproduce:**
  1. Reset metrics and produce 40 orders (`200` events):
     ```bash
     curl -s -X POST http://localhost:8000/api/v1/reset
     docker compose run --rm producer --orders 40 --events-per-order 5
     ```
  2. Check `rejected_429` in `GET /api/v1/metrics` and grep for `rate limiter` in the consumer logs:
     ```bash
     docker compose logs consumer-1 consumer-2 | grep "rate limiter"
     curl -s http://localhost:8000/api/v1/metrics | python3 -m json.tool
     ```
