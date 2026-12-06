The updated architecture documentation below consolidates the finalized design, visual Mermaid diagrams, module responsibilities, and failure-to-fix mappings for the `order-sync-group` Kafka consumer.

---

## 1. System & Container Topology

The system ingests order events via an Apache Kafka (KRaft) topic (`order-events`), processes them through a Python 3.12 consumer group (`order-sync-group`), and delivers them to a FastAPI mock partner API.

```mermaid
flowchart LR
    subgraph Env["Docker / Local Environment"]
        Prod["produce_backlog.py<br/>keyed by order_id"] -->|publish order-events| Kafka[("Kafka KRaft<br/>order-events topic")]

        subgraph CG["Consumer Group: order-sync-group"]
            C1["Consumer Instance 1<br/>Poll loop + Order lanes + Shared limiter + Manual commits"]
            C2["Consumer Instance 2<br/>Poll loop + Order lanes + Shared limiter + Manual commits"]
        end

        Kafka -->|consume| C1
        Kafka -->|consume| C2

        API["FastAPI Mock Partner API :8000<br/>Sequence check GAP / OUT_OF_ORDER<br/>Rate limit HTTP 429 + Retry-After<br/>Metrics /api/v1/metrics"]

        C1 -->|POST events and GET metrics| API
        C2 -->|POST events and GET metrics| API
    end

```

---

## 2. Codebase Map & Module Responsibilities

* **`partner_api/app.py`:** Mock partner service exposing `/health`, `POST /api/v1/orders/events`, and `GET /api/v1/metrics`. Simulates processing latency jitter, validates ascending `sequence_number` per `order_id`, enforces a global requests-per-second (RPS) quota with `HTTP 429`, and records acceptance/rejection metrics.
* **`consumer/rate_limiter.py` (`TokenBucketRateLimiter`):** Thread-safe token bucket paced by `rate_per_sec` and `capacity` using monotonic time (`time.monotonic()`) and a `threading.Lock`. Supports non-blocking `try_acquire()` and bounded `acquire(..., max_wait_sec)` to prevent open-ended thread stalls.
* **`consumer/partner_client.py` (`PartnerAPIClient`):** Dispatches HTTP payloads to the partner API. Caps inline `429` backoffs and raises `RateLimitedError(retry_after_sec)` when longer delays are required so worker threads do not stall the consumer poll loop.
* **`consumer/worker.py` (`OrderSyncConsumerService`):** Orchestrates `confluent_kafka.Consumer`, partition lifecycle callbacks (`_on_assign`, `_on_revoke`), a single shared `TokenBucketRateLimiter` per replica, deterministic `order_id` worker lanes, retry re-queueing, and contiguous manual offset commits.
* **`produce_backlog.py` & `Makefile`:** Generates multi-event order streams keyed by `order_id` and provides `make up`, `make produce-backlog`, `make test`, and `make down` operational workflows.
* **`tests/`:** Automated unit and integration tests verifying sequence preservation, rate quota compliance, retry deferral, and crash/restart durability.

---

## 3. Architectural Comparison: Legacy Anti-Patterns vs. Refactored Design

### Legacy Flow ("Before")

Four interacting defects caused data loss, sequence violations, quota breaches, and consumer group instability:

```mermaid
flowchart TD
    Poll["consumer.consume<br/>enable.auto.commit=True"] -->|timer commits early| EarlyCommit["Offsets committed while<br/>queued, retrying, or failing"]

    Poll --> FlatPool["Flat ThreadPoolExecutor<br/>no per-order affinity"]

    FlatPool --> T1["Worker Thread A<br/>ORD-1 seq=2"]
    FlatPool --> T2["Worker Thread B<br/>ORD-1 seq=1"]

    T1 --> PerThreadRL1["Own TokenBucketRateLimiter<br/>full RPS quota"]
    T2 --> PerThreadRL2["Own TokenBucketRateLimiter<br/>full RPS quota"]

    PerThreadRL1 -->|threads x replicas over quota| API429["HTTP 429 Too Many Requests"]
    PerThreadRL2 --> API429

    API429 -->|blocking sleep in worker| Stall["Batch futures stay unresolved<br/>wait stalls poll loop"]
    Stall -->|exceeds max.poll.interval.ms| Rebalance["_on_revoke and Rebalance Storm"]

```

### Refactored Flow ("After")

Decouples polling, pacing, per-order execution, and offset advancement:

```mermaid
flowchart TD
    PollLoop["consumer.consume(timeout=0.2)<br/>enable.auto.commit=False<br/>stays within max.poll.interval.ms"] --> TrackInFlight["Record offset in _in_flight[topic, part]"]

    TrackInFlight --> Router["Order Router:<br/>hash(order_id) % num_lanes"]

    Router --> L0["Lane 0 Queue (FIFO)<br/>Single lane worker"]
    Router --> L1["Lane 1 Queue (FIFO)<br/>Single lane worker"]
    Router --> LK["Lane K Queue (FIFO)<br/>Single lane worker"]

    L0 --> SharedRL["Shared TokenBucketRateLimiter<br/>(replica share of RPS + bounded wait)"]
    L1 --> SharedRL
    LK --> SharedRL

    SharedRL --> Client["PartnerAPIClient.send_order_event()"]

    Client -->|200 OK| Done["Move offset: _in_flight -> _completed"]
    Client -->|HTTP 429| RateErr["Raise RateLimitedError(retry_after_sec)<br/>Re-queue with not_before (no long sleep)"]
    RateErr --> L0

    Done --> Commit["Safe Contiguous Committer<br/>Commit contiguous offsets < min(_in_flight)<br/>and flush on _on_revoke"]

```

---

## 4. Core Architectural Mechanisms

| Reliability Issue | Root Cause in Legacy Code | Architectural Fix | Guarantees Provided |
| --- | --- | --- | --- |
| **1. Premature Offset Commits** | `enable.auto.commit=True` allowed `librdkafka` to advance offsets on a timer while messages were still queued, retrying, or failing with `PartnerSyncError`. | Disabled auto-commit (`enable.auto.commit=False`). Tracked per-partition `_in_flight`, `_completed`, and `_committed` sets, advancing only contiguous completed offsets strictly below `min(_in_flight)`. | Prevents silent data loss on crashes, restarts, or exhausted retries; flushes safe offsets cleanly during `_on_revoke`. |
| **2. Out-of-Order Events** | Messages were submitted into a flat `ThreadPoolExecutor`, allowing concurrent threads with variable API latency to deliver `seq=2` before `seq=1` for the same `order_id`. | Replaced the flat pool with `num_lanes` dedicated FIFO worker queues routed deterministically by `hash(order_id) % num_lanes`. | Guarantees strict sequential execution per `order_id` while preserving parallel throughput across distinct orders. |
| **3. Poll Loop Stalls on HTTP 429** | `PartnerAPIClient.send_order_event` executed long `time.sleep()` backoffs inside worker threads while `run()` blocked on `wait(batch_futures, ...)`, exceeding `max.poll.interval.ms`. | Capped inline sleeps and raised `RateLimitedError(retry_after_sec)`. Lane workers re-enqueue deferred retries using a `not_before` timestamp while `consume()` polls continuously. | Eliminates poll starvation, `"Batch processing stalled"` warnings, and unnecessary consumer group rebalances. |
| **4. Quota Multiplication** | `OrderSyncConsumerService` instantiated a separate `TokenBucketRateLimiter` per thread via `threading.local()`, multiplying traffic by `threads × replicas`. | Replaced `threading.local()` limiters with one shared `TokenBucketRateLimiter` per consumer instance scaled to `partner_rate_limit_rps / replica_count`. | Keeps aggregate outbound traffic bounded within the partner API's global RPS quota and minimizes `rejected_429` responses. |

---

## 5. Safe Contiguous Offset Commit Protocol

Because distinct `order_id` lanes process concurrently and individual events may defer on `HTTP 429`, higher offsets in a partition can finish before lower offsets. The committer prevents skipping unfinished work:

```mermaid
sequenceDiagram
    participant Lane as Per-Order Lane Worker
    participant State as Offset State (_in_flight / _completed)
    participant Kafka as Kafka Consumer (Manual Commit)

    Lane->>State: Mark offsets 10, 11 in _in_flight
    Note over Lane,State: Offset 11 completes first while<br/>offset 10 is deferred on a 429 retry
    Lane->>State: Offset 11 finishes -> move 11 to _completed (10 stays in _in_flight)
    State-->>Kafka: Skip commit (gap at 10 & 11 >= min_inflight)
    Lane->>State: Offset 10 succeeds -> remove 10 from _in_flight, add 10 to _completed
    State-->>Kafka: Contiguous 10..11 verified -> commit TopicPartition(..., offset=12)

```

---

## 6. Codebase Walkthrough Sequence

When reviewing or demonstrating the codebase, navigate in this order:

1. **`partner_api/app.py`:** Review the partner API contract, sequence validation rules, `429` rate limiter, and `/api/v1/metrics` counters.
2. **`consumer/rate_limiter.py`:** Inspect `TokenBucketRateLimiter` refill mechanics, `try_acquire()`, and `max_wait_sec` bounded acquisition.
3. **`consumer/partner_client.py`:** Trace `PartnerAPIClient.send_order_event()` and `RateLimitedError` propagation.
4. **`consumer/worker.py`:** Walk through `OrderSyncConsumerService.__init__`, `_lane_for_order`, `_lane_loop`, `_execute_work`, `_commit_safe_offsets`, `_on_revoke`, and `run()`.
5. **`tests/` & `Makefile`:** Inspect test coverage and run `make up`, `make produce-backlog`, `make test`, and `make down`.