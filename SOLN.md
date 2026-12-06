## Goal Introduction

You are refactoring a Python Kafka consumer (`order-sync-group`) that syncs order events to a partner API so it handles load safely without premature offset commits, out-of-order per-order events, blocking HTTP `429` (Too Many Requests) stalls, or multiplied rate-limit quotas. To keep the recording strong, reproduce each issue first, explain why each choice beats realistic alternatives, build the code live rather than pasting completed blocks, keep starting files free of task-revealing comments, disable IDE AI tab-completion before recording, and verify the result with tests and `/api/v1/metrics`.

---

## 1. 50-Minute Recording Plan (42 Min Active + 8 Min Buffer)

| Time Window | Segment | Duration | What to Do & Keep Sharp |
| --- | --- | --- | --- |
| **0:00 – 04:00** | **1. Baseline & Reproduction** | 4 min | Start the stack, send backlog/load traffic, and inspect `/api/v1/metrics` to show the live bugs before coding.

 |
| **04:00 – 13:00** | **2. Fix 1: Contiguous Manual Commits** | 9 min | Disable auto-commit, add `_state_lock` + `_in_flight`/`_completed`/`_committed`, write `_commit_safe_offsets()` and `_on_revoke()`, and explain why contiguous + in-flight gating beats auto-commit or per-message commits.

 |
| **13:00 – 21:00** | **3. Fix 2: Per-Order Lane Affinity** | 8 min | Add `PendingWork`, `num_lanes` `PriorityQueue`s + lane threads, and `hash(order_id) % num_lanes` routing; explain why lane affinity beats both a single queue and an unordered thread pool.

 |
| **21:00 – 29:00** | **4. Fix 3: Non-Blocking 429 Deferral** | 8 min | Raise `RateLimitedError(retry_after_sec)` in `consumer/partner_client.py`, defer via `not_before` in `_lane_loop()` / `_execute_work()`, and keep `consumer.poll(timeout=0.2)` tight in `run()`.

 |
| **29:00 – 36:00** | **5. Fix 4: Shared Replica Rate Limiter** | 7 min | Implement `TokenBucketRateLimiter` (`_refill_locked`, `try_acquire`, bounded `acquire`) in `consumer/rate_limiter.py` and share one instance scaled to `partner_rate_limit_rps / replica_count` in `__init__`.

 |
| **36:00 – 42:00** | **6. Verification & Epilogue** | 6 min | Run `pytest tests/test_manual_commits.py -v` and `make test`, check `/api/v1/metrics`, and wrap up with trade-offs and limitations.

 |
| **42:00 – 50:00** | **Buffer** | 8 min | Absorbs slower typing, extra explanation, or a quick re-run without rushing the finish.

 |

---

## 2. Issue 1: Premature Kafka Offset Commits

* **How to reproduce before fixing:** Keep `enable.auto.commit=True`, start sending order events, slow down or stop (`Ctrl+C` / kill) the consumer while events are still in flight or retrying, then restart and inspect `/api/v1/metrics` (`accepted_events`) and logs. Kafka's background timer commits offsets past unfinished work, skipping events after restart.
* **Why our fix beats alternatives:** Auto-commit risks silent data loss on crashes or restarts; committing non-contiguous offsets or committing past active/retrying offsets risks skipping lower unfinished events.
* **How to confirm it is fixed:** Run `pytest tests/test_manual_commits.py -v`, repeat the crash/restart test on a live run, and check `/api/v1/metrics` to confirm unfinished offsets replay instead of disappearing.

### Code (`consumer/worker.py`)

```python
from collections import defaultdict
import threading
from confluent_kafka import Consumer, KafkaException, TopicPartition


# Lock so the poll loop, worker threads, and rebalance callbacks don't step on each other's offset sets
self._state_lock = threading.Lock()

# Messages currently queued, running, or waiting to retry; we never commit past the lowest one here
self._in_flight: dict[tuple[str, int], set[int]] = defaultdict(set)

# Messages that finished; some may finish out of order while an earlier one is still running
self._completed: dict[tuple[str, int], set[int]] = defaultdict(set)

# Highest offset in an unbroken sequence that we have already committed (-1 means none yet)
self._committed: dict[tuple[str, int], int] = {}

# Turn off auto-commit so Kafka doesn't mark unfinished messages as done on a timer
self.consumer = Consumer({
    "bootstrap.servers": settings.kafka_bootstrap_servers,
    "group.id": settings.kafka_group_id,
    "client.id": settings.consumer_client_id,
    "auto.offset.reset": settings.kafka_auto_offset_reset,
    "enable.auto.commit": False,
    "max.poll.interval.ms": settings.consumer_max_poll_interval_ms,
    "session.timeout.ms": settings.consumer_session_timeout_ms,
    "on_assign": self._on_assign,
    "on_revoke": self._on_revoke,
})


def _track_in_flight(self, topic: str, partition: int, offset: int) -> None:
    # Mark this message as active as soon as we take it in
    with self._state_lock:
        self._in_flight[(topic, partition)].add(offset)


def _mark_completed(self, topic: str, partition: int, offset: int) -> None:
    # This message is done, so move it from in-flight to completed
    with self._state_lock:
        key = (topic, partition)
        self._in_flight[key].discard(offset)
        self._completed[key].add(offset)


def _discard_uncommitted_state(self, topic: str, partition: int) -> None:
    # Clean up local tracking when Kafka takes this partition back during a rebalance
    with self._state_lock:
        key = (topic, partition)
        self._in_flight.pop(key, None)
        self._completed.pop(key, None)
        self._committed.pop(key, None)


def _on_revoke(self, consumer, partitions) -> None:
    # Save whatever contiguous progress is safe before handing the partition to another consumer
    self._commit_safe_offsets(synchronous=True)
    for tp in partitions:
        self._discard_uncommitted_state(tp.topic, tp.partition)


def _commit_safe_offsets(self, synchronous: bool = False) -> None:
    offsets_to_commit: list[TopicPartition] = []

    with self._state_lock:
        all_keys = set(self._completed.keys()) | set(self._in_flight.keys())
        for topic, partition in sorted(all_keys):
            key = (topic, partition)
            done = self._completed[key]
            inflight = self._in_flight[key]

            # Nothing at or above the lowest in-flight offset can be committed yet
            min_inflight = min(inflight) if inflight else None
            last_committed = self._committed.get(key, -1)

            contiguous = last_committed
            for off in sorted(done):
                if off <= last_committed:
                    continue
                # Stop if there is a missing offset so we never skip a gap
                if off != contiguous + 1:
                    break
                # Stop before any offset still in-flight so a crash replays unfinished work
                if min_inflight is not None and off >= min_inflight:
                    break
                contiguous = off

            if contiguous > last_committed:
                # Keep only finished offsets higher than what we just committed
                self._completed[key] = {o for o in done if o > contiguous}
                self._committed[key] = contiguous

                # Kafka expects the next offset to read after a restart (contiguous + 1)
                offsets_to_commit.append(
                    TopicPartition(topic, partition, contiguous + 1)
                )

    if offsets_to_commit:
        try:
            # Wait for commit confirmation on revoke/shutdown; otherwise let it run async
            self.consumer.commit(offsets=offsets_to_commit, asynchronous=not synchronous)
        except KafkaException as exc:
            self.logger.warning("Failed to commit safe offsets %s: %s", offsets_to_commit, exc)

```

---

## 3. Issue 2: Out-of-Order Event Delivery per `order_id`

* **How to reproduce before fixing:** With messages routed into an unordered pool, send sequential events (`seq=1`, `seq=2`, `seq=3`) for the same `order_id` under load or varying latency, then check `/api/v1/metrics`. Faster threads can finish a later event before an earlier one, causing `GAP_DETECTED` or `OUT_OF_ORDER` errors.
* **Why our fix beats alternatives:** A single global queue keeps ordering simple but bottlenecks parallelism across independent orders; a flat pool maximizes parallelism but breaks per-order sequence order.
* **How to confirm it is fixed:** Send sequential events for the same `order_id` alongside other orders, then check `/api/v1/metrics` to confirm sequence errors (`GAP_DETECTED` / `OUT_OF_ORDER`) drop to zero while separate orders still run across lanes.

### Code (`consumer/worker.py`)

```python
from dataclasses import dataclass, field
import queue
import threading
import time


@dataclass(order=True)
class PendingWork:
    # Run earliest-due items first; if due at the same time, run in arrival order (seq)
    not_before: float
    seq: int
    topic: str = field(compare=False)
    partition: int = field(compare=False)
    offset: int = field(compare=False)
    order_id: str = field(compare=False)
    payload: dict = field(compare=False)
    attempts: int = field(compare=False, default=0)


# Set up lanes and one worker thread per lane so same-order events don't race
self.num_lanes = getattr(settings, "worker_lanes", 4)
self._lane_queues: list[queue.PriorityQueue[PendingWork]] = [
    queue.PriorityQueue() for _ in range(self.num_lanes)
]
self._seq_counter = 0
self._seq_lock = threading.Lock()
self._lane_threads: list[threading.Thread] = []

for lane_idx in range(self.num_lanes):
    # A single thread per lane means items in that lane run strictly one after another
    t = threading.Thread(
        target=self._lane_loop,
        args=(lane_idx,),
        name=f"order-lane-{lane_idx}",
        daemon=True,
    )
    t.start()
    self._lane_threads.append(t)


def _lane_for_order(self, order_id: str) -> int:
    # Always pick the same lane for the same order_id
    return hash(order_id) % self.num_lanes


def _next_seq(self) -> int:
    # Give each queued item an increasing number so arrival order is preserved on ties
    with self._seq_lock:
        self._seq_counter += 1
        return self._seq_counter


def _enqueue_order_work(
    self,
    topic: str,
    partition: int,
    offset: int,
    order_id: str,
    payload: dict,
    not_before: float | None = None,
    attempts: int = 0,
) -> None:
    # Track the offset as in-flight the first time we queue it
    if attempts == 0 and not_before is None:
        self._track_in_flight(topic, partition, offset)

    lane_idx = self._lane_for_order(order_id)
    item = PendingWork(
        not_before=not_before if not_before is not None else time.monotonic(),
        seq=self._next_seq(),
        topic=topic,
        partition=partition,
        offset=offset,
        order_id=order_id,
        payload=payload,
        attempts=attempts,
    )
    self._lane_queues[lane_idx].put(item)

```

---

## 4. Issue 3: Blocking HTTP `429` Retries & Poll Loop Stalls

* **How to reproduce before fixing:** Send enough traffic to `:8000` to trigger HTTP `429` ("Too Many Requests") responses while worker threads sleep during backoff. Watch consumer logs: delayed `consumer.poll()` calls past `max.poll.interval.ms` can cause Kafka to treat the consumer as stalled and trigger partition rebalances.
* **Why our fix beats alternatives:** Long inline `time.sleep()` inside worker calls is simple to write but blocks threads and starves Kafka polling; failing immediately on `429` drops transient rate-limited events.
* **How to confirm it is fixed:** Trigger `429` responses under load again and inspect consumer logs and `/api/v1/metrics` (`rejected_429` and `accepted_events`) to verify items are deferred via `not_before` without freezing worker threads or causing rebalances.

### Code (`consumer/partner_client.py` & `consumer/worker.py`)

In `consumer/partner_client.py`:

```python
class RateLimitedError(Exception):
    # Carries how many seconds to wait before retrying so the caller can schedule it later
    def __init__(self, retry_after_sec: float = 1.0, message: str = "HTTP 429 rate limited") -> None:
        super().__init__(message)
        # Keep a small floor (0.05s) so we don't spin tightly if Retry-After is tiny or missing
        self.retry_after_sec = max(0.05, float(retry_after_sec))


# Inside PartnerAPIClient.send_order_event(...) when status_code == 429:
# Read Retry-After if provided, defaulting to 0.5s, and raise RateLimitedError instead of sleeping long
retry_after_header = response.headers.get("Retry-After")
try:
    retry_after = float(retry_after_header) if retry_after_header else 0.5
except ValueError:
    retry_after = 0.5
raise RateLimitedError(retry_after_sec=retry_after)

```

In `consumer/worker.py`:

```python
def _lane_loop(self, lane_idx: int) -> None:
    q = self._lane_queues[lane_idx]

    while not self._stop_event.is_set() or not q.empty():
        try:
            # Short timeout lets the thread notice shutdown quickly
            item = q.get(timeout=0.1)
        except queue.Empty:
            continue

        now = time.monotonic()
        if item.not_before > now:
            # Not time to run this item yet: put it back and take a short nap
            q.put(item)
            time.sleep(min(0.05, item.not_before - now))
            continue

        try:
            self._execute_work(item)
        finally:
            q.task_done()


def _execute_work(self, item: PendingWork) -> None:
    # Only wait briefly for a rate-limit token so we don't stall the thread
    if not self.rate_limiter.acquire(max_wait_sec=0.25):
        self._enqueue_order_work(
            topic=item.topic,
            partition=item.partition,
            offset=item.offset,
            order_id=item.order_id,
            payload=item.payload,
            not_before=time.monotonic() + 0.1,
            attempts=item.attempts,
        )
        return

    try:
        self.partner_client.send_order_event(item.payload)
    except RateLimitedError as exc:
        # Schedule a later retry via not_before so the thread stays free for other work
        next_attempts = item.attempts + 1
        defer_until = time.monotonic() + exc.retry_after_sec
        self.logger.info(
            "429 on order_id=%s offset=%d (attempt %d); deferring %.2fs",
            item.order_id,
            item.offset,
            next_attempts,
            exc.retry_after_sec,
        )
        self._enqueue_order_work(
            topic=item.topic,
            partition=item.partition,
            offset=item.offset,
            order_id=item.order_id,
            payload=item.payload,
            not_before=defer_until,
            attempts=next_attempts,
        )
        return

    # Only mark complete after the partner API accepts the event
    self._mark_completed(item.topic, item.partition, item.offset)

```

---

## 5. Issue 4: Uncoordinated Per-Thread Rate Limiters (Quota Multiplication)

* **How to reproduce before fixing:** Run a burst of events when each thread has its own rate limiter set to the full `partner_rate_limit_rps` across multiple lanes or replicas, then check `/api/v1/metrics`. Total outbound requests multiply past the quota and cause heavy `rejected_429` spikes.
* **Why our fix beats alternatives:** Per-thread limiters at full RPS over-send by `threads × replicas`; relying purely on `429` retries wastes quota and adds retry delay.
* **How to confirm it is fixed:** Run the same load with one shared `TokenBucketRateLimiter` per replica set to `partner_rate_limit_rps / replica_count`, then check `/api/v1/metrics` to confirm requests stay paced inside quota with steady `accepted_events` and far fewer `429` bursts.

### Code (`consumer/rate_limiter.py` & `consumer/worker.py`)

In `consumer/rate_limiter.py`:

```python
import threading
import time


class TokenBucketRateLimiter:
    def __init__(self, rate_per_sec: float, capacity: float | None = None) -> None:
        # Lock keeps token math safe when multiple lane threads share this bucket
        self._lock = threading.Lock()
        self.rate_per_sec = max(0.0, float(rate_per_sec))
        self.capacity = float(capacity) if capacity is not None else max(1.0, self.rate_per_sec)
        self._tokens = self.capacity
        # monotonic() won't jump backward/forward if system time adjusts
        self._last_refill = time.monotonic()

    def _refill_locked(self, now: float) -> None:
        # Add tokens based on time passed, up to max bucket capacity
        elapsed = max(0.0, now - self._last_refill)
        self._last_refill = now
        if self.rate_per_sec > 0.0 and elapsed > 0.0:
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate_per_sec)

    def try_acquire(self, tokens: float = 1.0) -> bool:
        # Take tokens right now if available; otherwise return False immediately
        now = time.monotonic()
        with self._lock:
            self._refill_locked(now)
            if self._tokens >= tokens:
                self._tokens -= tokens
                return True
            return False

    def acquire(self, tokens: float = 1.0, max_wait_sec: float = 0.25) -> bool:
        # Wait up to max_wait_sec for a token, then give up instead of hanging forever
        deadline = time.monotonic() + max(0.0, max_wait_sec)
        while True:
            now = time.monotonic()
            with self._lock:
                self._refill_locked(now)
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return True
                deficit = tokens - self._tokens
                wait_for = deficit / self.rate_per_sec if self.rate_per_sec > 0.0 else 0.05

            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return False
            time.sleep(min(0.02, wait_for, remaining))

```

In `consumer/worker.py`:

```python
# Share one limiter across all lanes on this replica using its slice of the total RPS budget
replica_count = max(1, int(getattr(settings, "consumer_replicas", 1)))
replica_rps = float(settings.partner_rate_limit_rps) / replica_count
bucket_capacity = max(1.0, replica_rps)
self.rate_limiter = TokenBucketRateLimiter(rate_per_sec=replica_rps, capacity=bucket_capacity)


def run(self) -> None:
    self.consumer.subscribe([self.topic])
    try:
        while not self._stop_event.is_set():
            # Poll every 0.2s so Kafka always sees we're alive and won't rebalance us
            msg = self.consumer.poll(timeout=0.2)
            if msg is None:
                self._commit_safe_offsets(synchronous=False)
                continue
            if msg.error():
                self._handle_kafka_error(msg.error())
                continue

            order_id = self._extract_order_id(msg)
            payload = self._decode_payload(msg)
            self._enqueue_order_work(
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                order_id=order_id,
                payload=payload,
            )
            self._commit_safe_offsets(synchronous=False)
    finally:
        # Stop cleanly: finish queued items, wait briefly for threads, flush commits, close consumer
        self._stop_event.set()
        for q in self._lane_queues:
            q.join()
        for t in self._lane_threads:
            t.join(timeout=2.0)
        self._commit_safe_offsets(synchronous=True)
        self.consumer.close()

```

---

## 6. Unit Test (`tests/test_manual_commits.py`)

```python
from collections import defaultdict
import logging
import threading
from unittest.mock import MagicMock

from confluent_kafka import TopicPartition

from consumer.worker import OrderSyncConsumerService


def _make_service_for_commit_tests() -> tuple[OrderSyncConsumerService, MagicMock]:
    # Skip __init__ so we can test offset commit rules without starting Kafka or background threads
    service = OrderSyncConsumerService.__new__(OrderSyncConsumerService)
    service.logger = logging.getLogger("test.order_sync_consumer")
    service._state_lock = threading.Lock()
    service._in_flight = defaultdict(set)
    service._completed = defaultdict(set)
    service._committed = {}

    mock_consumer = MagicMock()
    service.consumer = mock_consumer
    return service, mock_consumer


def test_out_of_order_completion_holds_until_earlier_offset_finishes() -> None:
    service, mock_consumer = _make_service_for_commit_tests()
    topic = "order-events"
    partition = 0

    service._track_in_flight(topic, partition, 10)
    service._track_in_flight(topic, partition, 11)
    service._track_in_flight(topic, partition, 12)

    # Offset 11 finished first, but offset 10 is still running—don't commit yet
    service._mark_completed(topic, partition, 11)
    service._commit_safe_offsets(synchronous=False)

    mock_consumer.commit.assert_not_called()
    assert service._committed.get((topic, partition), -1) == -1

    # Now 10 and 12 are done too; 10..12 is a clean streak so next offset is 13
    service._mark_completed(topic, partition, 10)
    service._mark_completed(topic, partition, 12)
    service._commit_safe_offsets(synchronous=False)

    mock_consumer.commit.assert_called_once_with(
        offsets=[TopicPartition(topic, partition, 13)],
        asynchronous=True,
    )
    assert service._committed[(topic, partition)] == 12
    assert service._completed[(topic, partition)] == set()


def test_gap_in_completed_offsets_blocks_later_contiguous_commit() -> None:
    service, mock_consumer = _make_service_for_commit_tests()
    topic = "order-events"
    partition = 1

    # Offset 10 is still running and offset 11 is missing, so offset 12 cannot be committed
    service._track_in_flight(topic, partition, 10)
    service._mark_completed(topic, partition, 12)
    service._commit_safe_offsets(synchronous=False)

    mock_consumer.commit.assert_not_called()
    assert service._committed.get((topic, partition), -1) == -1
    assert service._completed[(topic, partition)] == {12}


def test_on_revoke_flushes_safe_offsets_synchronously_and_clears_state() -> None:
    service, mock_consumer = _make_service_for_commit_tests()
    topic = "order-events"
    partition = 0

    service._track_in_flight(topic, partition, 0)
    service._track_in_flight(topic, partition, 1)
    service._track_in_flight(topic, partition, 2)

    service._mark_completed(topic, partition, 0)
    service._mark_completed(topic, partition, 1)

    revoked_tp = [TopicPartition(topic, partition)]
    service._on_revoke(mock_consumer, revoked_tp)

    # Flush safe offsets (0 and 1 -> next offset 2) before clearing local state
    mock_consumer.commit.assert_called_once_with(
        offsets=[TopicPartition(topic, partition, 2)],
        asynchronous=False,
    )
    assert (topic, partition) not in service._in_flight
    assert (topic, partition) not in service._completed
    assert (topic, partition) not in service._committed

```

---

## 7. Epilogue: Summary, Trade-Offs & Limitations

* **What we solved:** We prevented premature offset commits across crashes and rebalances, kept events for the same `order_id` sequential within each lane while processing separate orders concurrently, deferred `429` retries via `not_before` without freezing worker threads or `consumer.poll()`, and shared one `TokenBucketRateLimiter` per replica (`partner_rate_limit_rps / replica_count`) instead of multiplying quota across threads.
* **How we know it works:** Our unit and integration tests plus `/api/v1/metrics` show zero sequence anomalies (`GAP_DETECTED` / `OUT_OF_ORDER`), smooth `429` handling without poll stalls, and safe offset progression.
* **What to keep in mind:** One busy `order_id` can still skew a single lane, `replica_count` must match actual running group replicas so aggregate RPS stays within quota, and events that keep failing indefinitely should eventually go to a dead-letter queue or alert rather than retrying forever.