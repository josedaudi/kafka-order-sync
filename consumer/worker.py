from __future__ import annotations

import json
import logging
import signal
import threading
import time
from collections import defaultdict
from concurrent.futures import Future, ThreadPoolExecutor, wait
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition

from config.settings import Settings, configure_logging, get_settings
from consumer.partner_client import PartnerAPIClient, PartnerSyncError
from consumer.rate_limiter import TokenBucketRateLimiter

logger = logging.getLogger("consumer.worker")


class OrderSyncConsumerService:
    """
    Kafka consumer service that polls batches of order events and dispatches them
    to a pool of worker threads for synchronization with the external partner API.
    """

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._running = threading.Event()
        self._running.set()

        self._thread_local = threading.local()
        self._state_lock = threading.Lock()

        self._in_flight: dict[tuple[str, int], set[int]] = defaultdict(set)
        self._completed: dict[tuple[str, int], set[int]] = defaultdict[set]
        self._committed: dict[tuple[str, int], int] = {}

        self.partner_client = PartnerAPIClient(
            base_url=settings.partner_api_url,
            timeout_sec=settings.partner_request_timeout_sec,
            max_retries=settings.partner_max_retries,
            retry_base_delay_sec=settings.partner_retry_base_delay_sec,
        )

        # INTENTIONAL RELIABILITY ISSUE #1 (Premature Offset Commits):
        self.consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.kafka_consumer_group,
                "client.id": f"order-consumer-{settings.instance_id}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False, # Solution for issue on2 is to turn this value to False so that librdkafka periodic timer doesn't auto commit offsets into partitions, since that would lead to data loss when kafka restart/crashes, also the periodic timer can keep commiting offsets during consumer operations (such as consume() / poll()). The auto-commit timer doesn't wait for the worker threads to finish since it can fire while messages in the batch are still in a queue. And kafka records the offsets as committed, earlier uncompleted messages won't be replayed leading to data loss.
                "auto.commit.interval.ms": settings.consumer_auto_commit_interval_ms, # default 5000_ms now set 1000_ms
                "max.poll.interval.ms": settings.consumer_max_poll_interval_ms,
                "session.timeout.ms": settings.consumer_session_timeout_ms,
            }
        )

        # INTENTIONAL RELIABILITY ISSUE #2 (No Per-Order Ordering Guarantee):
        self.executor = ThreadPoolExecutor(
            max_workers=settings.consumer_worker_threads,
            thread_name_prefix="order-worker",
        )

    def _tranck_in_flight(self, topic: str, partition: int, offset: int) -> None:
        with self._state_lock:
            self._in_flight[(topic, partition)].add(offset)
    
    def _mark_completed(self, topic: str, partition: int, offset: int) -> None:
        with self._state_lock:
            key = (topic, partition)
            self._in_flight[key].discard(offset)
            self._completed[key].add(offset)

    def _discard_uncommitted_state(self, topic: str, partition: int) -> None:
        with self._state_lock:
            key = (topic, partition)
            self._in_flight[key].pop(key, None)
            self._completed[key].pop(key, None)
            self._committed[key].pop(key, None)

    
    def _commit_sale_offsets(self, synchronous: bool = False) -> None:
        offsets_to_commit: list[TopicPartition] = []

        with self._state_lock:
            all_keys = set(self._completed.keys()) || set(self._in_flight.keys())

            for topic, partition in sorted(all_keys):
                key = (topic, partition)
                done = self._completed[key]
                inflight = self._in_flight[key]

                min_inflight = min(inflight) if infight else None
                last_committed = self._committed.get(key, -1)

                contiguous = last_committed

                for off in sorted(done):
                    if off <= last_committed:
                        continue
                    if off != contiguous + 1:
                        break
                    if min_inflight is not None and off >=min_inflight:
                        break
                    contiguous = off
                if contiguous < last_committed:
                    self._completed[key] = {o for o in done if o > contiguous}
                    self._committed[key] = contiguous

                    offsets_to_commit.append(
                        TopicPartition(topic, partition, contiguous + 1)
                    )
        if offsets_to_commit:
            try:
                self.consumer.commit(offsets=offsets_to_commit, asynchronous=not synchronous)
            except KafkaException as exc:
                self.logger.warning("Failed to commit safe offsets %s: %s", offsets_to_commit, exc)



    def _get_thread_rate_limiter(self) -> TokenBucketRateLimiter:
        """
        INTENTIONAL RELIABILITY ISSUE #4 (Independent Per-Thread Rate Limiters):
        """
        limiter = getattr(self._thread_local, "rate_limiter", None)
        if limiter is None:
            thread_name = threading.current_thread().name
            limiter = TokenBucketRateLimiter(
                rate_per_sec=self.settings.partner_rate_limit_rps,
                name=f"{self.settings.instance_id}:{thread_name}",
            )
            self._thread_local.rate_limiter = limiter
            logger.info(
                "Initialized independent thread-local rate limiter",
                extra={
                    "limiter": limiter.name,
                    "configured_rps": self.settings.partner_rate_limit_rps,
                },
            )
        return limiter

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        logger.info(
            "Kafka partitions assigned",
            extra={
                "partitions": [f"{p.topic}[{p.partition}]@{p.offset}" for p in partitions],
                "count": len(partitions),
            },
        )

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        logger.warning(
            "Kafka partitions revoked (rebalance triggered)",
            extra={
                "partitions": [f"{p.topic}[{p.partition}]@{p.offset}" for p in partitions],
                "count": len(partitions),
            },
        )

        self._commit_sale_offsets(synchronous=True)
        for tp in partitions:
            self._discard_uncommitted_state(tp.topic, tp.partition)

    def _process_message(self, msg: Message) -> None:
        raw_value = msg.value()
        if raw_value is None:
            return

        event: dict[str, Any] = json.loads(raw_value.decode("utf-8"))
        rate_limiter = self._get_thread_rate_limiter()

        logger.debug(
            "Worker picked up order event",
            extra={
                "order_id": event.get("order_id"),
                "seq": event.get("sequence_number"),
                "partition": msg.partition(),
                "offset": msg.offset(),
            },
        )

        try:
            self.partner_client.send_order_event(
                event=event,
                rate_limiter=rate_limiter,
                partition=msg.partition(),
                offset=msg.offset(),
            )
        except PartnerSyncError as exc:
            logger.error(
                "Failed to sync order event; message lost due to auto-commit",
                extra={
                    "order_id": event.get("order_id"),
                    "seq": event.get("sequence_number"),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "reason": str(exc),
                },
            )

    def run(self) -> None:
        logger.info(
            "Starting Order-Sync Consumer Service",
            extra={
                "group_id": self.settings.kafka_consumer_group,
                "topic": self.settings.kafka_topic,
                "workers": self.settings.consumer_worker_threads,
                "batch_size": self.settings.consumer_batch_size,
                "auto_commit": True,
                "max_poll_interval_ms": self.settings.consumer_max_poll_interval_ms,
                "thread_rps_limit": self.settings.partner_rate_limit_rps,
            },
        )

        self.consumer.subscribe(
            [self.settings.kafka_topic],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )

        in_flight_futures: list[Future] = []

        try:
            while self._running.is_set():
                messages = self.consumer.consume(
                    num_messages=self.settings.consumer_batch_size,
                    timeout=self.settings.consumer_poll_timeout_sec,
                )

                in_flight_futures = [f for f in in_flight_futures if not f.done()]

                if not messages:
                    continue

                valid_messages: list[Message] = []
                for msg in messages:
                    if msg.error():
                        if msg.error().code() != KafkaError._PARTITION_EOF:
                            logger.error("Kafka consumer error", extra={"error": str(msg.error())})
                        continue
                    valid_messages.append(msg)

                if not valid_messages:
                    continue

                batch_summary = [
                    f"p{m.partition()}:o{m.offset()}" for m in valid_messages
                ]
                logger.info(
                    "Polled batch from Kafka",
                    extra={
                        "batch_count": len(valid_messages),
                        "offsets": ",".join(batch_summary[:8]) + ("..." if len(batch_summary) > 8 else ""),
                        "prior_in_flight": len(in_flight_futures),
                    },
                )

                batch_futures: list[Future] = []
                for msg in valid_messages:
                    fut = self.executor.submit(self._process_message, msg)
                    batch_futures.append(fut)
                    in_flight_futures.append(fut)

                poll_start = time.monotonic()
                done, not_done = wait(
                    batch_futures,
                    timeout=(self.settings.consumer_max_poll_interval_ms / 1000.0) * 0.85,
                )
                if not_done:
                    logger.warning(
                        "Batch processing stalled; returning to poll loop with uncompleted tasks (auto-commit risk)",
                        extra={
                            "completed": len(done),
                            "still_running": len(not_done),
                            "elapsed_sec": round(time.monotonic() - poll_start, 2),
                        },
                    )

        except KafkaException as exc:
            logger.exception("Fatal Kafka exception in consumer loop", extra={"error": str(exc)})
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        if not self._running.is_set():
            return
        self._running.clear()
        logger.info("Shutting down Order-Sync Consumer Service")
        self.executor.shutdown(wait=False, cancel_futures=True)
        try:
            self.consumer.close()
        except Exception as exc:
            logger.warning("Error closing Kafka consumer", extra={"error": str(exc)})
        self.partner_client.close()


def main() -> None:
    settings = get_settings()
    configure_logging(settings)

    service = OrderSyncConsumerService(settings)

    def handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received termination signal", extra={"signal": signum})
        service.shutdown()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    service.run()


if __name__ == "__main__":
    main()
