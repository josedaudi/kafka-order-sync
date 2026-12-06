from __future__ import annotations

import logging
import random
import time
from typing import Any

import httpx

from consumer.rate_limiter import TokenBucketRateLimiter

logger = logging.getLogger("consumer.partner_client")


class PartnerSyncError(Exception):
    """Raised when an event cannot be synchronized to the partner API."""


class PartnerAPIClient:
    """HTTP client responsible for sending order events to the external partner API."""

    def __init__(
        self,
        base_url: str,
        timeout_sec: float,
        max_retries: int,
        retry_base_delay_sec: float,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.max_retries = max_retries
        self.retry_base_delay_sec = retry_base_delay_sec
        self._client = httpx.Client(
            base_url=self.base_url,
            timeout=httpx.Timeout(timeout_sec),
        )

    def send_order_event(
        self,
        event: dict[str, Any],
        rate_limiter: TokenBucketRateLimiter,
        partition: int,
        offset: int,
    ) -> dict[str, Any]:
        """
        Synchronizes a single order event to the partner API.

        INTENTIONAL RELIABILITY ISSUE #3 (Blocking Retries on HTTP 429):
        When the partner API responds with HTTP 429, this method retries synchronously
        using `time.sleep()` exponential backoff on the calling thread. Because the
        consumer main loop waits for the polled batch to finish before calling
        `consumer.poll()` again, slow 429 retry loops stall polling beyond
        `max.poll.interval.ms` and trigger cascading Kafka consumer group rebalances.
        """
        order_id = event["order_id"]
        seq = event["sequence_number"]
        endpoint = "/api/v1/orders/sync"

        for attempt in range(1, self.max_retries + 2):
            wait_sec = rate_limiter.acquire()
            if wait_sec > 0.05:
                logger.debug(
                    "Local rate limiter delayed request",
                    extra={
                        "limiter": rate_limiter.name,
                        "wait_ms": round(wait_sec * 1000, 1),
                        "order_id": order_id,
                        "seq": seq,
                    },
                )

            try:
                response = self._client.post(endpoint, json=event)
            except httpx.RequestError as exc:
                logger.warning(
                    "Partner API network error",
                    extra={
                        "order_id": order_id,
                        "seq": seq,
                        "attempt": attempt,
                        "error": str(exc),
                    },
                )
                if attempt > self.max_retries:
                    raise PartnerSyncError(f"Network error after {attempt} attempts: {exc}") from exc
                time.sleep(self.retry_base_delay_sec * attempt)
                continue

            if response.status_code in (200, 202):
                body = response.json()
                logger.info(
                    "Synced order event to partner",
                    extra={
                        "order_id": order_id,
                        "seq": seq,
                        "event_type": event["event_type"],
                        "partition": partition,
                        "offset": offset,
                        "http_status": response.status_code,
                        "partner_status": body.get("arrival_status"),
                        "attempt": attempt,
                    },
                )
                return body

            if response.status_code == 429:
                retry_after_header = response.headers.get("Retry-After")
                base_backoff = (
                    float(retry_after_header)
                    if retry_after_header and retry_after_header.isdigit()
                    else self.retry_base_delay_sec
                )
                backoff_sec = (base_backoff * (2 ** (attempt - 1))) + random.uniform(0.1, 0.6)

                logger.warning(
                    "Partner API returned HTTP 429; blocking thread for retry backoff",
                    extra={
                        "order_id": order_id,
                        "seq": seq,
                        "partition": partition,
                        "offset": offset,
                        "attempt": attempt,
                        "max_retries": self.max_retries,
                        "sleep_sec": round(backoff_sec, 2),
                    },
                )

                if attempt > self.max_retries:
                    raise PartnerSyncError(
                        f"Exhausted {self.max_retries} retries on HTTP 429 for {order_id} seq={seq}"
                    )

                time.sleep(backoff_sec)
                continue

            raise PartnerSyncError(
                f"Unexpected HTTP {response.status_code} from partner API: {response.text}"
            )

        raise PartnerSyncError(f"Failed to sync {order_id} seq={seq}")

    def close(self) -> None:
        self._client.close()
