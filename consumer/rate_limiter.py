from __future__ import annotations

import logging
import threading
import time

logger = logging.getLogger("consumer.rate_limiter")


class TokenBucketRateLimiter:
    """
    Token-bucket rate limiter enforcing a target requests-per-second (RPS) ceiling.

    INTENTIONAL RELIABILITY ISSUE #4 (Local Per-Thread Rate Limiting):
    This class is thread-safe, but the consumer instantiates a SEPARATE instance
    inside each worker thread, each configured with the full `PARTNER_RATE_LIMIT_RPS`.
    With 2 consumer instances x 4 worker threads = 8 limiters x 10 RPS = 80 RPS
    aggregate burst against a partner API capped at 10 RPS.
    """

    def __init__(self, rate_per_sec: float, capacity: float | None = None, name: str = "default") -> None:
        if rate_per_sec <= 0:
            raise ValueError("rate_per_sec must be positive")
        self.rate_per_sec = rate_per_sec
        self.capacity = capacity if capacity is not None else max(1.0, rate_per_sec)
        self.tokens = self.capacity
        self.last_refill = time.monotonic()
        self.name = name
        self._lock = threading.Lock()

    def acquire(self) -> float:
        """Blocks until 1 token is available and returns the wait time in seconds."""
        waited = 0.0
        while True:
            with self._lock:
                now = time.monotonic()
                elapsed = now - self.last_refill
                self.tokens = min(self.capacity, self.tokens + elapsed * self.rate_per_sec)
                self.last_refill = now

                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return waited

                deficit = 1.0 - self.tokens
                sleep_for = deficit / self.rate_per_sec

            time.sleep(sleep_for)
            waited += sleep_for
