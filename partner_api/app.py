from __future__ import annotations

import asyncio
import logging
import random
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel, Field

from config.settings import configure_logging, get_settings

settings = get_settings()
configure_logging(settings)
logger = logging.getLogger("partner_api")


class OrderEventPayload(BaseModel):
    event_id: str
    order_id: str
    sequence_number: int = Field(..., ge=1)
    event_type: str
    timestamp: str
    customer_id: str
    amount_cents: int
    currency: str = "USD"
    metadata: dict[str, Any] = Field(default_factory=dict)


class PartnerState:
    """In-memory state tracking global RPS quota, order sequences, and anomaly counters."""

    def __init__(self, rps_limit: float) -> None:
        self.rps_limit = rps_limit
        self._lock = threading.Lock()
        self._request_timestamps: deque[float] = deque()
        self.order_history: dict[str, list[dict[str, Any]]] = {}
        self.last_sequence_by_order: dict[str, int] = {}

        # Telemetry counters
        self.total_requests: int = 0
        self.accepted_events: int = 0
        self.rejected_429: int = 0
        self.out_of_order_events: int = 0
        self.duplicate_events: int = 0
        self.out_of_order_details: list[dict[str, Any]] = []

    def check_and_record_rate(self) -> tuple[bool, int]:
        """Enforces a 1-second sliding window rate limit across all incoming clients."""
        now = time.monotonic()
        window_start = now - 1.0
        with self._lock:
            self.total_requests += 1
            while self._request_timestamps and self._request_timestamps[0] < window_start:
                self._request_timestamps.popleft()

            current_rps = len(self._request_timestamps)
            if current_rps >= self.rps_limit:
                self.rejected_429 += 1
                return False, current_rps

            self._request_timestamps.append(now)
            return True, current_rps + 1

    def record_event(self, event: OrderEventPayload) -> dict[str, Any]:
        with self._lock:
            prev_seq = self.last_sequence_by_order.get(event.order_id, 0)
            status = "IN_ORDER"

            if event.sequence_number <= prev_seq:
                if any(
                    e["event_id"] == event.event_id
                    for e in self.order_history.get(event.order_id, [])
                ):
                    status = "DUPLICATE"
                    self.duplicate_events += 1
                else:
                    status = "OUT_OF_ORDER"
                    self.out_of_order_events += 1
                    violation = {
                        "order_id": event.order_id,
                        "received_seq": event.sequence_number,
                        "previous_max_seq": prev_seq,
                        "event_type": event.event_type,
                        "event_id": event.event_id,
                    }
                    self.out_of_order_details.append(violation)
            elif event.sequence_number > prev_seq + 1:
                status = "GAP_DETECTED"
                self.out_of_order_events += 1
                violation = {
                    "order_id": event.order_id,
                    "received_seq": event.sequence_number,
                    "previous_max_seq": prev_seq,
                    "event_type": event.event_type,
                    "event_id": event.event_id,
                }
                self.out_of_order_details.append(violation)

            if event.sequence_number > prev_seq:
                self.last_sequence_by_order[event.order_id] = event.sequence_number

            self.accepted_events += 1
            self.order_history.setdefault(event.order_id, []).append(
                {
                    "event_id": event.event_id,
                    "sequence_number": event.sequence_number,
                    "event_type": event.event_type,
                    "arrival_status": status,
                    "received_at": time.time(),
                }
            )
            return {"status": status, "previous_max_seq": prev_seq}

    def reset(self) -> None:
        with self._lock:
            self._request_timestamps.clear()
            self.order_history.clear()
            self.last_sequence_by_order.clear()
            self.total_requests = 0
            self.accepted_events = 0
            self.rejected_429 = 0
            self.out_of_order_events = 0
            self.duplicate_events = 0
            self.out_of_order_details.clear()


state = PartnerState(rps_limit=settings.partner_rate_limit_rps)


@asynccontextmanager
async def lifespan(_: FastAPI):
    logger.info(
        "Partner API started",
        extra={
            "rps_limit": settings.partner_rate_limit_rps,
            "latency_range_ms": f"{settings.partner_min_latency_ms}-{settings.partner_max_latency_ms}",
        },
    )
    yield


app = FastAPI(title="External Order Partner API", version="1.0.0", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/api/v1/orders/sync", status_code=202)
async def sync_order_event(event: OrderEventPayload, response: Response) -> dict[str, Any]:
    allowed, current_rps = state.check_and_record_rate()
    if not allowed:
        retry_after = "1"
        logger.warning(
            "Quota exceeded: returning HTTP 429",
            extra={
                "order_id": event.order_id,
                "seq": event.sequence_number,
                "current_rps": current_rps,
                "quota_rps": state.rps_limit,
            },
        )
        raise HTTPException(
            status_code=429,
            detail=f"Rate limit exceeded ({current_rps} >= {state.rps_limit} req/s)",
            headers={"Retry-After": retry_after},
        )

    jitter_ms = random.randint(settings.partner_min_latency_ms, settings.partner_max_latency_ms)
    await asyncio.sleep(jitter_ms / 1000.0)

    result = state.record_event(event)
    log_fn = logger.warning if result["status"] != "IN_ORDER" else logger.info
    log_fn(
        "Order event processed by partner",
        extra={
            "order_id": event.order_id,
            "seq": event.sequence_number,
            "event_type": event.event_type,
            "arrival_status": result["status"],
            "prev_max_seq": result["previous_max_seq"],
            "latency_ms": jitter_ms,
        },
    )

    return {
        "accepted": True,
        "order_id": event.order_id,
        "sequence_number": event.sequence_number,
        "arrival_status": result["status"],
    }


@app.get("/api/v1/metrics")
async def get_metrics() -> dict[str, Any]:
    return {
        "configured_rps_quota": state.rps_limit,
        "total_requests": state.total_requests,
        "accepted_events": state.accepted_events,
        "rejected_429": state.rejected_429,
        "out_of_order_events": state.out_of_order_events,
        "duplicate_events": state.duplicate_events,
        "tracked_orders": len(state.order_history),
        "sample_out_of_order": state.out_of_order_details[:15],
    }


@app.get("/api/v1/orders/{order_id}")
async def get_order_history(order_id: str) -> dict[str, Any]:
    if order_id not in state.order_history:
        raise HTTPException(status_code=404, detail="Order not found")
    return {
        "order_id": order_id,
        "events": state.order_history[order_id],
    }


@app.post("/api/v1/reset")
async def reset_state() -> dict[str, str]:
    state.reset()
    logger.info("Partner API metrics and order history reset")
    return {"status": "reset"}
