from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from partner_api.app import app, settings, state


@pytest.fixture(autouse=True)
def reset_partner_state():
    state.reset()
    state.rps_limit = 50.0
    settings.partner_min_latency_ms = 0
    settings.partner_max_latency_ms = 0
    yield
    state.reset()


def _make_event(order_id: str, seq: int, event_type: str = "ORDER_CREATED") -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "order_id": order_id,
        "sequence_number": seq,
        "event_type": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "customer_id": "CUST-1001",
        "amount_cents": 2500,
        "currency": "USD",
        "metadata": {},
    }


def test_in_order_events_accepted_cleanly() -> None:
    client = TestClient(app)
    for seq, etype in enumerate(["ORDER_CREATED", "PAYMENT_AUTHORIZED", "ORDER_SHIPPED"], start=1):
        resp = client.post("/api/v1/orders/sync", json=_make_event("ORD-100", seq, etype))
        assert resp.status_code == 202
        assert resp.json()["arrival_status"] == "IN_ORDER"

    metrics = client.get("/api/v1/metrics").json()
    assert metrics["accepted_events"] == 3
    assert metrics["out_of_order_events"] == 0
    assert metrics["rejected_429"] == 0


def test_out_of_order_arrival_is_detected_and_counted() -> None:
    client = TestClient(app)
    r1 = client.post("/api/v1/orders/sync", json=_make_event("ORD-200", 1, "ORDER_CREATED"))
    assert r1.status_code == 202

    r3 = client.post("/api/v1/orders/sync", json=_make_event("ORD-200", 3, "ORDER_SHIPPED"))
    assert r3.status_code == 202
    assert r3.json()["arrival_status"] == "GAP_DETECTED"

    r2 = client.post("/api/v1/orders/sync", json=_make_event("ORD-200", 2, "PAYMENT_AUTHORIZED"))
    assert r2.status_code == 202
    assert r2.json()["arrival_status"] == "OUT_OF_ORDER"

    metrics = client.get("/api/v1/metrics").json()
    assert metrics["out_of_order_events"] == 2
    assert len(metrics["sample_out_of_order"]) == 2


def test_rate_limiter_enforces_quota_with_http_429() -> None:
    state.rps_limit = 3.0
    client = TestClient(app)

    statuses = []
    for idx in range(5):
        resp = client.post("/api/v1/orders/sync", json=_make_event(f"ORD-{idx}", 1))
        statuses.append(resp.status_code)

    assert statuses.count(202) == 3
    assert statuses.count(429) == 2

    metrics = client.get("/api/v1/metrics").json()
    assert metrics["rejected_429"] == 2
