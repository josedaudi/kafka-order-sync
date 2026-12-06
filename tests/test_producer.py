from __future__ import annotations

from producer.produce_backlog import ORDER_EVENT_LIFECYCLE, build_order_events


def test_build_order_events_counts_and_fields() -> None:
    events = build_order_events(num_orders=5, events_per_order=5, seed=42)
    assert len(events) == 25

    sample = events[0]
    assert sample["order_id"] == "ORD-00001"
    assert sample["sequence_number"] == 1
    assert sample["event_type"] == "ORDER_CREATED"
    assert sample["amount_cents"] > 0
    assert "event_id" in sample
    assert "timestamp" in sample


def test_build_order_events_strict_monotonic_sequences_per_order() -> None:
    events = build_order_events(num_orders=10, events_per_order=5, seed=7)
    grouped: dict[str, list[dict]] = {}
    for event in events:
        grouped.setdefault(event["order_id"], []).append(event)

    assert len(grouped) == 10
    for order_id, order_events in grouped.items():
        sequences = [e["sequence_number"] for e in order_events]
        types = [e["event_type"] for e in order_events]
        assert sequences == [1, 2, 3, 4, 5], f"Invalid sequence for {order_id}: {sequences}"
        assert types == ORDER_EVENT_LIFECYCLE
