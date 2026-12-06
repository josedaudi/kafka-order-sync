from __future__ import annotations

import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from config.settings import configure_logging, get_settings

logger = logging.getLogger("producer")

ORDER_EVENT_LIFECYCLE = [
    "ORDER_CREATED",
    "PAYMENT_AUTHORIZED",
    "INVENTORY_RESERVED",
    "ORDER_PACKED",
    "ORDER_SHIPPED",
]


def ensure_topic_exists(bootstrap_servers: str, topic_name: str, num_partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin.list_topics(timeout=10)
    if topic_name in metadata.topics:
        logger.info("Kafka topic already exists", extra={"topic": topic_name})
        return

    new_topic = NewTopic(topic=topic_name, num_partitions=num_partitions, replication_factor=1)
    futures = admin.create_topics([new_topic])
    for topic, future in futures.items():
        try:
            future.result()
            logger.info(
                "Created Kafka topic",
                extra={"topic": topic, "partitions": num_partitions},
            )
        except Exception as exc:
            logger.warning("Topic creation notice", extra={"topic": topic, "reason": str(exc)})


def build_order_events(
    num_orders: int,
    events_per_order: int = 5,
    seed: int | None = None,
) -> list[dict[str, Any]]:
    """Generates sequential lifecycle events for each order."""
    rng = random.Random(seed)
    events: list[dict[str, Any]] = []
    event_types = ORDER_EVENT_LIFECYCLE[:events_per_order]

    for idx in range(1, num_orders + 1):
        order_id = f"ORD-{idx:05d}"
        customer_id = f"CUST-{rng.randint(1000, 9999)}"
        amount_cents = rng.randint(1500, 45000)

        for seq, event_type in enumerate(event_types, start=1):
            events.append(
                {
                    "event_id": str(uuid.uuid4()),
                    "order_id": order_id,
                    "sequence_number": seq,
                    "event_type": event_type,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "customer_id": customer_id,
                    "amount_cents": amount_cents,
                    "currency": "USD",
                    "metadata": {
                        "source": "checkout-service",
                        "total_steps": len(event_types),
                    },
                }
            )
    return events


def produce_backlog(
    num_orders: int,
    events_per_order: int = 5,
    interleave_orders: bool = True,
    delay_ms: int = 0,
) -> int:
    settings = get_settings()
    configure_logging(settings)

    ensure_topic_exists(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic_name=settings.kafka_topic,
        num_partitions=settings.kafka_topic_partitions,
    )

    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": "order-backlog-producer",
            "acks": "all",
            "enable.idempotence": True,
        }
    )

    events = build_order_events(num_orders=num_orders, events_per_order=events_per_order)

    if interleave_orders:
        by_seq: dict[int, list[dict[str, Any]]] = {}
        for ev in events:
            by_seq.setdefault(ev["sequence_number"], []).append(ev)
        ordered_stream: list[dict[str, Any]] = []
        for seq in sorted(by_seq.keys()):
            ordered_stream.extend(by_seq[seq])
        events = ordered_stream

    delivered = 0

    def delivery_callback(err, msg) -> None:
        nonlocal delivered
        if err is not None:
            logger.error("Kafka delivery failed", extra={"error": str(err)})
        else:
            delivered += 1

    logger.info(
        "Producing order backlog to Kafka",
        extra={
            "topic": settings.kafka_topic,
            "num_orders": num_orders,
            "events_per_order": events_per_order,
            "total_events": len(events),
        },
    )

    for event in events:
        producer.produce(
            topic=settings.kafka_topic,
            key=event["order_id"].encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            on_delivery=delivery_callback,
        )
        producer.poll(0)
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)

    producer.flush(timeout=30)
    logger.info(
        "Backlog production completed",
        extra={"delivered_events": delivered, "topic": settings.kafka_topic},
    )
    return delivered


def main() -> None:
    parser = argparse.ArgumentParser(description="Produce synthetic order events to Kafka.")
    parser.add_argument("--orders", type=int, default=40, help="Number of distinct orders to generate")
    parser.add_argument(
        "--events-per-order",
        type=int,
        default=5,
        choices=range(1, 6),
        help="Number of lifecycle events per order (1-5)",
    )
    parser.add_argument(
        "--delay-ms",
        type=int,
        default=0,
        help="Optional delay in milliseconds between produced messages",
    )
    parser.add_argument(
        "--no-interleave",
        action="store_true",
        help="Emit all events for ORD-00001 before ORD-00002 instead of interleaving waves",
    )
    args = parser.parse_args()

    produce_backlog(
        num_orders=args.orders,
        events_per_order=args.events_per_order,
        interleave_orders=not args.no_interleave,
        delay_ms=args.delay_ms,
    )


if __name__ == "__main__":
    main()
