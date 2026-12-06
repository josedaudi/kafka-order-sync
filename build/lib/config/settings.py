from __future__ import annotations

import json
import logging
import os
import socket
import sys
import threading
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Instance identity
    instance_id: str = socket.gethostname()

    # Kafka settings
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "order-events"
    kafka_topic_partitions: int = 6
    kafka_consumer_group: str = "order-sync-group"

    # Consumer tuning
    consumer_batch_size: int = 20
    consumer_poll_timeout_sec: float = 1.0
    consumer_worker_threads: int = 4
    consumer_auto_commit_interval_ms: int = 1000
    consumer_max_poll_interval_ms: int = 15000
    consumer_session_timeout_ms: int = 10000

    # Partner API client & rate limiting
    partner_api_url: str = "http://localhost:8000"
    partner_rate_limit_rps: float = 10.0
    partner_max_retries: int = 5
    partner_retry_base_delay_sec: float = 1.5
    partner_request_timeout_sec: float = 5.0

    # Mock Partner API server behavior
    partner_min_latency_ms: int = 20
    partner_max_latency_ms: int = 180

    # Logging
    log_level: str = "INFO"
    log_format: str = "console"  # "console" or "json"


class StructuredFormatter(logging.Formatter):
    """Emits either structured JSON or key=value console logs with thread & instance context."""

    STANDARD_ATTRS = {
        "name", "msg", "args", "levelname", "levelno", "pathname", "filename",
        "module", "exc_info", "exc_text", "stack_info", "lineno", "funcName",
        "created", "msecs", "relativeCreated", "thread", "threadName",
        "processName", "process", "message", "taskName",
    }

    def __init__(self, json_mode: bool = False, instance_id: str = "local") -> None:
        super().__init__()
        self.json_mode = json_mode
        self.instance_id = instance_id

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds")
        thread_name = threading.current_thread().name
        extra_fields: dict[str, Any] = {
            k: v for k, v in record.__dict__.items() if k not in self.STANDARD_ATTRS
        }

        if self.json_mode:
            payload = {
                "timestamp": ts,
                "level": record.levelname,
                "instance": self.instance_id,
                "logger": record.name,
                "thread": thread_name,
                "message": record.getMessage(),
                **extra_fields,
            }
            if record.exc_info:
                payload["exception"] = self.formatException(record.exc_info)
            return json.dumps(payload, default=str)

        kv_str = " ".join(f"{k}={v}" for k, v in extra_fields.items())
        base = f"{ts} | {record.levelname:<7} | {self.instance_id} | {thread_name:<18} | {record.name} | {record.getMessage()}"
        if kv_str:
            base = f"{base} | {kv_str}"
        if record.exc_info:
            base = f"{base}\n{self.formatException(record.exc_info)}"
        return base


def configure_logging(settings: Settings | None = None) -> None:
    cfg = settings or get_settings()
    root = logging.getLogger()
    root.setLevel(getattr(logging, cfg.log_level.upper(), logging.INFO))

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        StructuredFormatter(
            json_mode=(cfg.log_format.lower() == "json"),
            instance_id=os.getenv("INSTANCE_ID", cfg.instance_id),
        )
    )

    root.handlers.clear()
    root.addHandler(handler)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
