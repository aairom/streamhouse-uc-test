"""Kafka -> Lightning store consumer: batches messages, applies them, then commits offsets.

At-least-once delivery is safe because the store's upserts are idempotent and version-aware.
"""

from __future__ import annotations

import json
import threading
from typing import Any, Callable

from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.lightning.store import LightningStore
from streamhouse_retail.logging_utils import get_logger

log = get_logger(__name__)
GROUP_ID = "streamhouse-lightning"


def decode(message: Any) -> tuple[str | None, dict[str, Any] | None] | None:
    """Turn a Kafka message into (key, value); None for an undecodable payload (logged and skipped)."""
    key = message.key().decode("utf-8", "replace") if message.key() else None
    raw = message.value()
    if raw is None:
        return key, None
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        log.warning("skipping non-JSON message on %s[%s]@%s", message.topic(), message.partition(), message.offset())
        return None
    return (key, value) if isinstance(value, dict) else None


class LightningConsumer:
    def __init__(self, store: LightningStore, consumer: Any, batch_size: int = 500, batch_wait: float = 0.5) -> None:
        self.store, self.consumer = store, consumer
        self.batch_size, self.batch_wait = batch_size, batch_wait
        self.consumed = 0
        self.errors = 0

    def subscribe(self) -> None:
        self.consumer.subscribe(self.store.config.topics)
        log.info("subscribed to %s", self.store.config.topics)

    def poll_once(self) -> int:
        """Read up to one batch, apply it and commit. Returns the number of messages handled."""
        messages = self.consumer.consume(self.batch_size, self.batch_wait)
        if not messages:
            return 0
        by_topic: dict[str, list[tuple[str | None, dict[str, Any] | None]]] = {}
        for msg in messages:
            if msg.error():
                self.errors += 1
                log.error("consumer error: %s", msg.error())
                continue
            decoded = decode(msg)
            if decoded is not None:
                by_topic.setdefault(msg.topic(), []).append(decoded)
        for topic, batch in by_topic.items():
            self.store.apply(topic, batch)
        self.consumer.commit(asynchronous=False)
        self.consumed += len(messages)
        return len(messages)

    def run(self, stop: threading.Event, max_backoff: float = 30.0,
            sleep: Callable[[float], None] | None = None) -> None:
        """Loop until `stop`; any failure backs off exponentially instead of killing the service."""
        sleep = sleep or stop.wait
        backoff = 1.0
        self.subscribe()
        try:
            while not stop.is_set():
                try:
                    self.poll_once()
                    backoff = 1.0
                except StreamhouseError as exc:
                    log.error("lightning apply failed: %s (retry in %.0fs)", exc, backoff)
                    sleep(backoff)
                    backoff = min(backoff * 2, max_backoff)
                except Exception:
                    log.exception("unexpected consumer failure (retry in %.0fs)", backoff)
                    sleep(backoff)
                    backoff = min(backoff * 2, max_backoff)
        finally:
            self.consumer.close()
            log.info("lightning consumer stopped after %d messages", self.consumed)


def build_consumer(bootstrap: str, security: dict[str, str] | None = None) -> Any:
    from confluent_kafka import Consumer
    return Consumer({
        "bootstrap.servers": bootstrap, "broker.address.family": "v4", "group.id": GROUP_ID,
        "auto.offset.reset": "earliest", "enable.auto.commit": False, "client.id": "streamhouse-lightning",
        **(security or {})})

