"""Lightning Tables explorer: shows how a Kafka topic becomes a Lightning Table.

For every enabled table it can return, side by side:
  * the raw Kafka messages of one key, newest last (a topic is an append-only log of versions), and
  * the Lightning row for that key (what a point lookup returns).

    python -m streamhouse_retail.lightning.explorer                 summary of every enabled table
    python -m streamhouse_retail.lightning.explorer order_state O-2612131219-000844
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass, field
from typing import Any

from streamhouse_retail.config import Settings, load_settings
from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.lightning.client import LightningClient
from streamhouse_retail.lightning.store import LightningTable, load_config
from streamhouse_retail.logging_utils import get_logger, setup_logging
from streamhouse_retail.topics import get_topic

log = get_logger(__name__)
MAX_SCAN = 20000


@dataclass
class TopicInfo:
    name: str
    table: str
    mode: str
    key: list[str]
    semantics: str
    partitions: int
    messages: int | None            # approximate: sum of high watermarks minus low watermarks
    lightning_rows: int | None


@dataclass
class KeyView:
    table: str
    topic: str
    key: dict[str, str]
    kafka_messages: list[dict[str, Any]] = field(default_factory=list)   # every version found, oldest first
    lightning_rows: list[dict[str, Any]] = field(default_factory=list)   # what the Lightning Table returns
    scanned: int = 0


def sql_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def where_clause(table: LightningTable, key_values: dict[str, str]) -> str:
    missing = [c for c in table.key if c not in key_values]
    if missing:
        raise StreamhouseError(f"{table.name} is keyed by {', '.join(table.key)}; missing {', '.join(missing)}")
    return " AND ".join(f"{c} = {sql_literal(key_values[c])}" for c in table.key)


def topic_message_count(consumer: Any, topic: str) -> tuple[int, int]:
    """Return (partitions, approximate message count) for a topic via watermark offsets."""
    from confluent_kafka import TopicPartition
    meta = consumer.list_topics(topic, timeout=10).topics.get(topic)
    if meta is None or meta.error is not None:
        raise StreamhouseError(f"topic {topic} does not exist; run: python -m streamhouse_retail.create_topics")
    total = 0
    for pid in meta.partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, pid), timeout=10)
        total += max(high - low, 0)
    return len(meta.partitions), total


def summarize(settings: Settings, client: LightningClient | None = None, consumer: Any = None) -> list[TopicInfo]:
    """One row per Lightning table: its Kafka topic, key, message count and Lightning row count."""
    config = load_config()
    consumer = consumer or _consumer(settings)
    out: list[TopicInfo] = []
    health = {}
    if client and not settings.is_cloud:
        health = {t["table_name"]: t["rows"] for t in client.health().get("tables", [])}
    for table in config.tables.values():
        spec = get_topic(table.topic)
        partitions, messages = topic_message_count(consumer, table.topic)
        out.append(TopicInfo(table.topic, table.name, table.mode, list(table.key), spec.semantics, partitions,
                             messages, health.get(table.name)))
    return out


def key_view(settings: Settings, table_name: str, key_values: dict[str, str], client: LightningClient,
             consumer: Any = None, max_scan: int = MAX_SCAN) -> KeyView:
    """Raw Kafka versions of one key next to the row the Lightning Table serves for it."""
    config = load_config()
    if table_name not in config.tables:
        raise StreamhouseError(f"{table_name} is not a Lightning table; enabled: {', '.join(config.tables)}")
    table = config.tables[table_name]
    spec = get_topic(table.topic)
    view = KeyView(table.name, table.topic, key_values)
    view.lightning_rows = client.query(f"SELECT * FROM {table.name} WHERE {where_clause(table, key_values)}")
    consumer = consumer or _consumer(settings)
    view.kafka_messages, view.scanned = scan_topic(consumer, spec.name, table, key_values, max_scan)
    return view


def scan_topic(consumer: Any, topic: str, table: LightningTable, key_values: dict[str, str],
               max_scan: int = MAX_SCAN) -> tuple[list[dict[str, Any]], int]:
    """Read the topic from the beginning and keep the messages that match the key (bounded scan)."""
    from confluent_kafka import TopicPartition
    meta = consumer.list_topics(topic, timeout=10).topics[topic]
    parts = [TopicPartition(topic, p, 0) for p in meta.partitions]
    consumer.assign(parts)
    matches: list[dict[str, Any]] = []
    scanned, idle = 0, 0
    ends = {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in meta.partitions}
    try:
        while scanned < max_scan and idle < 3:
            msg = consumer.poll(1.0)
            if msg is None:
                idle += 1
                continue
            idle = 0
            if msg.error():
                continue
            scanned += 1
            raw = msg.value()
            if raw is not None:
                try:
                    value = json.loads(raw)
                except ValueError:
                    continue
                if all(str(value.get(c)) == str(key_values[c]) for c in table.key if c in value):
                    value["_partition"], value["_offset"] = msg.partition(), msg.offset()
                    matches.append(value)
            if all(consumer.position([TopicPartition(topic, p)])[0].offset >= end for p, end in ends.items()):
                break
    finally:
        consumer.unassign()
    return matches, scanned


def tail_topic(consumer: Any, topic: str, count: int = 10, max_wait_polls: int = 5) -> list[dict[str, Any]]:
    """The newest `count` messages of a topic (across partitions, newest last), with partition and offset."""
    from confluent_kafka import TopicPartition
    meta = consumer.list_topics(topic, timeout=10).topics.get(topic)
    if meta is None or meta.error is not None:
        raise StreamhouseError(f"topic {topic} does not exist; run: python -m streamhouse_retail.create_topics")
    parts, ends = [], {}
    for pid in meta.partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, pid), timeout=10)
        if high > low:
            parts.append(TopicPartition(topic, pid, max(low, high - count)))
            ends[pid] = high
    if not parts:
        return []
    consumer.assign(parts)
    found: list[tuple[int, dict[str, Any]]] = []
    idle = 0
    try:
        while idle < max_wait_polls and any(
                consumer.position([TopicPartition(topic, p)])[0].offset < end for p, end in ends.items()):
            msg = consumer.poll(1.0)
            if msg is None:
                idle += 1
                continue
            idle = 0
            if msg.error() or msg.value() is None:
                continue
            try:
                value = json.loads(msg.value())
            except ValueError:
                continue
            value["_partition"], value["_offset"] = msg.partition(), msg.offset()
            found.append((msg.timestamp()[1] if hasattr(msg, "timestamp") else msg.offset(), value))
    finally:
        consumer.unassign()
    found.sort(key=lambda item: item[0])
    return [value for _, value in found[-count:]]


def _consumer(settings: Settings) -> Any:
    from confluent_kafka import Consumer
    return Consumer({"bootstrap.servers": settings.kafka_bootstrap, "broker.address.family": "v4",
                     "group.id": "streamhouse-explorer", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", **settings.kafka_security})


def format_summary(rows: list[TopicInfo]) -> str:
    head = f"{'LIGHTNING TABLE':20} {'KAFKA TOPIC':18} {'KEY':22} {'MODE':8} {'TOPIC MSGS':>10} {'TABLE ROWS':>10}"
    lines = [head, "-" * len(head)]
    for r in rows:
        lines.append(f"{r.table:20} {r.name:18} {','.join(r.key):22} {r.mode:8} "
                     f"{'' if r.messages is None else r.messages:>10} "
                     f"{'' if r.lightning_rows is None else r.lightning_rows:>10}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Show how Kafka topics map to Lightning Tables.")
    parser.add_argument("table", nargs="?")
    parser.add_argument("key", nargs="*", help="key value(s) in the order of the table's key columns")
    args = parser.parse_args(argv)
    setup_logging()
    settings = load_settings()
    try:
        client = LightningClient(settings)
        if not args.table:
            print(format_summary(summarize(settings, client)))
            return 0
        table = load_config().tables.get(args.table)
        if table is None:
            raise StreamhouseError(f"unknown Lightning table {args.table}")
        if len(args.key) != len(table.key):
            raise StreamhouseError(f"{table.name} needs {len(table.key)} key value(s): {', '.join(table.key)}")
        view = key_view(settings, args.table, dict(zip(table.key, args.key)), client)
        print(f"Kafka topic {view.topic}: {len(view.kafka_messages)} message(s) for this key "
              f"(scanned {view.scanned})")
        for m in view.kafka_messages:
            print("  ", json.dumps(m, default=str))
        print(f"Lightning table {view.table}: {len(view.lightning_rows)} row(s)")
        for r in view.lightning_rows:
            print("  ", json.dumps(r, default=str))
        return 0
    except StreamhouseError as exc:
        log.error("%s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
