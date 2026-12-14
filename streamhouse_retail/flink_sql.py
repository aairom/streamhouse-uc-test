"""Generate Flink SQL DDL for the topic contract (open-source Flink dialect).

Every table is derived from a `TopicSpec`, so the Kafka topics, the Flink tables, the Lightning tables
and the Iceberg tables share one definition. The business logic lives in `flink/sql/*.sql`.

Table naming used by the SQL files:
    log_orders, log_shipments      append-only Kafka sources with event-time watermarks
    src_inventory                  upsert-kafka source (a versioned table, used by the temporal join)
    sink_<topic>                   sinks for the Flink data products
"""

from __future__ import annotations

from string import Template
from typing import Literal

from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.topics import TopicSpec, check_identifier, flink_type, get_topic

Mode = Literal["append", "upsert"]
WATERMARK_DELAY = "INTERVAL '5' SECOND"


def _columns(spec: TopicSpec) -> list[str]:
    return [f"  `{c.name}` {flink_type(c)}" for c in spec.columns]


def _kafka_options(spec: TopicSpec, connector: str, group: str | None, keyed: bool = True) -> dict[str, str]:
    opts = {
        "connector": connector,
        "topic": spec.name,
        "properties.bootstrap.servers": "${KAFKA_BOOTSTRAP}",
        "value.format": "json",
        "value.json.ignore-parse-errors": "true",
        "value.json.timestamp-format.standard": "SQL",
        "value.fields-include": "ALL",
    }
    if connector == "upsert-kafka":
        opts["key.format"] = "raw"
    elif keyed:
        opts["key.format"] = "raw"
        opts["key.fields"] = spec.key
    if group:
        opts["properties.group.id"] = group
        opts["properties.auto.offset.reset"] = "earliest"
        if connector == "kafka":
            opts["scan.startup.mode"] = "earliest-offset"
    return opts


def _with(options: dict[str, str]) -> str:
    return ",\n".join(f"  '{k}' = '{v}'" for k, v in options.items())


def source_ddl(topic: str, table: str, mode: Mode, time_column: str | None = None,
               group: str | None = None, proctime: bool = False) -> str:
    """CREATE TABLE for reading `topic`. `upsert` gives a versioned changelog table keyed by the topic key.

    `proctime` adds a `proc` processing-time column, needed for insert-only first-row deduplication.
    """
    spec = get_topic(topic)
    check_identifier(table)
    lines = _columns(spec)
    if proctime:
        lines.append("  `proc` AS PROCTIME()")
    if time_column:
        col = spec.column(time_column)
        if col.type != "timestamp":
            raise StreamhouseError(f"{topic}.{time_column} is not a timestamp column")
        lines.append(f"  WATERMARK FOR `{time_column}` AS `{time_column}` - {WATERMARK_DELAY}")
    if mode == "upsert":
        lines.append(f"  PRIMARY KEY (`{spec.key}`) NOT ENFORCED")
    connector = "upsert-kafka" if mode == "upsert" else "kafka"
    options = _kafka_options(spec, connector, group or f"streamhouse-{table}", keyed=False)
    return f"CREATE TABLE IF NOT EXISTS {table} (\n" + ",\n".join(lines) + f"\n) WITH (\n{_with(options)}\n)"


def sink_ddl(topic: str, table: str | None = None) -> str:
    """CREATE TABLE for writing a data-product topic: upsert-kafka for upsert topics, append kafka otherwise."""
    spec = get_topic(topic)
    table = check_identifier(table or f"sink_{topic}")
    lines = _columns(spec)
    if spec.semantics == "upsert":
        lines.append(f"  PRIMARY KEY (`{spec.key}`) NOT ENFORCED")
        options = _kafka_options(spec, "upsert-kafka", None)
    else:
        options = _kafka_options(spec, "kafka", None)
    return f"CREATE TABLE IF NOT EXISTS {table} (\n" + ",\n".join(lines) + f"\n) WITH (\n{_with(options)}\n)"


def standard_tables() -> list[str]:
    """The tables every job script can rely on."""
    return [
        source_ddl("orders", "log_orders", "append", "order_ts", "streamhouse-flink-orders"),
        source_ddl("inventory_levels", "src_inventory", "upsert", "as_of", "streamhouse-flink-inventory"),
        source_ddl("shipment_events", "log_shipments", "append", "event_ts", "streamhouse-flink-shipments",
                   proctime=True),
        sink_ddl("order_state"),
        sink_ddl("sku_stock_health"),
        sink_ddl("sla_breach_alerts"),
        sink_ddl("fulfilment_kpis"),
    ]


def substitute(sql: str, values: dict[str, str]) -> str:
    """Replace ${NAME} placeholders; an unknown placeholder is an error rather than silently left in."""
    try:
        return Template(sql).substitute(values)
    except KeyError as exc:
        raise StreamhouseError(f"SQL placeholder {exc} has no value") from exc


def split_statements(script: str) -> list[str]:
    """Split a SQL script on semicolons that are outside quotes; drops `--` comments and blank statements."""
    statements: list[str] = []
    buf: list[str] = []
    quote = ""
    for raw in script.splitlines():
        line, i = [], 0
        while i < len(raw):
            ch = raw[i]
            if quote:
                line.append(ch)
                if ch == quote:
                    quote = ""
            elif ch in ("'", '"', "`"):
                quote = ch
                line.append(ch)
            elif ch == "-" and raw[i:i + 2] == "--":
                break
            elif ch == ";":
                buf.append("".join(line))
                stmt = "\n".join(buf).strip()
                if stmt:
                    statements.append(stmt)
                buf, line = [], []
            else:
                line.append(ch)
            i += 1
        buf.append("".join(line))
    tail = "\n".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements
