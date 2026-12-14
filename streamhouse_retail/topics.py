"""Topic contract: the single source of truth for every Kafka topic in the demo.

One TopicSpec drives the Flink DDL, the Lightning serving tables, the Avro schemas used by the cloud
profile and the Iceberg tables written by Tableflow, so the components can never drift apart.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from streamhouse_retail.errors import StreamhouseError

ColType = Literal["string", "int", "double", "timestamp"]
Kind = Literal["raw", "data_product"]
Semantics = Literal["append", "upsert"]

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
TS_FORMAT = "%Y-%m-%d %H:%M:%S.%f"


@dataclass(frozen=True)
class Column:
    name: str
    type: ColType
    nullable: bool = True


@dataclass(frozen=True)
class TopicSpec:
    name: str
    key: str
    columns: tuple[Column, ...]
    semantics: Semantics
    kind: Kind
    description: str
    partitions: int = 3

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    def column(self, name: str) -> Column:
        for col in self.columns:
            if col.name == name:
                return col
        raise KeyError(f"{self.name} has no column {name!r}")


def fmt_ts(value: datetime) -> str:
    """Render a datetime as the millisecond UTC string used by Flink's SQL JSON timestamp format."""
    if value.tzinfo is not None:
        value = value.astimezone(UTC).replace(tzinfo=None)
    return value.strftime(TS_FORMAT)[:-3]


def parse_ts(value: str) -> datetime:
    """Inverse of fmt_ts (also accepts ISO-8601 with 'T')."""
    cleaned = value.replace("T", " ").rstrip("Z")
    for fmt in (TS_FORMAT, "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(cleaned, fmt)
        except ValueError:
            continue
    raise ValueError(f"unparseable timestamp: {value!r}")


def _s(name: str, nullable: bool = True) -> Column:
    return Column(name, "string", nullable)


def _i(name: str, nullable: bool = True) -> Column:
    return Column(name, "int", nullable)


def _d(name: str, nullable: bool = True) -> Column:
    return Column(name, "double", nullable)


def _t(name: str, nullable: bool = True) -> Column:
    return Column(name, "timestamp", nullable)


ORDERS = TopicSpec(
    name="orders",
    key="order_id",
    semantics="append",
    kind="raw",
    description="One event per customer order, with the ship-by and delivery promises.",
    columns=(
        _s("order_id", False), _s("customer_id", False), _s("sku", False), _s("warehouse", False),
        _i("qty", False), _s("channel", False), _d("unit_price", False),
        _t("order_ts", False), _t("promised_ship_by", False), _t("promised_delivery_by", False),
    ),
)

INVENTORY_LEVELS = TopicSpec(
    name="inventory_levels",
    key="inventory_key",
    semantics="upsert",
    kind="raw",
    description="Stock per SKU and warehouse. Every update is a new version of the row.",
    columns=(
        _s("inventory_key", False), _s("sku", False), _s("warehouse", False),
        _i("on_hand", False), _i("reserved", False), _t("as_of", False),
    ),
)

SHIPMENT_EVENTS = TopicSpec(
    name="shipment_events",
    key="shipment_id",
    semantics="upsert",
    kind="raw",
    description="Shipment lifecycle events, keyed by shipment (one shipment per order).",
    columns=(
        _s("shipment_id", False), _s("order_id", False), _s("customer_id", False), _s("sku", False),
        _i("qty", False), _s("warehouse", False), _s("carrier", False), _s("status", False), _t("estimated_delivery"), _t("order_ts", False),
        _t("promised_delivery_by", False), _t("event_ts", False),
    ),
)

ORDER_STATE = TopicSpec(
    name="order_state",
    key="order_id",
    semantics="upsert",
    kind="data_product",
    description="Current fulfilment state and SLA risk of every order, in event time (Flink).",
    columns=(
        _s("order_id", False), _s("customer_id"), _s("sku"), _s("warehouse"), _i("qty"),
        _t("order_ts"), _t("promised_delivery_by"), _s("fulfilment_status"), _s("carrier"),
        _t("estimated_delivery"), _i("stock_available"), _s("sla_risk"), _s("risk_reason"),
        _t("as_of"),
    ),
)

SKU_STOCK_HEALTH = TopicSpec(
    name="sku_stock_health",
    key="sku",
    semantics="upsert",
    kind="data_product",
    description="Stock versus reservations per SKU, incl. the emptiest warehouse (Flink).",
    columns=(
        _s("sku", False), _i("on_hand_total"), _i("reserved_total"), _i("available_stock"),
        _i("min_warehouse_available"), _s("stock_status"),
    ),
)

SLA_BREACH_ALERTS = TopicSpec(
    name="sla_breach_alerts",
    key="order_id",
    semantics="append",
    kind="data_product",
    description="One alert the first time an order reaches HIGH and again when it first reaches BREACHED (Flink).",
    columns=(
        _s("order_id", False), _s("sku"), _s("warehouse"), _s("sla_risk"), _s("risk_reason"),
        _s("carrier"), _t("promised_delivery_by"), _t("detected_at"),
    ),
)

FULFILMENT_KPIS = TopicSpec(
    name="fulfilment_kpis",
    key="kpi_key",
    semantics="upsert",
    kind="data_product",
    description="Hourly (event time) fulfilment KPIs per warehouse (Flink).",
    columns=(
        _s("kpi_key", False), _t("window_start", False), _t("window_end", False), _s("warehouse", False),
        _i("events"), _i("shipped"), _i("delivered"), _i("late_deliveries"), _i("delayed"),
        _i("backordered"), _d("avg_order_to_ship_sec"),
    ),
)

TOPICS: dict[str, TopicSpec] = {
    t.name: t
    for t in (ORDERS, INVENTORY_LEVELS, SHIPMENT_EVENTS, ORDER_STATE, SKU_STOCK_HEALTH,
              SLA_BREACH_ALERTS, FULFILMENT_KPIS)
}
RAW_TOPICS = [t.name for t in TOPICS.values() if t.kind == "raw"]
DATA_PRODUCT_TOPICS = [t.name for t in TOPICS.values() if t.kind == "data_product"]

SHIPMENT_STATUSES = ("LABEL_CREATED", "SHIPPED", "IN_TRANSIT", "DELAYED", "DELIVERED", "BACKORDERED")
SLA_RISKS = ("OK", "HIGH", "BREACHED")


def get_topic(name: str) -> TopicSpec:
    try:
        return TOPICS[name]
    except KeyError as exc:
        raise StreamhouseError(f"unknown topic {name!r}; known: {', '.join(TOPICS)}") from exc


def check_identifier(name: str) -> str:
    """Reject anything that is not a plain SQL identifier (guards every generated statement)."""
    if not isinstance(name, str) or not _IDENT.match(name):
        raise StreamhouseError(f"invalid identifier: {name!r}")
    return name


def validate_record(spec: TopicSpec, record: dict[str, Any]) -> dict[str, Any]:
    """Check a record against its spec and return a clean copy (unknown fields are an error)."""
    extra = set(record) - set(spec.column_names)
    if extra:
        raise StreamhouseError(f"{spec.name}: unexpected fields {sorted(extra)}")
    clean: dict[str, Any] = {}
    for col in spec.columns:
        value = record.get(col.name)
        if value is None:
            if not col.nullable:
                raise StreamhouseError(f"{spec.name}.{col.name} is required")
            clean[col.name] = None
            continue
        if col.type == "string" and not isinstance(value, str):
            raise StreamhouseError(f"{spec.name}.{col.name} must be a string, got {value!r}")
        if col.type == "int" and (isinstance(value, bool) or not isinstance(value, int)):
            raise StreamhouseError(f"{spec.name}.{col.name} must be an int, got {value!r}")
        if col.type == "double" and (isinstance(value, bool) or not isinstance(value, (int, float))):
            raise StreamhouseError(f"{spec.name}.{col.name} must be a number, got {value!r}")
        if col.type == "timestamp":
            if isinstance(value, datetime):
                value = fmt_ts(value)
            try:
                parse_ts(value)
            except (ValueError, AttributeError) as exc:
                raise StreamhouseError(f"{spec.name}.{col.name} is not a valid timestamp: {value!r}") from exc
        clean[col.name] = float(value) if col.type == "double" else value
    return clean


# ---- type mappings -------------------------------------------------------------------------------

def flink_type(col: Column) -> str:
    base = {"string": "STRING", "int": "INT", "double": "DOUBLE", "timestamp": "TIMESTAMP(3)"}[col.type]
    return base if col.nullable else f"{base} NOT NULL"


def sql_type(col: Column, backend: str) -> str:
    if backend == "postgres":
        return {"string": "TEXT", "int": "BIGINT", "double": "DOUBLE PRECISION", "timestamp": "TEXT"}[col.type]
    return {"string": "TEXT", "int": "INTEGER", "double": "REAL", "timestamp": "TEXT"}[col.type]


def avro_schema(spec: TopicSpec) -> dict[str, Any]:
    """Avro schema used by the cloud profile (Schema Registry)."""
    fields = []
    for col in spec.columns:
        if col.type == "timestamp":
            base: Any = {"type": "long", "logicalType": "timestamp-millis"}
        else:
            base = {"string": "string", "int": "int", "double": "double"}[col.type]
        fields.append({"name": col.name, "type": base if not col.nullable else ["null", base],
                       **({} if not col.nullable else {"default": None})})
    return {"type": "record", "name": "".join(p.title() for p in spec.name.split("_")),
            "namespace": "io.streamhouse.retail", "fields": fields}
