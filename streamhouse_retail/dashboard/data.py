"""Data layer of the dashboard. No Streamlit imports here, so everything is unit tested.

Every function returns a `Loaded`: either rows or a short, friendly error. A page never crashes because
a component is down; it shows what to start instead.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

import requests

from streamhouse_retail.config import Settings
from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.lightning import explorer
from streamhouse_retail.lightning.client import LightningClient
from streamhouse_retail.lightning.store import load_config
from streamhouse_retail.logging_utils import get_logger

log = get_logger(__name__)

AT_RISK_SQL = ("SELECT order_id, sku, warehouse, carrier, sla_risk, risk_reason, fulfilment_status, "
               "promised_delivery_by, as_of FROM order_state WHERE sla_risk IN ('HIGH', 'BREACHED') "
               "ORDER BY as_of DESC LIMIT 100")
SKU_SQL = ("SELECT sku, stock_status, available_stock, min_warehouse_available, on_hand_total, reserved_total "
           "FROM sku_stock_health ORDER BY available_stock ASC LIMIT 100")
ALERTS_SQL = ("SELECT detected_at, order_id, sla_risk, risk_reason, sku, warehouse, carrier "
              "FROM sla_breach_alerts ORDER BY detected_at DESC LIMIT 100")
# Lightning serves point lookups and filters (no GROUP BY or aggregates), so counts are done client-side.
RISK_SQL = "SELECT order_id FROM order_state WHERE sla_risk = '{risk}' LIMIT 200"


@dataclass
class Loaded:
    """Rows, or a message explaining why there are none."""
    rows: list[dict[str, Any]] = field(default_factory=list)
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None


def safely(fn: Callable[[], Any], hint: str) -> Loaded:
    """Run `fn` (returning rows); turn any expected failure into a Loaded with an actionable message."""
    try:
        return Loaded(rows=fn())
    except StreamhouseError as exc:
        return Loaded(error=f"{exc}")
    except (requests.RequestException, OSError) as exc:
        return Loaded(error=f"{hint} ({exc.__class__.__name__})")
    except Exception as exc:  # noqa: BLE001 - kafka/pyiceberg raise their own types; the UI must not crash
        log.warning("dashboard load failed: %s", exc)
        return Loaded(error=f"{hint} ({exc.__class__.__name__}: {str(exc)[:120]})")


# ---- Lightning Tables (the centrepiece) ------------------------------------------------------------------

def lightning_overview(settings: Settings, client: LightningClient, consumer: Any = None) -> Loaded:
    """One row per Lightning table: Kafka topic, key, message count, Lightning row count."""
    def load() -> list[dict[str, Any]]:
        rows = explorer.summarize(settings, client, consumer)
        return [{"lightning_table": r.table, "kafka_topic": r.name, "key": ", ".join(r.key), "mode": r.mode,
                 "semantics": r.semantics, "partitions": r.partitions, "topic_messages": r.messages,
                 "table_rows": r.lightning_rows} for r in rows]
    return safely(load, "Kafka or the Lightning API is not reachable; start the stack with scripts/start.sh")


def table_names() -> list[str]:
    return list(load_config().tables)


def latest_rows(client: LightningClient, table: str, limit: int = 20) -> Loaded:
    """The table's rows as Lightning serves them: one per key (`latest`) or every version (`history`)."""
    cfg = load_config().tables.get(table)
    if cfg is None:
        return Loaded(error=f"{table} is not a Lightning table")
    order = f" ORDER BY {cfg.version} DESC" if cfg.version else ""
    limit = max(1, min(int(limit), 200))
    return safely(lambda: client.query(f"SELECT * FROM {table}{order} LIMIT {limit}"),
                  "the Lightning API is not reachable; start it with scripts/start.sh")


def topic_tail(settings: Settings, table: str, count: int = 20, consumer: Any = None) -> Loaded:
    """The newest raw Kafka messages of the topic behind a Lightning table."""
    cfg = load_config().tables.get(table)
    if cfg is None:
        return Loaded(error=f"{table} is not a Lightning table")
    return safely(lambda: explorer.tail_topic(consumer or explorer._consumer(settings), cfg.topic, count),
                  "Kafka is not reachable; start the stack with scripts/start.sh")


def key_side_by_side(settings: Settings, client: LightningClient, table: str, key_values: dict[str, str],
                     consumer: Any = None) -> tuple[Loaded, Loaded]:
    """(raw Kafka versions of the key, the Lightning row for it): the two halves of the explorer view."""
    try:
        view = explorer.key_view(settings, table, key_values, client, consumer)
    except StreamhouseError as exc:
        failed = Loaded(error=str(exc))
        return failed, failed
    except Exception as exc:  # noqa: BLE001
        failed = Loaded(error=f"lookup failed ({exc.__class__.__name__}); is the stack running?")
        return failed, failed
    return Loaded(rows=view.kafka_messages), Loaded(rows=view.lightning_rows)


def sample_key(client: LightningClient, table: str) -> dict[str, str]:
    """A real key to pre-fill the lookup form (the newest row's key), or {} when the table is empty."""
    cfg = load_config().tables.get(table)
    if cfg is None:
        return {}
    rows = latest_rows(client, table, 1).rows
    return {c: str(rows[0][c]) for c in cfg.key} if rows and all(c in rows[0] for c in cfg.key) else {}


# ---- business pages --------------------------------------------------------------------------------------

def at_risk_orders(client: LightningClient) -> Loaded:
    return safely(lambda: client.query(AT_RISK_SQL), "the Lightning API is not reachable")


def sku_health(client: LightningClient) -> Loaded:
    return safely(lambda: client.query(SKU_SQL), "the Lightning API is not reachable")


def alerts_feed(client: LightningClient) -> Loaded:
    return safely(lambda: client.query(ALERTS_SQL), "the Lightning API is not reachable")


def risk_counts(client: LightningClient) -> Loaded:
    """Orders per SLA risk level: the total is the table's row count, HIGH and BREACHED come from filters
    (each capped at 200 rows by Lightning), and OK is the remainder."""
    def load() -> list[dict[str, Any]]:
        total = next((t["rows"] for t in client.health().get("tables", []) if t["table_name"] == "order_state"), 0)
        risky = {risk: len(client.query(RISK_SQL.format(risk=risk))) for risk in ("HIGH", "BREACHED")}
        counts = {"OK": max(total - sum(risky.values()), 0), **risky}
        return [{"sla_risk": k, "orders": v} for k, v in counts.items()]
    return safely(load, "the Lightning API is not reachable")


def iceberg_report(settings: Settings, days: int = 7) -> Loaded:
    """The analytics report (rows = one dict holding every query result) from the Iceberg tables."""
    def load() -> list[dict[str, Any]]:
        from streamhouse_retail import analytics
        return [analytics.run_report(analytics.load_frames(settings), days)]
    return safely(load, "the Iceberg catalog is not reachable; run scripts/start.sh and start Tableflow")


def iceberg_status(settings: Settings) -> Loaded:
    def load() -> list[dict[str, Any]]:
        from streamhouse_retail import tableflow
        return [{"table": r.table, "mode": r.mode, "snapshots": r.snapshots, "records": r.records,
                 "last_commit_utc": r.last_commit.strftime("%Y-%m-%d %H:%M:%S") if r.last_commit else None}
                for r in tableflow.table_status(settings)]
    return safely(load, "the Iceberg catalog is not reachable")


# ---- component health ------------------------------------------------------------------------------------

def _get(url: str, timeout: float = 3.0) -> Any:
    resp = requests.get(url, timeout=timeout)
    resp.raise_for_status()
    return resp.json() if resp.content else {}


def component_health(settings: Settings, http_get: Callable[[str], Any] = _get,
                     kafka_probe: Callable[[Settings], int] | None = None) -> list[dict[str, Any]]:
    """Probe each component once. Returns [{component, up, detail}]; never raises."""
    def kafka() -> str:
        probe = kafka_probe or _kafka_topic_count
        return f"{probe(settings)} topics"

    def flink() -> str:
        overview = http_get(f"{settings.flink_rest_url.rstrip('/')}/overview")
        return f"{overview.get('jobs-running', 0)} jobs running, {overview.get('slots-available', 0)} free slots"

    def lightning() -> str:
        tables = http_get(f"{settings.lightning_url.rstrip('/')}/health").get("tables", [])
        return f"{len(tables)} tables, {sum(t.get('rows', 0) for t in tables)} rows"

    def iceberg() -> str:
        http_get(f"{settings.iceberg_catalog_url.rstrip('/')}/v1/config")
        return "REST catalog answering"

    checks: list[tuple[str, Callable[[], str]]] = [("Kafka", kafka), ("Flink", flink)]
    if not settings.is_cloud:
        checks += [("Lightning API", lightning), ("Iceberg REST catalog", iceberg)]
    out = []
    for name, check in checks:
        try:
            out.append({"component": name, "up": True, "detail": check()})
        except Exception as exc:  # noqa: BLE001 - a probe must never break the page
            out.append({"component": name, "up": False, "detail": f"not reachable ({exc.__class__.__name__})"})
    return out


def _kafka_topic_count(settings: Settings) -> int:
    from confluent_kafka.admin import AdminClient
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap, "broker.address.family": "v4",
                         "socket.timeout.ms": 3000, **settings.kafka_security})
    return len([t for t in admin.list_topics(timeout=3).topics if not t.startswith("_")])
