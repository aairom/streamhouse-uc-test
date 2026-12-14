"""Historical analytics over the Iceberg tables that Tableflow maintains (PyIceberg + DuckDB).

Lightning Tables answer "what is true right now"; Iceberg answers "what happened over the last days".

    python -m streamhouse_retail.analytics report [--days 7]   business questions -> output/<ts>_analytics_report.{json,md}
    python -m streamhouse_retail.analytics time-travel          the same table at its first and latest snapshot
    python -m streamhouse_retail.analytics schema-evolution     add a column to a scratch table without rewriting data

The reporting window ends at the newest order in the data (the demo clock is simulated), not at wall-clock now.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from streamhouse_retail.config import Settings, load_settings
from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.logging_utils import get_logger, setup_logging
from streamhouse_retail.tableflow import load_config, load_table, open_catalog

log = get_logger(__name__)
SCRATCH_TABLE = "schema_demo"

# Each query sees these views (registered by `connect`): orders, shipments, alerts, kpis (newest row per kpi_key).
QUERIES: dict[str, str] = {
    "sla_summary": """
        WITH w AS (SELECT * FROM orders WHERE order_ts >= (SELECT max(order_ts) FROM orders) - to_days(?)),
             a AS (SELECT order_id, bool_or(sla_risk = 'BREACHED') AS breached FROM alerts GROUP BY order_id)
        SELECT count(*) AS orders,
               count(a.order_id) AS orders_at_risk,
               coalesce(sum(CASE WHEN a.breached THEN 1 ELSE 0 END), 0) AS orders_breached,
               round(100.0 * count(a.order_id) / nullif(count(*), 0), 2) AS at_risk_pct,
               round(100.0 * coalesce(sum(CASE WHEN a.breached THEN 1 ELSE 0 END), 0) / nullif(count(*), 0), 2)
                   AS breach_pct
        FROM w LEFT JOIN a USING (order_id)""",
    "order_to_ship_hours": """
        WITH w AS (SELECT * FROM orders WHERE order_ts >= (SELECT max(order_ts) FROM orders) - to_days(?)),
             s AS (SELECT order_id, min(event_ts) AS shipped_ts FROM shipments WHERE status = 'SHIPPED'
                   GROUP BY order_id)
        SELECT w.warehouse, count(*) AS shipped_orders,
               round(avg(date_diff('second', w.order_ts, s.shipped_ts)) / 3600.0, 2) AS avg_hours
        FROM w JOIN s USING (order_id) GROUP BY w.warehouse ORDER BY avg_hours DESC""",
    "alert_drivers_by_sku": """
        SELECT a.sku, a.risk_reason, count(DISTINCT a.order_id) AS orders
        FROM alerts a JOIN orders o USING (order_id)
        WHERE o.order_ts >= (SELECT max(order_ts) FROM orders) - to_days(?)
        GROUP BY a.sku, a.risk_reason ORDER BY orders DESC, a.sku LIMIT 10""",
    "alert_drivers_by_warehouse": """
        SELECT a.warehouse, a.carrier, a.risk_reason, count(DISTINCT a.order_id) AS orders
        FROM alerts a JOIN orders o USING (order_id)
        WHERE o.order_ts >= (SELECT max(order_ts) FROM orders) - to_days(?)
        GROUP BY a.warehouse, a.carrier, a.risk_reason ORDER BY orders DESC, a.warehouse LIMIT 10""",
    "warehouse_kpis": """
        SELECT warehouse, sum(events) AS events, sum(shipped) AS shipped, sum(delivered) AS delivered,
               sum(late_deliveries) AS late_deliveries, sum(delayed) AS delayed, sum(backordered) AS backordered
        FROM kpis WHERE window_start >= (SELECT max(window_start) FROM kpis) - to_days(?)
        GROUP BY warehouse ORDER BY warehouse""",
}


def connect(frames: dict[str, Any]) -> Any:
    """In-memory DuckDB with the four Iceberg tables as views; the KPI view keeps the newest row per key."""
    import duckdb
    con = duckdb.connect(":memory:")
    for name, table in frames.items():
        con.register(f"raw_{name}", table)
    con.execute("CREATE VIEW orders AS SELECT * FROM raw_orders")
    con.execute("CREATE VIEW shipments AS SELECT * FROM raw_shipment_events")
    con.execute("CREATE VIEW alerts AS SELECT * FROM raw_sla_breach_alerts")
    # Tableflow appends every version of a keyed row; like Lightning, readers keep the newest per key.
    con.execute("CREATE VIEW kpis AS SELECT * FROM raw_fulfilment_kpis "
                "QUALIFY row_number() OVER (PARTITION BY kpi_key ORDER BY window_end DESC) = 1")
    return con


def load_frames(settings: Settings, catalog: Any = None) -> dict[str, Any]:
    """Read every Tableflow table as an Arrow table. A table that does not exist yet is an error with a hint."""
    cfg = load_config()
    catalog = catalog or open_catalog(settings)
    frames: dict[str, Any] = {}
    for topic in ("orders", "shipment_events", "sla_breach_alerts", "fulfilment_kpis"):
        try:
            frames[topic] = load_table(catalog, settings, cfg.table_id(topic)).scan().to_arrow()
        except Exception as exc:  # noqa: BLE001 - NoSuchTableError, REST and S3 errors
            hint = ("; run: python -m streamhouse_retail.tableflow start"
                    if exc.__class__.__name__ == "NoSuchTableError" else "")
            raise StreamhouseError(f"cannot read Iceberg table {topic}: {exc.__class__.__name__}{hint}") from exc
    return frames


def run_report(frames: dict[str, Any], days: int = 7) -> dict[str, Any]:
    """Run every business question and return plain Python rows."""
    if days < 1:
        raise StreamhouseError("--days must be at least 1")
    con = connect(frames)
    try:
        results: dict[str, Any] = {"window_days": days, "generated_at": datetime.now(timezone.utc).isoformat()}
        for name, sql in QUERIES.items():
            cur = con.execute(sql, [days])
            cols = [d[0] for d in cur.description]
            results[name] = [dict(zip(cols, row)) for row in cur.fetchall()]
        return results
    finally:
        con.close()


def render_markdown(results: dict[str, Any]) -> str:
    def table(rows: list[dict[str, Any]]) -> str:
        if not rows:
            return "_no rows_\n"
        cols = list(rows[0])
        lines = ["| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
        lines += ["| " + " | ".join(str(r[c]) for c in cols) + " |" for r in rows]
        return "\n".join(lines) + "\n"

    titles = {
        "sla_summary": "SLA breach rate",
        "order_to_ship_hours": "Average order-to-ship time by warehouse (hours)",
        "alert_drivers_by_sku": "SKUs behind the most SLA alerts",
        "alert_drivers_by_warehouse": "Warehouses and carriers behind the most SLA alerts",
        "warehouse_kpis": "Fulfilment KPIs by warehouse (hourly windows, newest version of each)",
    }
    out = [f"# Streamhouse retail: analytics over Apache Iceberg\n",
           f"Window: last {results['window_days']} day(s) of data. Generated {results['generated_at']}.\n"]
    for key, title in titles.items():
        out += [f"## {title}\n", table(results[key])]
    return "\n".join(out)


def write_report(results: dict[str, Any], output_dir: Path, now: datetime | None = None) -> list[Path]:
    """Write `<YYYYmmdd_HHMMSS>_analytics_report.json` and `.md` to the output folder."""
    stamp = (now or datetime.now()).strftime("%Y%m%d_%H%M%S")
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / f"{stamp}_analytics_report.json"
    md_path = output_dir / f"{stamp}_analytics_report.md"
    json_path.write_text(json.dumps(results, indent=2, default=str), encoding="utf-8")
    md_path.write_text(render_markdown(results), encoding="utf-8")
    return [json_path, md_path]


# ---- time travel and schema evolution ---------------------------------------------------------------

def time_travel(settings: Settings, topic: str = "orders", catalog: Any = None) -> dict[str, Any]:
    """Row counts of one table at its first and at its latest snapshot (Iceberg keeps every snapshot)."""
    catalog = catalog or open_catalog(settings)
    table = load_table(catalog, settings, load_config().table_id(topic))
    snaps = sorted(table.metadata.snapshots, key=lambda s: s.timestamp_ms)
    if len(snaps) < 2:
        raise StreamhouseError(f"{topic} has {len(snaps)} snapshot(s); wait for a few Flink checkpoints (15 s each)")

    def at(snap: Any) -> dict[str, Any]:
        rows = table.scan(snapshot_id=snap.snapshot_id).to_arrow().num_rows
        return {"snapshot_id": snap.snapshot_id, "rows": rows,
                "committed_at": datetime.fromtimestamp(snap.timestamp_ms / 1000, tz=timezone.utc).isoformat()}

    first, last = at(snaps[0]), at(snaps[-1])
    return {"table": topic, "snapshots": len(snaps), "first": first, "latest": last,
            "rows_added_since_first": last["rows"] - first["rows"]}


def schema_evolution(settings: Settings, catalog: Any = None) -> dict[str, Any]:
    """Add a column to a scratch Iceberg table: old rows read the new column as NULL, no data is rewritten."""
    import pyarrow as pa
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, StringType

    catalog = catalog or open_catalog(settings)
    ident = f"{load_config().database}.{SCRATCH_TABLE}"
    try:
        catalog.drop_table(ident)
    except Exception as exc:  # noqa: BLE001 - table not existing yet is the normal case
        if exc.__class__.__name__ != "NoSuchTableError":
            raise StreamhouseError(f"cannot reset {ident}: {exc.__class__.__name__}") from exc
    schema = Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "note", StringType(), required=False))
    catalog.create_table(ident, schema=schema)
    table = load_table(catalog, settings, ident)
    v1 = pa.table({"id": pa.array([1, 2], pa.int64()), "note": ["before", "before"]})
    table.append(v1)
    columns_before = [f.name for f in table.schema().fields]
    with table.update_schema() as update:
        update.add_column("priority", StringType())
    table = load_table(catalog, settings, ident)
    v2 = pa.table({"id": pa.array([3], pa.int64()), "note": ["after"], "priority": ["HIGH"]})
    table.append(v2)
    rows = table.scan().to_arrow().to_pylist()
    return {"table": ident, "columns_before": columns_before,
            "columns_after": [f.name for f in table.schema().fields],
            "rows": sorted(rows, key=lambda r: r["id"]), "snapshots": len(table.metadata.snapshots)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Historical analytics over Iceberg (PyIceberg + DuckDB).")
    parser.add_argument("command", choices=["report", "time-travel", "schema-evolution"])
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--table", default="orders", help="table for time-travel")
    args = parser.parse_args(argv)
    setup_logging()
    settings = load_settings()
    if settings.is_cloud:
        log.error("in the cloud profile query the Tableflow Iceberg tables with Athena, Snowflake or Trino")
        return 2
    try:
        if args.command == "report":
            results = run_report(load_frames(settings), args.days)
            for path in write_report(results, settings.output_dir):
                print(path)
            print(render_markdown(results))
        elif args.command == "time-travel":
            print(json.dumps(time_travel(settings, args.table), indent=2))
        else:
            print(json.dumps(schema_evolution(settings), indent=2, default=str))
    except StreamhouseError as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
