"""Tableflow (local emulation): materialise Kafka topics as Apache Iceberg tables.

Confluent Tableflow keeps an Iceberg table in step with a Kafka topic and its schema, with no pipeline
to build. Locally one Flink job per topic does the same thing (Kafka -> Iceberg REST catalog -> S3), and a
snapshot is committed on every successful Flink checkpoint. The tables come straight from the topic
contract in `topics.py`, so Kafka, Flink, Lightning and Iceberg share one schema.

    python -m streamhouse_retail.tableflow start [--only TOPIC]    submit the Tableflow jobs (idempotent)
    python -m streamhouse_retail.tableflow status                  Iceberg snapshots per table
    python -m streamhouse_retail.tableflow stop [--only TOPIC]     cancel the jobs
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import yaml

from streamhouse_retail.config import PROJECT_ROOT, Settings, load_settings
from streamhouse_retail.errors import ConfigError, FlinkGatewayError, StreamhouseError
from streamhouse_retail.flink_gateway import JOB_PREFIX, FlinkGatewayClient
from streamhouse_retail.flink_sql import source_ddl, substitute
from streamhouse_retail.flinkjobs import client_from, template_values
from streamhouse_retail.logging_utils import get_logger, setup_logging
from streamhouse_retail.topics import check_identifier, flink_type, get_topic

log = get_logger(__name__)
CONFIG_PATH = PROJECT_ROOT / "config" / "tableflow.yaml"
Mode = Literal["append", "upsert"]


@dataclass(frozen=True)
class TableflowConfig:
    catalog: str
    database: str
    topics: dict[str, Mode]

    def table_id(self, topic: str) -> str:
        return f"{self.database}.{topic}"


def load_config(path: Path = CONFIG_PATH) -> TableflowConfig:
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigError(f"cannot read Tableflow config {path}: {exc}") from exc
    topics: dict[str, Mode] = {}
    for name, spec in (raw.get("topics") or {}).items():
        topic = get_topic(name)
        mode = (spec or {}).get("mode", "append")
        if mode not in ("append", "upsert"):
            raise ConfigError(f"{name}: mode must be append or upsert")
        if mode == "upsert" and topic.semantics != "upsert":
            raise ConfigError(f"{name}: an upsert Iceberg table needs a keyed (upsert) topic")
        topics[name] = mode
    if not topics:
        raise ConfigError(f"{path} enables no topics")
    return TableflowConfig(check_identifier(raw.get("catalog", "ice")),
                           check_identifier(raw.get("database", "retail")), topics)


def job_name(topic: str) -> str:
    return f"{JOB_PREFIX}tableflow-{topic}"


def catalog_ddl(cfg: TableflowConfig) -> str:
    """CREATE CATALOG for the Iceberg REST catalog whose files live in S3 (SeaweedFS locally)."""
    options = {
        "type": "iceberg",
        "catalog-type": "rest",
        "uri": "${ICEBERG_CATALOG_URL}",
        "warehouse": "${ICEBERG_WAREHOUSE}",
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "s3.endpoint": "${S3_ENDPOINT}",
        "s3.path-style-access": "true",
        "s3.access-key-id": "${S3_ACCESS_KEY}",
        "s3.secret-access-key": "${S3_SECRET_KEY}",
        "client.region": "${S3_REGION}",
    }
    body = ",\n".join(f"  '{k}' = '{v}'" for k, v in options.items())
    return f"CREATE CATALOG IF NOT EXISTS {cfg.catalog} WITH (\n{body}\n)"


def table_ddl(cfg: TableflowConfig, topic: str) -> str:
    """The Iceberg table for a topic: same columns, format v2, and upsert writes for keyed tables."""
    spec = get_topic(topic)
    mode = cfg.topics[topic]
    lines = [f"  `{c.name}` {flink_type(c)}" for c in spec.columns]
    options = {"format-version": "2", "write.format.default": "parquet"}
    if mode == "upsert":
        lines.append(f"  PRIMARY KEY (`{spec.key}`) NOT ENFORCED")
        options["write.upsert.enabled"] = "true"
    opts = ",\n".join(f"  '{k}' = '{v}'" for k, v in options.items())
    return (f"CREATE TABLE IF NOT EXISTS {cfg.catalog}.{cfg.database}.{topic} (\n" + ",\n".join(lines)
            + f"\n) WITH (\n{opts}\n)")


def job_statements(cfg: TableflowConfig, topic: str, values: dict[str, str]) -> list[str]:
    """Everything one Tableflow job needs, in order, ready to run in a fresh SQL Gateway session."""
    spec = get_topic(topic)
    source = f"tf_{topic}"
    columns = ", ".join(f"`{c}`" for c in spec.column_names)
    statements = [
        catalog_ddl(cfg),
        f"CREATE DATABASE IF NOT EXISTS {cfg.catalog}.{cfg.database}",
        source_ddl(topic, source, cfg.topics[topic], group=f"streamhouse-tableflow-{topic}"),
        table_ddl(cfg, topic),
        f"SET 'pipeline.name' = '{job_name(topic)}'",
        f"INSERT INTO {cfg.catalog}.{cfg.database}.{topic} SELECT {columns} FROM {source}",
    ]
    return [substitute(s, values) for s in statements]


def start(client: FlinkGatewayClient, settings: Settings, cfg: TableflowConfig | None = None,
          only: str | None = None) -> dict[str, str]:
    """Start a Tableflow job for every enabled topic that has none running. {topic: 'started' | 'running'}."""
    cfg = cfg or load_config()
    topics = [t for t in cfg.topics if not only or t == only]
    if not topics:
        raise StreamhouseError(f"{only!r} is not enabled in config/tableflow.yaml: {', '.join(cfg.topics)}")
    values = template_values(settings)
    client.wait_ready(60)
    running = client.running_job_names()
    outcome: dict[str, str] = {}
    for topic in topics:
        if job_name(topic) in running:
            outcome[topic] = "running"
            continue
        log.info("starting Tableflow for topic %s (%s)", topic, cfg.topics[topic])
        with client.session(job_name(topic)) as session:
            for stmt in job_statements(cfg, topic, values):
                client.execute(session, stmt)
        outcome[topic] = "started"
    return outcome


def stop(client: FlinkGatewayClient, only: str | None = None) -> list[str]:
    stopped = []
    for name, job_id in client.running_job_names(f"{JOB_PREFIX}tableflow-").items():
        if only and not name.endswith(f"-{only}"):
            continue
        client.cancel_job(job_id)
        stopped.append(name)
    return stopped


# ---- reading the Iceberg tables back (PyIceberg) ----------------------------------------------

def catalog_properties(settings: Settings) -> dict[str, str]:
    """PyIceberg properties for the REST catalog; the S3 settings are the host-side endpoint."""
    return {
        "type": "rest",
        "uri": settings.iceberg_catalog_url,
        "warehouse": settings.iceberg_warehouse,
        "s3.endpoint": settings.s3_endpoint,
        "s3.access-key-id": settings.s3_access_key,
        "s3.secret-access-key": settings.s3_secret_key,
        "s3.region": settings.s3_region,
        "s3.path-style-access": "true",
    }


def open_catalog(settings: Settings) -> Any:
    from pyiceberg.catalog import load_catalog
    try:
        return load_catalog("streamhouse", **catalog_properties(settings))
    except Exception as exc:  # noqa: BLE001 - requests/pyiceberg raise many types when the catalog is down
        raise StreamhouseError(f"Iceberg REST catalog not reachable at {settings.iceberg_catalog_url}: "
                               f"{exc.__class__.__name__}") from exc


def load_table(catalog: Any, settings: Settings, table_id: str) -> Any:
    """Load an Iceberg table and make sure its file IO uses the host-side S3 endpoint.

    The REST catalog hands out the endpoint it uses inside the compose network (`seaweedfs:8333`),
    which a process on the host cannot resolve, so the client settings win.
    """
    from pyiceberg.io import load_file_io
    table = catalog.load_table(table_id)
    table.io = load_file_io({**table.io.properties, **{k: v for k, v in catalog_properties(settings).items()
                                                       if k.startswith("s3.")}}, table.metadata_location)
    return table


@dataclass
class TableStatus:
    table: str
    mode: str
    snapshots: int
    records: int | None
    last_commit: datetime | None


def table_status(settings: Settings, cfg: TableflowConfig | None = None, catalog: Any = None) -> list[TableStatus]:
    """Snapshot count, row estimate and last commit time of every Tableflow table that exists."""
    cfg = cfg or load_config()
    catalog = catalog or open_catalog(settings)
    out: list[TableStatus] = []
    for topic, mode in cfg.topics.items():
        try:
            table = catalog.load_table(cfg.table_id(topic))
        except Exception as exc:  # noqa: BLE001 - pyiceberg raises NoSuchTableError/RESTError subclasses
            if exc.__class__.__name__ in ("NoSuchTableError", "NoSuchNamespaceError"):
                continue
            raise StreamhouseError(f"cannot read Iceberg table {topic}: {exc}") from exc
        snaps = table.metadata.snapshots
        current = table.current_snapshot()
        total = (current.summary or {}).get("total-records") if current and current.summary else None
        last = (datetime.fromtimestamp(current.timestamp_ms / 1000, tz=timezone.utc) if current else None)
        out.append(TableStatus(topic, mode, len(snaps), int(total) if total is not None else None, last))
    return out


def format_status(rows: list[TableStatus]) -> str:
    if not rows:
        return "no Iceberg tables yet; run: python -m streamhouse_retail.tableflow start"
    head = f"{'ICEBERG TABLE':20} {'MODE':7} {'SNAPSHOTS':>9} {'RECORDS':>9}  LAST COMMIT (UTC)"
    lines = [head, "-" * len(head)]
    for r in rows:
        last = r.last_commit.strftime("%Y-%m-%d %H:%M:%S") if r.last_commit else "-"
        lines.append(f"{r.table:20} {r.mode:7} {r.snapshots:>9} {'' if r.records is None else r.records:>9}  {last}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tableflow: Kafka topics as Apache Iceberg tables.")
    parser.add_argument("command", choices=["start", "status", "stop"])
    parser.add_argument("--only", help="topic to act on")
    args = parser.parse_args(argv)
    setup_logging()
    settings = load_settings()
    if settings.is_cloud:
        log.error("the cloud profile uses Confluent Tableflow itself: see terraform/confluent-cloud")
        return 2
    try:
        if args.command == "status":
            print(format_status(table_status(settings)))
            return 0
        client = client_from(settings)
        if args.command == "start":
            for topic, state in start(client, settings, only=args.only).items():
                print(f"{state:8} {job_name(topic)}")
        else:
            print("stopped: " + (", ".join(stop(client, args.only)) or "nothing"))
    except (FlinkGatewayError, StreamhouseError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
