"""Lightning serving store: one table per enabled topic, filled with idempotent, version-aware upserts.

`latest` tables keep one row per key and ignore a message older than the stored version (so replays and
out-of-order delivery are harmless). `history` tables keep every version, like Lightning's raw output.
A tombstone (null value) deletes the row in `latest` tables.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Literal

import yaml

from streamhouse_retail.config import PROJECT_ROOT
from streamhouse_retail.db import Database
from streamhouse_retail.errors import ConfigError, StreamhouseError
from streamhouse_retail.logging_utils import get_logger
from streamhouse_retail.topics import check_identifier, get_topic, sql_type, validate_record

log = get_logger(__name__)
CONFIG_PATH = PROJECT_ROOT / "config" / "lightning.yaml"
META_TABLE = "lightning_meta"


@dataclass(frozen=True)
class LightningTable:
    name: str                       # table name served by the API
    topic: str                      # Kafka topic it is built from
    key: tuple[str, ...]
    version: str | None
    mode: Literal["latest", "history"]


@dataclass(frozen=True)
class LightningConfig:
    tables: dict[str, LightningTable]
    max_rows: int = 200
    timeout_seconds: float = 5.0
    max_query_chars: int = 2000

    @property
    def topics(self) -> list[str]:
        return sorted({t.topic for t in self.tables.values()})


def load_config(path: Path = CONFIG_PATH) -> LightningConfig:
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigError(f"cannot read Lightning config {path}: {exc}") from exc
    tables: dict[str, LightningTable] = {}
    for name, spec in (raw.get("topics") or {}).items():
        check_identifier(name)
        topic = spec.get("topic", name)
        topic_spec = get_topic(topic)
        key = tuple(spec.get("key") or [])
        mode = spec.get("mode", "latest")
        version = spec.get("version")
        if mode not in ("latest", "history"):
            raise ConfigError(f"{name}: mode must be latest or history")
        if not key:
            raise ConfigError(f"{name}: key is required")
        for col in (*key, *([version] if version else [])):
            topic_spec.column(col)
        if mode == "history" and not version:
            raise ConfigError(f"{name}: history tables need a version column")
        tables[name] = LightningTable(name, topic, key, version, mode)
    if not tables:
        raise ConfigError(f"{path} enables no topics")
    q = raw.get("query") or {}
    return LightningConfig(tables, int(q.get("max_rows", 200)), float(q.get("timeout_seconds", 5)),
                           int(q.get("max_query_chars", 2000)))


class LightningStore:
    def __init__(self, db: Database, config: LightningConfig) -> None:
        self.db, self.config = db, config
        self._upserts: dict[str, str] = {}

    # ---- schema --------------------------------------------------------------------------------
    def create_tables(self) -> None:
        self.db.execute(f"CREATE TABLE IF NOT EXISTS {META_TABLE} (table_name TEXT PRIMARY KEY, "
                        "topic TEXT NOT NULL, last_message_at TEXT, rows_applied INTEGER NOT NULL DEFAULT 0)")
        for table in self.config.tables.values():
            spec = get_topic(table.topic)
            cols = [f"{c.name} {sql_type(c, self.db.backend)}" for c in spec.columns]
            pk = ", ".join(table.key)
            self.db.execute(f"CREATE TABLE IF NOT EXISTS {check_identifier(table.name)} "
                            f"({', '.join(cols)}, PRIMARY KEY ({pk}))")
            self.db.execute(f"INSERT INTO {META_TABLE} (table_name, topic, rows_applied) VALUES (?, ?, 0) "
                            "ON CONFLICT (table_name) DO NOTHING", (table.name, table.topic))
        log.info("lightning tables ready: %s", ", ".join(self.config.tables))

    def reset(self) -> None:
        for table in self.config.tables.values():
            self.db.execute(f"DELETE FROM {check_identifier(table.name)}")
        self.db.execute(f"UPDATE {META_TABLE} SET rows_applied = 0, last_message_at = NULL")

    # ---- writes --------------------------------------------------------------------------------
    def _upsert_sql(self, table: LightningTable) -> str:
        if table.name in self._upserts:
            return self._upserts[table.name]
        spec = get_topic(table.topic)
        cols = spec.column_names
        sets = ", ".join(f"{c} = excluded.{c}" for c in cols if c not in table.key)
        sql = (f"INSERT INTO {table.name} ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)}) "
               f"ON CONFLICT ({', '.join(table.key)}) DO ")
        if not sets:
            sql += "NOTHING"
        elif table.version and table.mode == "latest":
            sql += f"UPDATE SET {sets} WHERE excluded.{table.version} >= {table.name}.{table.version}"
        else:
            sql += f"UPDATE SET {sets}"
        self._upserts[table.name] = sql
        return sql

    def apply(self, topic: str, messages: Iterable[tuple[str | None, dict[str, Any] | None]]) -> int:
        """Apply a batch of (key, value) messages from `topic` to every table built from it."""
        targets = [t for t in self.config.tables.values() if t.topic == topic]
        if not targets:
            return 0
        spec = get_topic(topic)
        rows: list[dict[str, Any]] = []
        deletes: list[dict[str, Any]] = []
        skipped = 0
        for key, value in messages:
            if value is None:
                if key is not None:
                    deletes.append({spec.key: key})
                continue
            try:
                rows.append(validate_record(spec, value))
            except StreamhouseError as exc:
                skipped += 1
                log.warning("skipping invalid %s message: %s", topic, exc)
        applied = 0
        with self.db.transaction():
            for table in targets:
                if rows:
                    self.db.executemany(self._upsert_sql(table),
                                        [[r[c] for c in spec.column_names] for r in rows])
                if deletes and table.mode == "latest" and table.key == (spec.key,):
                    for d in deletes:
                        self.db.execute(f"DELETE FROM {table.name} WHERE {spec.key} = ?", (d[spec.key],))
                applied += len(rows)
                self.db.execute(f"UPDATE {META_TABLE} SET rows_applied = rows_applied + ?, "
                                "last_message_at = ? WHERE table_name = ?",
                                (len(rows), _utc_now(), table.name))
        if skipped:
            log.warning("%d invalid %s messages skipped", skipped, topic)
        return applied

    # ---- reads ---------------------------------------------------------------------------------
    def status(self) -> list[dict[str, Any]]:
        out = []
        for meta in self.db.query(f"SELECT * FROM {META_TABLE} ORDER BY table_name"):
            if meta["table_name"] not in self.config.tables:
                continue
            count = self.db.query(f"SELECT COUNT(*) AS n FROM {check_identifier(meta['table_name'])}")[0]["n"]
            out.append({**meta, "rows": count, "mode": self.config.tables[meta["table_name"]].mode})
        return out


def _utc_now() -> str:
    from datetime import UTC, datetime

    from streamhouse_retail.topics import fmt_ts
    return fmt_ts(datetime.now(UTC))
