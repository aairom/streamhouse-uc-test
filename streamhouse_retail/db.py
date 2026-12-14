"""Small database facade over SQLite (default, local) and PostgreSQL (production-grade profile).

SQL written for this module uses `?` placeholders; they are translated for PostgreSQL.
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence
from urllib.parse import urlparse

from streamhouse_retail.config import PROJECT_ROOT
from streamhouse_retail.errors import ConfigError
from streamhouse_retail.logging_utils import get_logger

log = get_logger(__name__)
SCHEMA_DIR = PROJECT_ROOT / "db"


def backend_of(url: str) -> str:
    scheme = urlparse(url).scheme.lower()
    if scheme == "sqlite":
        return "sqlite"
    if scheme in ("postgres", "postgresql"):
        return "postgres"
    raise ConfigError(f"DATABASE_URL must start with sqlite:/// or postgresql://, got scheme {scheme!r}")


def _sqlite_path(url: str) -> str:
    # sqlite:///relative.db  or  sqlite:////abs/path.db  or  sqlite://:memory:
    rest = url[len("sqlite://"):]
    if rest in (":memory:", "/:memory:"):
        return ":memory:"
    return rest[1:] if rest.startswith("/") else rest


class Database:
    """Thread-safe single-connection wrapper. Cheap, predictable and enough for a demo."""

    def __init__(self, url: str) -> None:
        self.url = url
        self.backend = backend_of(url)
        self._lock = threading.RLock()
        self._conn = self._connect()

    # ---- connection ----------------------------------------------------------------------------
    def _connect(self) -> Any:
        if self.backend == "sqlite":
            path = _sqlite_path(self.url)
            if path != ":memory:":
                Path(path).parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(path, check_same_thread=False, timeout=30)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=30000")
            return conn
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as exc:  # pragma: no cover - dependency is in requirements.txt
            raise ConfigError("psycopg is required for PostgreSQL; run: uv pip install psycopg[binary]") from exc
        try:
            return psycopg.connect(self.url, autocommit=False, row_factory=dict_row, connect_timeout=10)
        except psycopg.Error as exc:
            raise ConfigError(f"cannot connect to PostgreSQL ({exc.__class__.__name__}); check DATABASE_URL") from exc

    def _sql(self, sql: str) -> str:
        return sql.replace("?", "%s") if self.backend == "postgres" else sql

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ---- statements ----------------------------------------------------------------------------
    @contextmanager
    def transaction(self) -> Iterator[None]:
        with self._lock:
            try:
                yield
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        with self.transaction():
            cur = self._conn.execute(self._sql(sql), tuple(params))
            return cur.rowcount

    def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> None:
        data = [tuple(r) for r in rows]
        if not data:
            return
        with self.transaction():
            if self.backend == "sqlite":
                self._conn.executemany(sql, data)
            else:
                with self._conn.cursor() as cur:
                    cur.executemany(self._sql(sql), data)

    def executescript(self, script: str) -> None:
        with self._lock:
            if self.backend == "sqlite":
                self._conn.executescript(script)
            else:
                with self.transaction():
                    for stmt in (s.strip() for s in script.split(";")):
                        if stmt:
                            self._conn.execute(stmt)

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        with self._lock:
            try:
                cur = self._conn.execute(self._sql(sql), tuple(params))
                rows = cur.fetchall()
                if self.backend == "postgres":
                    self._conn.commit()
            except Exception:
                if self.backend == "postgres":
                    self._conn.rollback()
                raise
            return [dict(r) for r in rows]

    def table_exists(self, name: str) -> bool:
        if self.backend == "sqlite":
            rows = self.query("SELECT name FROM sqlite_master WHERE type='table' AND name = ?", (name,))
        else:
            rows = self.query("SELECT tablename FROM pg_tables WHERE schemaname = current_schema() AND tablename = ?",
                              (name,))
        return bool(rows)


def init_schema(db: Database) -> None:
    """Create reference tables from the backend-specific schema file (idempotent)."""
    path = SCHEMA_DIR / f"schema.{db.backend}.sql"
    if not path.exists():
        raise ConfigError(f"schema file missing: {path}")
    db.executescript(path.read_text(encoding="utf-8"))
    log.info("schema ready (%s)", db.backend)
