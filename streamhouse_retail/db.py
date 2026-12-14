"""Small database facade over SQLite (default, local) and PostgreSQL (production-grade profile).

SQL written for this module uses `?` placeholders; they are translated for PostgreSQL.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence
from urllib.parse import urlparse

from streamhouse_retail.config import PROJECT_ROOT
from streamhouse_retail.errors import ConfigError, QueryRejected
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

    def query_limited(self, sql: str, max_rows: int, timeout: float,
                      allowed_tables: Iterable[str] | None = None) -> tuple[list[str], list[list[Any]], bool]:
        """Run an untrusted, already-validated SELECT with a row cap and a time limit.

        Returns (columns, rows, truncated). SQLite: the connection is switched to query_only, an authorizer
        allows only reads of `allowed_tables` and a progress handler aborts slow queries. PostgreSQL: the
        transaction is READ ONLY with a statement_timeout (also use a read-only role in production).
        """
        allowed = {t.lower() for t in allowed_tables} if allowed_tables is not None else None
        with self._lock:
            try:
                if self.backend == "sqlite":
                    return self._sqlite_limited(sql, max_rows, timeout, allowed)
                return self._postgres_limited(sql, max_rows, timeout)
            except QueryRejected:
                raise
            except Exception as exc:
                text = str(exc)
                if "interrupt" in text.lower() or "timeout" in text.lower() or "canceling" in text.lower():
                    raise QueryRejected(f"query exceeded the {timeout:g}s limit") from exc
                raise QueryRejected(f"query failed: {text.splitlines()[0] if text else exc.__class__.__name__}") from exc

    def _sqlite_limited(self, sql, max_rows, timeout, allowed):
        deadline = time.monotonic() + timeout
        conn = self._conn
        deny = {"load_extension", "readfile", "writefile", "edit", "fts3_tokenizer"}

        def authorizer(action, arg1, arg2, dbname, source):
            if action == sqlite3.SQLITE_SELECT or action == sqlite3.SQLITE_RECURSIVE:
                return sqlite3.SQLITE_OK
            if action == sqlite3.SQLITE_READ:
                ok = allowed is None or (arg1 or "").lower() in allowed
                return sqlite3.SQLITE_OK if ok else sqlite3.SQLITE_DENY
            if action == sqlite3.SQLITE_FUNCTION:
                return sqlite3.SQLITE_DENY if (arg2 or "").lower() in deny else sqlite3.SQLITE_OK
            return sqlite3.SQLITE_DENY

        conn.execute("PRAGMA query_only=ON")
        conn.set_authorizer(authorizer)
        conn.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 20000)
        try:
            cur = conn.execute(sql)
            columns = [d[0] for d in (cur.description or [])]
            rows = cur.fetchmany(max_rows + 1)
        finally:
            conn.set_progress_handler(None, 0)
            conn.set_authorizer(None)
            conn.execute("PRAGMA query_only=OFF")
        return columns, [list(r) for r in rows[:max_rows]], len(rows) > max_rows

    def _postgres_limited(self, sql, max_rows, timeout):
        try:
            with self._conn.cursor() as cur:
                cur.execute("SET TRANSACTION READ ONLY")
                cur.execute(f"SET LOCAL statement_timeout = {int(timeout * 1000)}")
                cur.execute(sql)
                columns = [d.name for d in (cur.description or [])]
                rows = cur.fetchmany(max_rows + 1)
            return columns, [list(r.values()) for r in rows[:max_rows]], len(rows) > max_rows
        finally:
            self._conn.rollback()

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
