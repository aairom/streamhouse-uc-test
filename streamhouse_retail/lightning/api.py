"""Lightning query API (local emulation of the managed service's SQL endpoint).

    GET  /health            liveness and per-table row counts
    GET  /tables            enabled tables with their key, version column and mode
    POST /query             {"query": "SELECT ... FROM order_state WHERE sla_risk = 'HIGH'"}
    python -m streamhouse_retail.lightning.api   serve (consumer thread + API)

The response mirrors Confluent's query endpoint: {"result": {"schema": {"columns": [{"name": ...}]},
"data": [...rows...]}} plus `truncated` when the 200-row cap was hit.
"""

from __future__ import annotations

import threading
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from streamhouse_retail.config import load_settings
from streamhouse_retail.db import Database
from streamhouse_retail.errors import QueryRejected, StreamhouseError
from streamhouse_retail.lightning.guard import check_query
from streamhouse_retail.lightning.store import LightningConfig, LightningStore, load_config
from streamhouse_retail.logging_utils import get_logger, setup_logging

log = get_logger(__name__)


class QueryRequest(BaseModel):
    query: str = Field(min_length=1, max_length=10000)


def create_app(store: LightningStore, background: Any = None) -> FastAPI:
    """Build the API around a store. `background` is an optional object with start() and stop()."""

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        if background:
            background.start()
        yield
        if background:
            background.stop()

    app = FastAPI(title="Streamhouse Lightning (local)", version="1.0", lifespan=lifespan)
    config: LightningConfig = store.config
    allowed = set(config.tables)

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "tables": store.status()}

    @app.get("/tables")
    def tables() -> list[dict[str, Any]]:
        return [{"name": t.name, "topic": t.topic, "key": list(t.key), "version": t.version, "mode": t.mode}
                for t in config.tables.values()]

    @app.post("/query")
    def query(req: QueryRequest) -> dict[str, Any]:
        try:
            checked = check_query(req.query, allowed, config.max_rows, config.max_query_chars)
            columns, rows, truncated = store.db.query_limited(
                checked.sql, config.max_rows, config.timeout_seconds, allowed_tables=allowed)
        except QueryRejected as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except StreamhouseError as exc:  # pragma: no cover - defensive
            log.error("query failed: %s", exc)
            raise HTTPException(status_code=500, detail="internal error") from exc
        return {"result": {"schema": {"columns": [{"name": c} for c in columns]}, "data": rows},
                "row_count": len(rows), "truncated": truncated}

    return app


class ConsumerThread:
    """Runs the Kafka consumer next to the API so one process serves both."""

    def __init__(self, consumer_factory) -> None:
        self._factory = consumer_factory
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="lightning-consumer", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            self._factory().run(self._stop)
        except Exception:
            log.exception("lightning consumer thread crashed")

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=10)


def build_default_app() -> FastAPI:
    import os

    from streamhouse_retail.lightning.consumer import LightningConsumer, build_consumer

    setup_logging()
    settings = load_settings()
    db = Database(os.environ.get("LIGHTNING_DATABASE_URL") or lightning_database_url(settings.database_url))
    store = LightningStore(db, load_config())
    store.create_tables()
    factory = lambda: LightningConsumer(store, build_consumer(settings.kafka_bootstrap, settings.kafka_security))
    return create_app(store, ConsumerThread(factory))


def lightning_database_url(database_url: str) -> str:
    """The serving store defaults to its own SQLite file so the reference DB stays untouched."""
    if database_url.startswith("sqlite"):
        return database_url.replace("streamhouse.db", "lightning.db")
    return database_url


def main() -> int:
    import uvicorn

    settings = load_settings()
    uvicorn.run(build_default_app(), host=settings.lightning_host, port=settings.lightning_port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
