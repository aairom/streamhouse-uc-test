"""Tests for lightning/api.py."""

import pytest
from fastapi.testclient import TestClient

from streamhouse_retail.lightning import api as api_mod
from streamhouse_retail.lightning.api import ConsumerThread, create_app, lightning_database_url
from streamhouse_retail.lightning.store import LightningStore, load_config


@pytest.fixture
def http(mem_db):
    store = LightningStore(mem_db, load_config())
    store.create_tables()
    from tests.test_store import state
    store.apply("order_state", [(f"O{i}", state(order_id=f"O{i}", risk="HIGH" if i % 2 else "OK")) for i in range(6)])
    started = []

    class Bg:
        def start(self): started.append("start")
        def stop(self): started.append("stop")
    with TestClient(create_app(store, Bg())) as client:
        yield client
    assert started == ["start", "stop"]


def test_health_and_tables(http):
    assert http.get("/health").json()["status"] == "ok"
    assert {t["name"] for t in http.get("/tables").json()} >= {"order_state", "inventory_history"}


def test_query_ok_and_cap(http):
    body = http.post("/query", json={"query": "SELECT order_id FROM order_state WHERE sla_risk = 'HIGH'"}).json()
    assert body["row_count"] == 3 and body["result"]["schema"]["columns"] == [{"name": "order_id"}]
    assert http.post("/query", json={"query": "SELECT * FROM order_state LIMIT 2"}).json()["row_count"] == 2


@pytest.mark.parametrize("sql", ["DROP TABLE order_state", "SELECT * FROM sqlite_master",
                                 "SELECT * FROM order_state; SELECT 1", "SELECT nope FROM order_state"])
def test_query_rejected_is_400(http, sql):
    assert http.post("/query", json={"query": sql}).status_code == 400


def test_query_validation(http):
    assert http.post("/query", json={}).status_code == 422
    assert http.post("/query", json={"query": ""}).status_code == 422


def test_database_url_and_consumer_thread():
    assert lightning_database_url("sqlite:///data/streamhouse.db").endswith("lightning.db")
    assert lightning_database_url("postgresql://x") == "postgresql://x"
    ran = []

    class F:
        def run(self, stop): ran.append(stop.is_set()); stop.wait(1)
    t = ConsumerThread(F)
    t.start()
    t.stop()
    assert ran == [False]
    ConsumerThread(lambda: 1 / 0)._run()  # crash is logged, not raised


def test_build_default_app(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path}/streamhouse.db")
    app = api_mod.build_default_app()
    with TestClient(app.router.lifespan_context and app, raise_server_exceptions=False) as c:  # starts the thread
        assert c.get("/health").status_code == 200
