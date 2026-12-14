import json
import textwrap
import threading

import pytest

from streamhouse_retail.db import Database
from streamhouse_retail.errors import ConfigError, QueryRejected
from streamhouse_retail.lightning import consumer as cons
from streamhouse_retail.lightning.store import LightningStore, load_config


@pytest.fixture
def store(mem_db):
    s = LightningStore(mem_db, load_config())
    s.create_tables()
    return s


def state(order_id="O1", risk="OK", as_of="2026-01-01 10:00:00.000", **over):
    rec = {"order_id": order_id, "customer_id": "C1", "sku": "S1", "warehouse": "W", "qty": 1,
           "order_ts": "2026-01-01 09:00:00.000", "promised_delivery_by": "2026-01-03 09:00:00.000",
           "fulfilment_status": "SHIPPED", "carrier": "X", "estimated_delivery": None, "stock_available": 5,
           "sla_risk": risk, "risk_reason": None, "as_of": as_of}
    rec.update(over)
    return rec


def rows(db, sql):
    return db.query(sql)


def test_real_config_loads():
    cfg = load_config()
    assert {"order_state", "sku_stock_health", "inventory_history"} <= set(cfg.tables)
    assert cfg.max_rows == 200 and "inventory_levels" in cfg.topics


def test_config_errors(tmp_path):
    def cfg(text):
        p = tmp_path / "l.yaml"
        p.write_text(textwrap.dedent(text))
        return load_config(p)
    with pytest.raises(ConfigError, match="enables no topics"):
        cfg("topics: {}")
    with pytest.raises(ConfigError, match="key is required"):
        cfg("topics:\n  order_state: {mode: latest}")
    with pytest.raises(ConfigError, match="mode"):
        cfg("topics:\n  order_state: {key: [order_id], mode: weird}")
    with pytest.raises(ConfigError, match="version"):
        cfg("topics:\n  order_state: {key: [order_id], mode: history}")
    with pytest.raises(KeyError):
        cfg("topics:\n  order_state: {key: [nope]}")
    with pytest.raises(ConfigError, match="cannot read"):
        load_config(tmp_path / "missing.yaml")


def test_latest_keeps_newest_version(store):
    store.apply("order_state", [("O1", state(as_of="2026-01-01 10:00:00.000", risk="OK"))])
    store.apply("order_state", [("O1", state(as_of="2026-01-01 12:00:00.000", risk="HIGH"))])
    store.apply("order_state", [("O1", state(as_of="2026-01-01 11:00:00.000", risk="BREACHED"))])  # stale
    got = rows(store.db, "SELECT sla_risk FROM order_state")
    assert got == [{"sla_risk": "HIGH"}]


def test_replay_is_idempotent(store):
    batch = [("O1", state()), ("O2", state(order_id="O2"))]
    store.apply("order_state", batch)
    store.apply("order_state", batch)
    assert rows(store.db, "SELECT COUNT(*) AS n FROM order_state")[0]["n"] == 2


def test_history_keeps_every_version(store):
    inv = lambda t, n: ("K", {"inventory_key": "K", "sku": "S", "warehouse": "W", "on_hand": n, "reserved": 0,
                              "as_of": t})
    store.apply("inventory_levels", [inv("2026-01-01 10:00:00.000", 5), inv("2026-01-01 11:00:00.000", 4)])
    assert rows(store.db, "SELECT COUNT(*) AS n FROM inventory_history")[0]["n"] == 2
    assert rows(store.db, "SELECT on_hand FROM inventory_levels") == [{"on_hand": 4}]


def test_tombstone_deletes_and_invalid_is_skipped(store):
    store.apply("order_state", [("O1", state())])
    store.apply("order_state", [("O1", None), ("O9", {"order_id": "O9", "bogus": 1})])
    assert rows(store.db, "SELECT COUNT(*) AS n FROM order_state")[0]["n"] == 0


def test_unknown_topic_and_status(store):
    assert store.apply("orders", [("k", {})]) == 0
    store.apply("order_state", [("O1", state())])
    status = {s["table_name"]: s for s in store.status()}
    assert status["order_state"]["rows"] == 1 and status["order_state"]["rows_applied"] == 1
    store.reset()
    assert store.status()[0]["rows"] == 0


def test_query_limited_enforces_read_only(store):
    store.apply("order_state", [(f"O{i}", state(order_id=f"O{i}")) for i in range(5)])
    allowed = set(store.config.tables)
    cols, data, truncated = store.db.query_limited("SELECT order_id FROM order_state", 3, 5, allowed)
    assert cols == ["order_id"] and len(data) == 3 and truncated
    for bad in ("DELETE FROM order_state", "SELECT * FROM lightning_meta", "SELECT * FROM sqlite_master",
                "SELECT load_extension('x')"):
        with pytest.raises(QueryRejected):
            store.db.query_limited(bad, 10, 5, allowed)
    assert rows(store.db, "SELECT COUNT(*) AS n FROM order_state")[0]["n"] == 5
    store.db.execute("DELETE FROM order_state WHERE order_id = 'O0'")  # writes work again afterwards


def test_query_limited_times_out(store):
    slow = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 50000000) SELECT x FROM c ORDER BY x DESC"
    with pytest.raises(QueryRejected, match="limit"):
        store.db.query_limited(slow, 10, 0.2, None)


# ---- consumer ------------------------------------------------------------------------------------
class Msg:
    def __init__(self, topic, key, value, err=None):
        self._t, self._k, self._v, self._e = topic, key, value, err

    def topic(self): return self._t
    def key(self): return self._k.encode() if self._k else None
    def value(self): return self._v
    def error(self): return self._e
    def partition(self): return 0
    def offset(self): return 1


class FakeConsumer:
    def __init__(self, batches):
        self.batches, self.commits, self.closed, self.topics = list(batches), 0, False, None

    def subscribe(self, topics): self.topics = topics
    def consume(self, n, t): return self.batches.pop(0) if self.batches else []
    def commit(self, asynchronous): self.commits += 1
    def close(self): self.closed = True


def test_decode():
    assert cons.decode(Msg("t", "k", b'{"a": 1}')) == ("k", {"a": 1})
    assert cons.decode(Msg("t", "k", None)) == ("k", None)
    assert cons.decode(Msg("t", "k", b"not json")) is None
    assert cons.decode(Msg("t", "k", b"[1]")) is None


def test_poll_once_applies_and_commits(store):
    good = Msg("order_state", "O1", json.dumps(state()).encode())
    bad = Msg("order_state", None, b"garbage")
    err = Msg("order_state", None, None, err="boom")
    c = cons.LightningConsumer(store, FakeConsumer([[good, bad, err], []]))
    assert c.poll_once() == 3 and c.errors == 1 and c.consumer.commits == 1
    assert c.poll_once() == 0
    assert rows(store.db, "SELECT COUNT(*) AS n FROM order_state")[0]["n"] == 1


def test_run_backs_off_then_stops(store, monkeypatch):
    stop = threading.Event()
    c = cons.LightningConsumer(store, FakeConsumer([]))
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("kafka hiccup")
        if calls["n"] == 2:
            from streamhouse_retail.errors import StreamhouseError
            raise StreamhouseError("db busy")
        stop.set()
        return 0
    monkeypatch.setattr(c, "poll_once", flaky)
    waits = []
    c.run(stop, sleep=waits.append)
    assert waits == [1.0, 2.0] and c.consumer.closed and c.consumer.topics == store.config.topics
