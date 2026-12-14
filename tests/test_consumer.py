"""Tests for lightning/consumer.py (Kafka is faked)."""

import json
import threading

from streamhouse_retail.lightning import consumer as cons
from tests.test_store import state, store  # noqa: F401  (store is a fixture)


def rows(db, sql):
    return db.query(sql)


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
