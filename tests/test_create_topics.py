from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from streamhouse_retail import create_topics as ct
from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.topics import TOPICS


def _fut(exc=None):
    f = Future()
    f.set_exception(exc) if exc else f.set_result(None)
    return f


class FakeAdmin:
    def __init__(self, existing=(), fail=None):
        self.existing, self.fail, self.created, self.deleted = set(existing), fail, [], []

    def list_topics(self, timeout):
        if self.fail == "list":
            raise RuntimeError("down")
        return SimpleNamespace(topics={n: None for n in self.existing})

    def create_topics(self, new, operation_timeout):
        self.created += [t.topic for t in new]
        return {t.topic: _fut(Exception("TOPIC_ALREADY_EXISTS") if self.fail == "exists" else None) for t in new}

    def delete_topics(self, names, operation_timeout):
        self.deleted += names
        return {n: _fut() for n in names}


def test_topic_config_by_semantics():
    assert ct.topic_config(TOPICS["order_state"])["cleanup.policy"] == "compact"
    assert ct.topic_config(TOPICS["orders"])["cleanup.policy"] == "delete"


def test_creates_only_missing(monkeypatch):
    admin = FakeAdmin(existing={"orders"})
    monkeypatch.setattr(ct, "admin_client", lambda s: admin)
    created = ct.ensure_topics(SimpleNamespace(kafka_bootstrap="x"))
    assert "orders" not in created and len(created) == len(TOPICS) - 1


def test_noop_when_all_exist(monkeypatch):
    monkeypatch.setattr(ct, "admin_client", lambda s: FakeAdmin(existing=set(TOPICS)))
    assert ct.ensure_topics(SimpleNamespace(kafka_bootstrap="x")) == []


def test_recreate_deletes_first(monkeypatch):
    admin = FakeAdmin(existing=set(TOPICS))
    monkeypatch.setattr(ct, "admin_client", lambda s: admin)
    assert len(ct.ensure_topics(SimpleNamespace(kafka_bootstrap="x"), recreate=True)) == len(TOPICS)
    assert set(admin.deleted) == set(TOPICS)


def test_errors(monkeypatch):
    monkeypatch.setattr(ct, "admin_client", lambda s: FakeAdmin(fail="list"))
    with pytest.raises(StreamhouseError):
        ct.ensure_topics(SimpleNamespace(kafka_bootstrap="x"))
    monkeypatch.setattr(ct, "admin_client", lambda s: FakeAdmin(fail="exists"))
    assert ct.ensure_topics(SimpleNamespace(kafka_bootstrap="x")) == []


def test_wait_raises_on_other_errors():
    with pytest.raises(StreamhouseError):
        ct._wait({"t": _fut(Exception("boom"))}, "create")


def test_main_local_and_cloud(monkeypatch):
    calls = []
    monkeypatch.setattr(ct, "ensure_topics", lambda s, recreate=False: calls.append(recreate))
    assert ct.main(["--recreate"]) == 0 and calls == [True]
    monkeypatch.setenv("STREAMHOUSE_PROFILE", "cloud")
    monkeypatch.setenv("CONFLUENT_BOOTSTRAP_SERVERS", "b:9092")
    monkeypatch.setenv("CONFLUENT_KAFKA_API_KEY", "k")
    monkeypatch.setenv("CONFLUENT_KAFKA_API_SECRET", "s")
    assert ct.main([]) == 0 and calls == [True]


def test_admin_client_uses_settings(monkeypatch):
    seen = {}
    monkeypatch.setattr(ct, "AdminClient", lambda conf: seen.update(conf) or "client")
    s = SimpleNamespace(kafka_bootstrap="h:1", kafka_security={"security.protocol": "SASL_SSL"})
    assert ct.admin_client(s) == "client" and seen["security.protocol"] == "SASL_SSL"
