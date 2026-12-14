"""Tests for the Lightning Tables explorer using a fake Kafka consumer and a fake Lightning client."""

import json
from types import SimpleNamespace

import pytest

from streamhouse_retail.config import load_settings
from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.lightning import explorer
from streamhouse_retail.lightning.store import load_config


class FakeMsg:
    def __init__(self, value, partition=0, offset=0, error=None):
        self._value, self._partition, self._offset, self._error = value, partition, offset, error

    def value(self): return self._value
    def partition(self): return self._partition
    def offset(self): return self._offset
    def error(self): return self._error


class FakeConsumer:
    """One partition; `position` follows the number of polled messages."""

    def __init__(self, messages, topic="order_state", exists=True):
        self.messages, self.topic, self.exists = list(messages), topic, exists
        self.polled = 0
        self.assigned = None

    def list_topics(self, topic, timeout=0):
        meta = SimpleNamespace(error=None, partitions={0: object()})
        return SimpleNamespace(topics={topic: meta} if self.exists else {})

    def get_watermark_offsets(self, tp, timeout=0):
        return 0, len(self.messages)

    def assign(self, parts): self.assigned = parts
    def unassign(self): self.assigned = None

    def poll(self, timeout):
        if self.polled >= len(self.messages):
            return None
        msg = self.messages[self.polled]
        self.polled += 1
        return msg

    def position(self, parts):
        return [SimpleNamespace(offset=self.polled)]


class FakeClient:
    def __init__(self, rows=None, tables=None):
        self.rows, self.tables, self.sql = rows or [], tables or [], []

    def query(self, sql):
        self.sql.append(sql)
        return self.rows

    def health(self):
        return {"tables": self.tables}


def msg(order_id, offset, risk="OK"):
    return FakeMsg(json.dumps({"order_id": order_id, "sla_risk": risk}).encode(), 0, offset)


@pytest.fixture
def settings():
    return load_settings()


def test_where_clause_quotes_and_requires_all_key_columns():
    alerts = load_config().tables["sla_breach_alerts"]
    clause = explorer.where_clause(alerts, {"order_id": "O'1", "sla_risk": "HIGH"})
    assert clause == "order_id = 'O''1' AND sla_risk = 'HIGH'"
    with pytest.raises(StreamhouseError, match="missing sla_risk"):
        explorer.where_clause(alerts, {"order_id": "O1"})


def test_scan_topic_keeps_only_matching_versions():
    table = load_config().tables["order_state"]
    consumer = FakeConsumer([msg("O1", 0), msg("O2", 1), msg("O1", 2, "HIGH"), FakeMsg(None, 0, 3),
                             FakeMsg(b"not json", 0, 4), FakeMsg(None, 0, 5, error="boom")])
    found, scanned = explorer.scan_topic(consumer, "order_state", table, {"order_id": "O1"})
    assert [m["sla_risk"] for m in found] == ["OK", "HIGH"]
    assert [m["_offset"] for m in found] == [0, 2]
    assert scanned == 5 and consumer.assigned is None


def test_scan_topic_respects_max_scan():
    table = load_config().tables["order_state"]
    consumer = FakeConsumer([msg("O1", i) for i in range(10)])
    found, scanned = explorer.scan_topic(consumer, "order_state", table, {"order_id": "O1"}, max_scan=4)
    assert scanned == 4 and len(found) == 4


def test_key_view_pairs_kafka_versions_with_lightning_row(settings):
    client = FakeClient(rows=[{"order_id": "O1", "sla_risk": "HIGH"}])
    consumer = FakeConsumer([msg("O1", 0), msg("O1", 1, "HIGH")])
    view = explorer.key_view(settings, "order_state", {"order_id": "O1"}, client, consumer)
    assert client.sql == ["SELECT * FROM order_state WHERE order_id = 'O1'"]
    assert len(view.kafka_messages) == 2 and view.lightning_rows[0]["sla_risk"] == "HIGH"
    assert view.topic == "order_state" and view.scanned == 2


def test_key_view_rejects_unknown_table(settings):
    with pytest.raises(StreamhouseError, match="not a Lightning table"):
        explorer.key_view(settings, "nope", {"x": "1"}, FakeClient(), FakeConsumer([]))


def test_topic_message_count_and_missing_topic():
    assert explorer.topic_message_count(FakeConsumer([msg("O1", 0), msg("O2", 1)]), "order_state") == (1, 2)
    with pytest.raises(StreamhouseError, match="does not exist"):
        explorer.topic_message_count(FakeConsumer([], exists=False), "order_state")


def test_summarize_lists_every_enabled_table(settings):
    client = FakeClient(tables=[{"table_name": "order_state", "rows": 7}])
    rows = explorer.summarize(settings, client, FakeConsumer([msg("O1", 0)]))
    by_table = {r.table: r for r in rows}
    assert set(by_table) == set(load_config().tables)
    assert by_table["order_state"].lightning_rows == 7 and by_table["order_state"].messages == 1
    assert by_table["sku_stock_health"].lightning_rows is None
    text = explorer.format_summary(rows)
    assert "LIGHTNING TABLE" in text and "inventory_history" in text


def test_main_summary_and_key_view(monkeypatch, capsys, settings):
    client = FakeClient(rows=[{"order_id": "O1"}], tables=[])
    monkeypatch.setattr(explorer, "LightningClient", lambda s: client)
    monkeypatch.setattr(explorer, "_consumer", lambda s: FakeConsumer([msg("O1", 0)]))
    assert explorer.main([]) == 0
    assert "KAFKA TOPIC" in capsys.readouterr().out
    assert explorer.main(["order_state", "O1"]) == 0
    out = capsys.readouterr().out
    assert "Kafka topic order_state: 1 message(s)" in out and "Lightning table order_state: 1 row(s)" in out


@pytest.mark.parametrize("argv", [["nope"], ["order_state"], ["order_state", "a", "b"]])
def test_main_reports_usage_errors(monkeypatch, argv):
    monkeypatch.setattr(explorer, "LightningClient", lambda s: FakeClient())
    monkeypatch.setattr(explorer, "_consumer", lambda s: FakeConsumer([]))
    assert explorer.main(argv) == 1


class TailConsumer(FakeConsumer):
    """FakeConsumer whose assign() honours the start offsets, like a real seek."""

    def assign(self, parts):
        super().assign(parts)
        self.polled = parts[0].offset

    def get_watermark_offsets(self, tp, timeout=0):
        return 0, len(self.messages)


class TsMsg(FakeMsg):
    def timestamp(self):
        return (1, self._offset * 10)


def test_tail_topic_returns_newest_messages_in_order():
    msgs = [TsMsg(json.dumps({"order_id": f"O{i}"}).encode(), 0, i) for i in range(8)]
    out = explorer.tail_topic(TailConsumer(msgs), "order_state", count=3)
    assert [m["order_id"] for m in out] == ["O5", "O6", "O7"] and out[-1]["_offset"] == 7


def test_tail_topic_skips_tombstones_and_bad_json_and_handles_empty():
    msgs = [TsMsg(b"nope", 0, 0), TsMsg(None, 0, 1), TsMsg(json.dumps({"order_id": "O"}).encode(), 0, 2)]
    assert [m["order_id"] for m in explorer.tail_topic(TailConsumer(msgs), "order_state", 5)] == ["O"]
    assert explorer.tail_topic(TailConsumer([]), "order_state") == []
    with pytest.raises(StreamhouseError, match="does not exist"):
        explorer.tail_topic(TailConsumer([], exists=False), "order_state")
