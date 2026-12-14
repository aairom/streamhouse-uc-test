"""Tests for the dashboard data layer (fakes only) and a smoke run of the Streamlit app (AppTest)."""

from types import SimpleNamespace

import pytest
import requests

from streamhouse_retail.config import load_settings
from streamhouse_retail.dashboard import data
from streamhouse_retail.errors import StreamhouseError


class FakeClient:
    def __init__(self, rows=None, error=None, tables=None):
        self.rows, self.error, self.tables, self.sql = rows if rows is not None else [], error, tables or [], []

    def query(self, sql):
        self.sql.append(sql)
        if self.error:
            raise self.error
        return self.rows(sql) if callable(self.rows) else self.rows

    def health(self):
        if self.error:
            raise self.error
        return {"tables": self.tables}


@pytest.fixture
def settings():
    return load_settings()


def test_safely_maps_failures_to_messages():
    assert data.safely(lambda: [{"a": 1}], "x").rows == [{"a": 1}]
    assert data.safely(lambda: (_ for _ in ()).throw(StreamhouseError("bad table")), "x").error == "bad table"
    assert "down" in data.safely(lambda: (_ for _ in ()).throw(requests.ConnectionError()), "down").error
    assert "ValueError" in data.safely(lambda: (_ for _ in ()).throw(ValueError("odd")), "hint").error
    assert data.Loaded(rows=[]).ok and not data.Loaded(error="e").ok


def test_business_queries_hit_the_expected_tables():
    client = FakeClient(rows=[{"x": 1}])
    assert data.at_risk_orders(client).rows == [{"x": 1}] and "FROM order_state" in client.sql[-1]
    assert "HIGH" in client.sql[-1] and "BREACHED" in client.sql[-1]
    data.sku_health(client)
    assert "FROM sku_stock_health" in client.sql[-1]
    data.alerts_feed(client)
    assert "FROM sla_breach_alerts" in client.sql[-1]


def test_every_dashboard_query_passes_the_lightning_guard():
    """The dashboard must only send queries the Lightning API accepts."""
    from streamhouse_retail.lightning.guard import check_query
    allowed = set(data.table_names())
    for sql in (data.AT_RISK_SQL, data.SKU_SQL, data.ALERTS_SQL, data.RISK_SQL.format(risk="HIGH")):
        check_query(sql, allowed)


def test_risk_counts_uses_row_count_and_filters():
    def rows(sql):
        return [{"order_id": "a"}, {"order_id": "b"}] if "'HIGH'" in sql else []
    client = FakeClient(rows=rows, tables=[{"table_name": "order_state", "rows": 10}, {"table_name": "other", "rows": 5}])
    assert data.risk_counts(client).rows == [{"sla_risk": "OK", "orders": 8}, {"sla_risk": "HIGH", "orders": 2},
                                             {"sla_risk": "BREACHED", "orders": 0}]
    assert not data.risk_counts(FakeClient(error=requests.ConnectionError())).ok


def test_latest_rows_orders_by_version_and_caps_limit():
    client = FakeClient(rows=[{"a": 1}])
    data.latest_rows(client, "order_state", 5000)
    assert client.sql[-1] == "SELECT * FROM order_state ORDER BY as_of DESC LIMIT 200"
    data.latest_rows(client, "sku_stock_health", 0)
    assert client.sql[-1] == "SELECT * FROM sku_stock_health LIMIT 1"      # no version column, limit floor of 1
    assert data.latest_rows(client, "nope").error == "nope is not a Lightning table"


def test_sample_key_uses_newest_row(monkeypatch):
    assert data.sample_key(FakeClient(rows=[{"order_id": "O9", "sla_risk": "OK"}]), "order_state") == {"order_id": "O9"}
    assert data.sample_key(FakeClient(rows=[]), "order_state") == {}
    assert data.sample_key(FakeClient(rows=[{"x": 1}]), "order_state") == {}
    assert data.sample_key(FakeClient(rows=[{"x": 1}]), "nope") == {}


def test_topic_tail_and_side_by_side(settings, monkeypatch):
    monkeypatch.setattr(data.explorer, "tail_topic", lambda c, topic, count: [{"topic": topic, "n": count}])
    assert data.topic_tail(settings, "inventory_history", 3, consumer=object()).rows == [{"topic": "inventory_levels", "n": 3}]
    assert data.topic_tail(settings, "nope", consumer=object()).error == "nope is not a Lightning table"

    view = SimpleNamespace(kafka_messages=[{"v": 1}, {"v": 2}], lightning_rows=[{"v": 2}])
    monkeypatch.setattr(data.explorer, "key_view", lambda *a, **k: view)
    kafka, lightning = data.key_side_by_side(settings, FakeClient(), "order_state", {"order_id": "O1"})
    assert len(kafka.rows) == 2 and lightning.rows == [{"v": 2}]


def test_side_by_side_errors_are_friendly(settings, monkeypatch):
    def raises(exc):
        def fn(*a, **k):
            raise exc
        return fn
    monkeypatch.setattr(data.explorer, "key_view", raises(StreamhouseError("missing key")))
    kafka, lightning = data.key_side_by_side(settings, FakeClient(), "order_state", {})
    assert kafka.error == lightning.error == "missing key"
    monkeypatch.setattr(data.explorer, "key_view", raises(OSError("x")))
    assert "OSError" in data.key_side_by_side(settings, FakeClient(), "order_state", {"order_id": "1"})[0].error


def test_lightning_overview_flattens_summary(settings, monkeypatch):
    info = SimpleNamespace(table="order_state", name="order_state", key=["order_id"], mode="latest",
                           semantics="upsert", partitions=3, messages=10, lightning_rows=4)
    monkeypatch.setattr(data.explorer, "summarize", lambda s, c, k: [info])
    rows = data.lightning_overview(settings, FakeClient()).rows
    assert rows == [{"lightning_table": "order_state", "kafka_topic": "order_state", "key": "order_id",
                     "mode": "latest", "semantics": "upsert", "partitions": 3, "topic_messages": 10, "table_rows": 4}]
    monkeypatch.setattr(data.explorer, "summarize", lambda s, c, k: (_ for _ in ()).throw(RuntimeError("kafka down")))
    assert "scripts/start.sh" in data.lightning_overview(settings, FakeClient()).error


def test_iceberg_wrappers(settings, monkeypatch):
    from datetime import datetime, timezone

    from streamhouse_retail import analytics, tableflow
    row = tableflow.TableStatus("orders", "append", 2, 9, datetime(2026, 1, 2, tzinfo=timezone.utc))
    monkeypatch.setattr(tableflow, "table_status", lambda s: [row])
    assert data.iceberg_status(settings).rows[0]["last_commit_utc"] == "2026-01-02 00:00:00"
    monkeypatch.setattr(analytics, "load_frames", lambda s: {})
    monkeypatch.setattr(analytics, "run_report", lambda frames, days: {"window_days": days})
    assert data.iceberg_report(settings, 3).rows == [{"window_days": 3}]
    monkeypatch.setattr(tableflow, "table_status", lambda s: (_ for _ in ()).throw(StreamhouseError("no catalog")))
    assert data.iceberg_status(settings).error == "no catalog"


def test_component_health_reports_each_probe(settings):
    def http_get(url):
        if "8090" in url or "health" in url:
            return {"tables": [{"rows": 3}, {"rows": 4}]}
        if "overview" in url:
            return {"jobs-running": 8, "slots-available": 0}
        raise requests.ConnectionError()
    rows = {r["component"]: r for r in data.component_health(settings, http_get, kafka_probe=lambda s: 7)}
    assert rows["Kafka"] == {"component": "Kafka", "up": True, "detail": "7 topics"}
    assert rows["Flink"]["detail"] == "8 jobs running, 0 free slots"
    assert rows["Lightning API"]["detail"] == "2 tables, 7 rows"
    assert rows["Iceberg REST catalog"]["up"] is False and "ConnectionError" in rows["Iceberg REST catalog"]["detail"]


def test_component_health_survives_kafka_failure(settings):
    def broken(s):
        raise RuntimeError("no broker")
    rows = data.component_health(settings, lambda url: {}, kafka_probe=broken)
    assert rows[0]["up"] is False and rows[1]["up"] is True


# ---- the Streamlit app itself -------------------------------------------------------------------------

@pytest.fixture
def app(monkeypatch):
    from pathlib import Path

    from streamlit.testing.v1 import AppTest

    client_rows = [{"order_id": "O1", "sla_risk": "HIGH", "as_of": "2026-01-01 00:00:00.000"}]
    monkeypatch.setattr(data, "lightning_overview", lambda s, c, k=None: data.Loaded(rows=[
        {"lightning_table": "order_state", "kafka_topic": "order_state", "key": "order_id", "mode": "latest",
         "semantics": "upsert", "partitions": 3, "topic_messages": 5, "table_rows": 4}]))
    monkeypatch.setattr(data, "latest_rows", lambda c, t, n=20: data.Loaded(rows=client_rows))
    monkeypatch.setattr(data, "sample_key", lambda c, t: {"order_id": "O1"})
    monkeypatch.setattr(data, "at_risk_orders", lambda c: data.Loaded(rows=client_rows))
    monkeypatch.setattr(data, "risk_counts", lambda c: data.Loaded(rows=[{"sla_risk": "HIGH", "orders": 1}]))
    monkeypatch.setattr(data, "sku_health", lambda c: data.Loaded(error="Lightning is down"))
    monkeypatch.setattr(data, "alerts_feed", lambda c: data.Loaded())
    monkeypatch.setattr(data, "iceberg_status", lambda s: data.Loaded(rows=[{"table": "orders"}]))
    monkeypatch.setattr(data, "component_health", lambda s: [{"component": "Kafka", "up": True, "detail": "7 topics"},
                                                              {"component": "Flink", "up": False, "detail": "down"}])
    script = Path(__file__).resolve().parent.parent / "streamhouse_retail" / "dashboard" / "app.py"
    return AppTest.from_file(str(script), default_timeout=30), None


def run_page(app_and_module, page):
    at, _ = app_and_module
    at.run()
    assert not at.exception
    if page != "Lightning Tables":
        at.sidebar.radio[0].set_value(page).run()
    assert not at.exception
    return at


def test_app_opens_on_lightning_tables(app):
    at = run_page(app, "Lightning Tables")
    assert at.header[0].value == "Lightning Tables"
    assert at.selectbox[0].value == "order_state"
    assert any("order_state" in m.value for m in at.markdown)


@pytest.mark.parametrize("page, header", [("At-risk orders", "At-risk orders"), ("SKU stock health", "SKU stock health"),
                                          ("Alerts feed", "Alerts feed"), ("Iceberg history", "Iceberg history"),
                                          ("Component health", "Component health")])
def test_every_page_renders(app, page, header):
    at = run_page(app, page)
    assert at.header[0].value == header


def test_down_state_is_a_warning_not_a_crash(app):
    at = run_page(app, "SKU stock health")
    assert any("Lightning is down" in w.value for w in at.warning)
    health = run_page(app, "Component health")
    assert len(health.success) == 1 and len(health.error) == 1
