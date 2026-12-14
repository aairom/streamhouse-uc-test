"""Smoke tests of the Streamlit dashboard (dashboard/app.py) with AppTest; the data layer is faked."""

import pytest

from streamhouse_retail.dashboard import data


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
