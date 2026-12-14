"""Tests for Tableflow: DDL generation, job lifecycle (fake gateway) and status (fake catalog)."""

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from streamhouse_retail import tableflow
from streamhouse_retail.config import load_settings
from streamhouse_retail.errors import ConfigError, FlinkGatewayError, StreamhouseError
from streamhouse_retail.flinkjobs import template_values


class FakeClient:
    def __init__(self, running=None):
        self.running, self.sessions, self.executed, self.cancelled = running or {}, [], [], []

    def wait_ready(self, t):
        return None

    def running_job_names(self, prefix="streamhouse-"):
        return {k: v for k, v in self.running.items() if k.startswith(prefix)}

    def session(self, name):
        client = self

        class Ctx:
            def __enter__(self):
                client.sessions.append(name)
                return name

            def __exit__(self, *a):
                return False
        return Ctx()

    def execute(self, session, stmt):
        self.executed.append((session, stmt))

    def cancel_job(self, jid):
        self.cancelled.append(jid)


@pytest.fixture
def settings(monkeypatch):
    monkeypatch.setenv("S3_ACCESS_KEY", "k")   # nosecret - test value
    monkeypatch.setenv("S3_SECRET_KEY", "s")   # nosecret - test value
    return load_settings()


def write_cfg(tmp_path, body):
    path = tmp_path / "tableflow.yaml"
    path.write_text(body)
    return path


def test_default_config_is_valid():
    cfg = tableflow.load_config()
    assert set(cfg.topics) == {"orders", "shipment_events", "sla_breach_alerts", "fulfilment_kpis"}
    assert set(cfg.topics.values()) == {"append"}   # PyIceberg cannot read equality deletes, see tableflow.yaml
    assert cfg.table_id("orders") == f"{cfg.database}.orders"


@pytest.mark.parametrize("body, message", [
    ("topics: {}", "enables no topics"),
    ("topics: {nope: {mode: append}}", "unknown topic"),
    ("topics: {orders: {mode: upsert}}", "needs a keyed"),
    ("topics: {orders: {mode: merge}}", "mode must be"),
    ("catalog: 'bad name'\ntopics: {orders: {}}", "invalid identifier"),
])
def test_config_errors(tmp_path, body, message):
    with pytest.raises(StreamhouseError, match=message):
        tableflow.load_config(write_cfg(tmp_path, body))


def test_unreadable_config(tmp_path):
    with pytest.raises(ConfigError, match="cannot read"):
        tableflow.load_config(tmp_path / "missing.yaml")


def test_catalog_ddl_uses_placeholders():
    ddl = tableflow.catalog_ddl(tableflow.load_config())
    assert "'catalog-type' = 'rest'" in ddl and "${ICEBERG_CATALOG_URL}" in ddl
    assert "'s3.path-style-access' = 'true'" in ddl


def test_table_ddl_append_vs_upsert():
    cfg = tableflow.load_config()
    keyed = tableflow.TableflowConfig("ice", "retail", {"fulfilment_kpis": "upsert"})
    append, upsert = tableflow.table_ddl(cfg, "orders"), tableflow.table_ddl(keyed, "fulfilment_kpis")
    assert "PRIMARY KEY" not in append and "write.upsert.enabled" not in append
    assert "PRIMARY KEY (`kpi_key`) NOT ENFORCED" in upsert and "'write.upsert.enabled' = 'true'" in upsert
    assert "'format-version' = '2'" in append and f"{cfg.catalog}.{cfg.database}.orders" in append


def test_job_statements_order_and_substitution(settings):
    cfg = tableflow.load_config()
    stmts = tableflow.job_statements(cfg, "orders", template_values(settings))
    assert stmts[0].startswith("CREATE CATALOG") and stmts[1].startswith("CREATE DATABASE")
    assert "tf_orders" in stmts[2] and stmts[3].startswith("CREATE TABLE IF NOT EXISTS ice.retail.orders")
    assert stmts[4] == "SET 'pipeline.name' = 'streamhouse-tableflow-orders'"
    assert stmts[5].startswith("INSERT INTO ice.retail.orders SELECT `order_id`")
    assert not any("${" in s for s in stmts)


def test_start_is_idempotent_and_supports_only(settings):
    cfg = tableflow.load_config()
    client = FakeClient(running={"streamhouse-tableflow-orders": "1"})
    outcome = tableflow.start(client, settings, cfg)
    assert outcome["orders"] == "running" and outcome["shipment_events"] == "started"
    assert "streamhouse-tableflow-orders" not in client.sessions
    client2 = FakeClient()
    assert tableflow.start(client2, settings, cfg, only="orders") == {"orders": "started"}
    assert client2.sessions == ["streamhouse-tableflow-orders"] and len(client2.executed) == 6


def test_start_rejects_topic_not_enabled(settings):
    with pytest.raises(StreamhouseError, match="not enabled"):
        tableflow.start(FakeClient(), settings, tableflow.load_config(), only="inventory_levels")


def test_stop_cancels_only_tableflow_jobs():
    client = FakeClient(running={"streamhouse-tableflow-orders": "1", "streamhouse-tableflow-fulfilment_kpis": "2",
                                 "streamhouse-order-state": "3"})
    assert tableflow.stop(client, only="orders") == ["streamhouse-tableflow-orders"]
    assert sorted(tableflow.stop(client)) == ["streamhouse-tableflow-fulfilment_kpis", "streamhouse-tableflow-orders"]
    assert "3" not in client.cancelled


def test_catalog_properties_use_host_endpoints(settings):
    props = tableflow.catalog_properties(settings)
    assert props["uri"] == settings.iceberg_catalog_url and props["s3.endpoint"] == settings.s3_endpoint
    assert props["s3.path-style-access"] == "true"


class NoSuchTableError(Exception):
    pass


class FakeCatalog:
    def __init__(self, tables):
        self.tables = tables

    def load_table(self, table_id):
        name = table_id.split(".")[-1]
        if name not in self.tables:
            raise NoSuchTableError(table_id)
        return self.tables[name]


def fake_table(snapshots, records=None, ts_ms=1_700_000_000_000):
    current = SimpleNamespace(timestamp_ms=ts_ms, summary={"total-records": str(records)} if records is not None else {})
    return SimpleNamespace(metadata=SimpleNamespace(snapshots=[object()] * snapshots),
                           current_snapshot=lambda: current if snapshots else None)


def test_table_status_skips_missing_and_reads_snapshots(settings):
    catalog = FakeCatalog({"orders": fake_table(3, 949), "fulfilment_kpis": fake_table(0)})
    rows = tableflow.table_status(settings, tableflow.load_config(), catalog)
    assert [r.table for r in rows] == ["orders", "fulfilment_kpis"]
    assert rows[0].snapshots == 3 and rows[0].records == 949
    assert rows[0].last_commit == datetime.fromtimestamp(1_700_000_000, tz=timezone.utc)
    assert rows[1].snapshots == 0 and rows[1].last_commit is None and rows[1].records is None


def test_table_status_wraps_unexpected_errors(settings):
    class Broken:
        def load_table(self, table_id):
            raise RuntimeError("boom")
    with pytest.raises(StreamhouseError, match="cannot read Iceberg table"):
        tableflow.table_status(settings, tableflow.load_config(), Broken())


def test_format_status():
    assert "no Iceberg tables yet" in tableflow.format_status([])
    row = tableflow.TableStatus("orders", "append", 2, 10, datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc))
    text = tableflow.format_status([row, tableflow.TableStatus("x", "upsert", 0, None, None)])
    assert "2026-01-02 03:04:05" in text and "ICEBERG TABLE" in text


def test_open_catalog_failure_is_friendly(settings, monkeypatch):
    import pyiceberg.catalog as pc
    monkeypatch.setattr(pc, "load_catalog", lambda *a, **k: (_ for _ in ()).throw(ConnectionError("down")))
    with pytest.raises(StreamhouseError, match="not reachable"):
        tableflow.open_catalog(settings)


def test_main_commands(monkeypatch, capsys, settings):
    client = FakeClient()
    monkeypatch.setattr(tableflow, "client_from", lambda s: client)
    assert tableflow.main(["start", "--only", "orders"]) == 0
    assert "started  streamhouse-tableflow-orders" in capsys.readouterr().out
    client.running = {"streamhouse-tableflow-orders": "1"}
    assert tableflow.main(["stop"]) == 0 and "stopped: streamhouse-tableflow-orders" in capsys.readouterr().out
    monkeypatch.setattr(tableflow, "table_status", lambda s: [])
    assert tableflow.main(["status"]) == 0 and "no Iceberg tables" in capsys.readouterr().out


def test_main_reports_errors_and_cloud(monkeypatch, settings):
    def boom(s):
        raise FlinkGatewayError("down")
    monkeypatch.setattr(tableflow, "client_from", lambda s: (_ for _ in ()).throw(FlinkGatewayError("down")))
    assert tableflow.main(["start"]) == 1
    monkeypatch.setattr(tableflow, "table_status", lambda s: (_ for _ in ()).throw(StreamhouseError("no catalog")))
    assert tableflow.main(["status"]) == 1
    monkeypatch.setenv("STREAMHOUSE_PROFILE", "cloud")
    for name in ("CONFLUENT_KAFKA_API_KEY", "CONFLUENT_KAFKA_API_SECRET", "CONFLUENT_BOOTSTRAP_SERVERS"):
        monkeypatch.setenv(name, "x")   # nosecret - test value
    assert tableflow.main(["status"]) == 2
