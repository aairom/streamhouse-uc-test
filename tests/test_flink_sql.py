import pytest

from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.flink_sql import (
    sink_ddl, source_ddl, split_statements, standard_tables, substitute,
)


def test_append_source_has_watermark_and_key():
    ddl = source_ddl("shipment_events", "log_shipments", "append", "event_ts", proctime=True)
    assert "WATERMARK FOR `event_ts` AS `event_ts` - INTERVAL '5' SECOND" in ddl
    assert "`proc` AS PROCTIME()" in ddl
    assert "'connector' = 'kafka'" in ddl and "'scan.startup.mode' = 'earliest-offset'" in ddl
    assert "PRIMARY KEY" not in ddl and "key.fields" not in ddl


def test_upsert_source_has_primary_key():
    ddl = source_ddl("inventory_levels", "src_inventory", "upsert", "as_of")
    assert "PRIMARY KEY (`inventory_key`) NOT ENFORCED" in ddl
    assert "'connector' = 'upsert-kafka'" in ddl and "scan.startup.mode" not in ddl


def test_sink_semantics_follow_topic():
    assert "upsert-kafka" in sink_ddl("order_state") and "PRIMARY KEY (`order_id`)" in sink_ddl("order_state")
    alerts = sink_ddl("sla_breach_alerts")
    assert "'connector' = 'kafka'" in alerts and "PRIMARY KEY" not in alerts and "'key.fields' = 'order_id'" in alerts


def test_bad_inputs():
    with pytest.raises(StreamhouseError):
        source_ddl("orders", "x; DROP", "append")
    with pytest.raises(StreamhouseError):
        source_ddl("orders", "t", "append", "qty")
    with pytest.raises(StreamhouseError):
        source_ddl("nope", "t", "append")


def test_standard_tables_cover_the_contract():
    tables = standard_tables()
    joined = "\n".join(tables)
    for name in ("log_orders", "src_inventory", "log_shipments", "sink_order_state", "sink_sku_stock_health",
                 "sink_sla_breach_alerts", "sink_fulfilment_kpis"):
        assert f"IF NOT EXISTS {name} " in joined
    assert all("${KAFKA_BOOTSTRAP}" in t for t in tables)


def test_substitute():
    assert substitute("a ${X} b", {"X": "1"}) == "a 1 b"
    with pytest.raises(StreamhouseError):
        substitute("${MISSING}", {})


def test_split_statements_handles_quotes_and_comments():
    script = """-- header; with semicolon
    SET 'a' = 'x;y';  -- trailing
    INSERT INTO t SELECT ';' FROM s;

    SELECT 1"""
    assert split_statements(script) == ["SET 'a' = 'x;y'", "INSERT INTO t SELECT ';' FROM s", "SELECT 1"]
    assert split_statements("  ;; ") == []
