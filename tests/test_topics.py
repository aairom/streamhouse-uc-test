from datetime import UTC, datetime

import pytest

from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.topics import (
    DATA_PRODUCT_TOPICS, RAW_TOPICS, TOPICS, avro_schema, check_identifier, flink_type, fmt_ts, get_topic,
    parse_ts, sql_type, validate_record,
)


def test_timestamp_roundtrip():
    ts = datetime(2026, 3, 4, 5, 6, 7, 123000, tzinfo=UTC)
    assert fmt_ts(ts) == "2026-03-04 05:06:07.123"
    assert parse_ts("2026-03-04T05:06:07.123Z") == ts.replace(tzinfo=None)
    assert parse_ts("2026-03-04 05:06:07") == datetime(2026, 3, 4, 5, 6, 7)
    with pytest.raises(ValueError):
        parse_ts("yesterday")


def test_topic_sets():
    assert set(RAW_TOPICS) == {"orders", "inventory_levels", "shipment_events"}
    assert len(DATA_PRODUCT_TOPICS) == 4
    for spec in TOPICS.values():
        assert spec.key in spec.column_names
        assert spec.column(spec.key).nullable is False


def test_unknown_topic_and_column():
    with pytest.raises(StreamhouseError):
        get_topic("nope")
    with pytest.raises(KeyError):
        get_topic("orders").column("nope")


def test_identifier_guard():
    assert check_identifier("order_state") == "order_state"
    for bad in ("a b", "1x", "a;drop", "", None):
        with pytest.raises(StreamhouseError):
            check_identifier(bad)


def _order(**over):
    rec = {"order_id": "O1", "customer_id": "C1", "sku": "S", "warehouse": "W", "qty": 1, "channel": "web",
           "unit_price": 5, "order_ts": "2026-01-01 00:00:00.000", "promised_ship_by": "2026-01-01 01:00:00.000",
           "promised_delivery_by": "2026-01-03 00:00:00.000"}
    rec.update(over)
    return rec


def test_validate_record_accepts_and_coerces():
    clean = validate_record(get_topic("orders"), _order())
    assert clean["unit_price"] == 5.0 and isinstance(clean["unit_price"], float)
    when = datetime(2026, 1, 1, tzinfo=UTC)
    assert validate_record(get_topic("orders"), _order(order_ts=when))["order_ts"] == "2026-01-01 00:00:00.000"


@pytest.mark.parametrize("over", [{"qty": "1"}, {"qty": True}, {"sku": 5}, {"unit_price": "x"},
                                  {"order_id": None}, {"order_ts": "bad"}, {"extra": 1}])
def test_validate_record_rejects(over):
    with pytest.raises(StreamhouseError):
        validate_record(get_topic("orders"), _order(**over))


def test_type_mappings():
    spec = get_topic("shipment_events")
    assert flink_type(spec.column("shipment_id")) == "STRING NOT NULL"
    assert flink_type(spec.column("estimated_delivery")) == "TIMESTAMP(3)"
    assert sql_type(spec.column("event_ts"), "sqlite") == "TEXT"
    assert sql_type(get_topic("orders").column("qty"), "postgres") == "BIGINT"


def test_avro_schema():
    schema = avro_schema(get_topic("orders"))
    assert schema["name"] == "Orders" and schema["type"] == "record"
    by_name = {f["name"]: f for f in schema["fields"]}
    assert by_name["order_ts"]["type"]["logicalType"] == "timestamp-millis"
    assert by_name["order_id"]["type"] == "string"
    assert avro_schema(get_topic("order_state"))["fields"][1]["type"][0] == "null"
