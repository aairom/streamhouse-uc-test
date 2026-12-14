"""Tests for the cloud-profile Avro publisher (no network: the registry, serializer and producer are fakes)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from streamhouse_retail.avro_publisher import AvroKafkaPublisher, to_avro_record
from streamhouse_retail.datagen import Event
from streamhouse_retail.errors import ConfigError, ProducerError
from streamhouse_retail.topics import avro_schema, get_topic

ORDER = {
    "order_id": "O-1", "customer_id": "C-1", "sku": "SKU-1", "warehouse": "WH-EAST", "qty": 2,
    "channel": "web", "unit_price": 19.5, "order_ts": "2025-01-02 03:04:05.123",
    "promised_ship_by": "2025-01-03 00:00:00.000", "promised_delivery_by": "2025-01-05 00:00:00.000",
}


class FakeRegistry:
    def __init__(self, schemas=None, error: Exception | None = None):
        self.schemas = schemas or {}
        self.error = error

    def get_latest_version(self, subject):
        if self.error:
            raise self.error
        if subject not in self.schemas:
            raise RuntimeError("Subject not found. (HTTP status code 404, error code 40401)")

        class Version:
            schema = type("S", (), {"schema_str": self.schemas[subject]})()

        return Version()


class FakeSerializer:
    instances: list = []

    def __init__(self, registry, schema_str, conf=None):
        self.schema_str, self.conf = schema_str, conf
        FakeSerializer.instances.append(self)

    def __call__(self, record, ctx):
        return b"\x00" + json.dumps(record, default=str).encode()


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.sent.append((topic, key, value))

    def poll(self, _t):
        return 0

    def flush(self, _t):
        return 0


def make(registry=None):
    FakeSerializer.instances = []
    producer = FakeProducer()
    pub = AvroKafkaPublisher("b:9092", {}, registry or FakeRegistry(), FakeSerializer, producer=producer)
    return pub, producer


def test_to_avro_record_converts_timestamps_to_utc_datetimes():
    rec = to_avro_record("orders", ORDER)
    assert rec["order_ts"] == datetime(2025, 1, 2, 3, 4, 5, 123000, tzinfo=UTC)
    assert rec["qty"] == 2 and rec["order_id"] == "O-1"


def test_to_avro_record_keeps_null_timestamps():
    value = {"shipment_id": "S", "estimated_delivery": None, "event_ts": "2025-01-02 00:00:00.000"}
    assert to_avro_record("shipment_events", value)["estimated_delivery"] is None


def test_send_uses_the_registered_schema_and_never_registers():
    registered = json.dumps({"type": "record", "name": "Orders", "fields": []})
    pub, producer = make(FakeRegistry({"orders-value": registered}))
    pub.send(Event("orders", "O-1", ORDER))
    topic, key, value = producer.sent[0]
    assert topic == "orders" and key == b"O-1" and value.startswith(b"\x00")
    ser = FakeSerializer.instances[0]
    assert ser.schema_str == registered
    assert ser.conf == {"auto.register.schemas": False, "use.latest.version": True}


def test_send_falls_back_to_the_contract_schema_when_not_registered():
    pub, _ = make(FakeRegistry())
    pub.send(Event("orders", "O-1", ORDER))
    assert json.loads(FakeSerializer.instances[0].schema_str) == avro_schema(get_topic("orders"))


def test_serializer_is_built_once_per_topic():
    pub, _ = make()
    pub.send(Event("orders", "O-1", ORDER))
    pub.send(Event("orders", "O-2", ORDER))
    assert len(FakeSerializer.instances) == 1


def test_registry_outage_is_a_producer_error():
    pub, _ = make(FakeRegistry(error=RuntimeError("connection refused")))
    with pytest.raises(ProducerError, match="cannot read the schema"):
        pub.send(Event("orders", "O-1", ORDER))


def test_encoding_failure_is_a_producer_error():
    class Broken(FakeSerializer):
        def __call__(self, record, ctx):
            raise ValueError("bad record")

    producer = FakeProducer()
    pub = AvroKafkaPublisher("b:9092", {}, FakeRegistry(), Broken, producer=producer)
    with pytest.raises(ProducerError, match="cannot Avro-encode"):
        pub.send(Event("orders", "O-1", ORDER))
    assert producer.sent == []


def test_from_settings_requires_a_registry_url(monkeypatch, tmp_path):
    from streamhouse_retail.config import load_settings

    monkeypatch.setenv("STREAMHOUSE_PROFILE", "cloud")
    monkeypatch.setenv("CONFLUENT_BOOTSTRAP_SERVERS", "x:9092")
    monkeypatch.setenv("CONFLUENT_KAFKA_API_KEY", "k")
    monkeypatch.setenv("CONFLUENT_KAFKA_API_SECRET", "s")  # nosecret
    monkeypatch.setenv("SCHEMA_REGISTRY_URL", "")
    settings = load_settings(tmp_path / "missing.env")
    with pytest.raises(ConfigError, match="SCHEMA_REGISTRY_URL"):
        AvroKafkaPublisher.from_settings(settings)
