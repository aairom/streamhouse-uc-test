"""Avro + Schema Registry publisher for the cloud profile.

On Confluent Cloud the Flink statements in flink/sql/cloud create the raw topics with the `avro-registry`
value format, so the Avro schema is already registered. This publisher uses the registered schema
(`use.latest.version`) and never registers its own, which keeps producers and Flink on one contract.
The schema derived from the topic contract (`topics.avro_schema`) is only the fallback for a subject
that is not registered yet, e.g. when you publish before creating the Flink tables.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from streamhouse_retail.config import Settings
from streamhouse_retail.datagen import Event, KafkaPublisher
from streamhouse_retail.errors import ConfigError, ProducerError
from streamhouse_retail.logging_utils import get_logger
from streamhouse_retail.topics import avro_schema, get_topic, parse_ts

log = get_logger(__name__)


def to_avro_record(topic: str, value: dict[str, Any]) -> dict[str, Any]:
    """Convert a contract record to what Avro expects: timestamp strings become UTC datetimes."""
    spec = get_topic(topic)
    record = dict(value)
    for col in spec.columns:
        if col.type == "timestamp" and record.get(col.name) is not None:
            record[col.name] = parse_ts(record[col.name]).replace(tzinfo=UTC)
    return record


class AvroKafkaPublisher(KafkaPublisher):
    """KafkaPublisher whose values are Avro-encoded with Schema Registry framing."""

    def __init__(self, bootstrap: str, security: dict[str, str] | None, registry: Any, serializer_cls: Any,
                 max_errors: int = 20, producer: Any = None) -> None:
        super().__init__(bootstrap, security, max_errors=max_errors, producer=producer)
        self._registry = registry
        self._serializer_cls = serializer_cls
        self._serializers: dict[str, Any] = {}

    @classmethod
    def from_settings(cls, settings: Settings) -> "AvroKafkaPublisher":
        if not settings.schema_registry_url:
            raise ConfigError("SCHEMA_REGISTRY_URL is required for the cloud profile")
        try:
            from confluent_kafka.schema_registry import SchemaRegistryClient
            from confluent_kafka.schema_registry.avro import AvroSerializer
        except ImportError as exc:
            raise ConfigError("the cloud profile needs: uv pip install -r requirements-cloud.txt") from exc
        conf: dict[str, str] = {"url": settings.schema_registry_url}
        if settings.schema_registry_auth:
            conf["basic.auth.user.info"] = settings.schema_registry_auth
        return cls(settings.kafka_bootstrap, settings.kafka_security, SchemaRegistryClient(conf), AvroSerializer)

    def _schema_str(self, topic: str) -> str:
        """The registered schema of the topic's value subject, or the contract schema as a fallback."""
        try:
            return self._registry.get_latest_version(f"{topic}-value").schema.schema_str
        except Exception as exc:  # noqa: BLE001 - registry errors differ by client version
            if "404" not in str(exc) and "40401" not in str(exc) and "not found" not in str(exc).lower():
                raise ProducerError(f"cannot read the schema of {topic}-value: {exc}") from exc
            log.warning("%s-value is not registered yet; using the contract schema", topic)
            return json.dumps(avro_schema(get_topic(topic)))

    def _serializer(self, topic: str) -> Any:
        if topic not in self._serializers:
            self._serializers[topic] = self._serializer_cls(
                self._registry, self._schema_str(topic),
                conf={"auto.register.schemas": False, "use.latest.version": True})
        return self._serializers[topic]

    def _encode(self, event: Event) -> bytes:
        from confluent_kafka.serialization import MessageField, SerializationContext
        try:
            return self._serializer(event.topic)(
                to_avro_record(event.topic, event.value), SerializationContext(event.topic, MessageField.VALUE))
        except ProducerError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ProducerError(f"cannot Avro-encode a {event.topic} record: {exc}") from exc
