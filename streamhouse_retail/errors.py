"""Exceptions shared by every component."""


class StreamhouseError(Exception):
    """Base class for all demo errors."""


class ConfigError(StreamhouseError):
    """Missing or invalid configuration."""


class FlinkGatewayError(StreamhouseError):
    """The Flink SQL Gateway rejected or failed a request."""


class QueryRejected(StreamhouseError):
    """A Lightning query violated the read-only policy."""


class ProducerError(StreamhouseError):
    """Kafka delivery failed."""
