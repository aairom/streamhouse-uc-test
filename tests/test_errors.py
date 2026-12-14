"""Tests for errors.py."""

from streamhouse_retail import errors


def test_error_hierarchy():
    for cls in (errors.ConfigError, errors.FlinkGatewayError, errors.QueryRejected, errors.ProducerError):
        assert issubclass(cls, errors.StreamhouseError)
