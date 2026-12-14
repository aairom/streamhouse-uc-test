import pytest

from streamhouse_retail.config import load_settings
from streamhouse_retail.errors import ConfigError


def test_defaults_are_local(tmp_path):
    s = load_settings(tmp_path / "missing.env")
    assert s.profile == "local" and not s.is_cloud
    assert s.kafka_bootstrap == "localhost:19092"
    assert s.lightning_port == 8090 and s.kafka_security == {}


def test_invalid_profile(monkeypatch, tmp_path):
    monkeypatch.setenv("STREAMHOUSE_PROFILE", "mars")
    with pytest.raises(ConfigError):
        load_settings(tmp_path / "x.env")


def test_cloud_requires_credentials(monkeypatch, tmp_path):
    monkeypatch.setenv("STREAMHOUSE_PROFILE", "cloud")
    with pytest.raises(ConfigError):
        load_settings(tmp_path / "x.env")


def test_cloud_profile_builds_sasl(monkeypatch, tmp_path):
    monkeypatch.setenv("STREAMHOUSE_PROFILE", "cloud")
    monkeypatch.setenv("CONFLUENT_BOOTSTRAP_SERVERS", "broker.example.test:9092")
    monkeypatch.setenv("CONFLUENT_KAFKA_API_KEY", "k")
    monkeypatch.setenv("CONFLUENT_KAFKA_API_SECRET", "s")
    s = load_settings(tmp_path / "x.env")
    assert s.is_cloud and s.kafka_bootstrap == "broker.example.test:9092"
    assert s.kafka_security["security.protocol"] == "SASL_SSL"


def test_bad_port(monkeypatch, tmp_path):
    monkeypatch.setenv("LIGHTNING_PORT", "abc")
    with pytest.raises(ConfigError):
        load_settings(tmp_path / "x.env")


def test_schema_registry_auth_is_key_colon_secret(monkeypatch, tmp_path):
    from streamhouse_retail.config import load_settings

    monkeypatch.setenv("SCHEMA_REGISTRY_API_KEY", "key")
    monkeypatch.setenv("SCHEMA_REGISTRY_API_SECRET", "sec")  # nosecret
    assert load_settings(tmp_path / "none.env").schema_registry_auth == "key:sec"
    monkeypatch.setenv("SCHEMA_REGISTRY_API_KEY", "")
    assert load_settings(tmp_path / "none.env").schema_registry_auth == ""
