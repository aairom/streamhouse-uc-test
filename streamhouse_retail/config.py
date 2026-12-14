"""Central configuration. Every value comes from the environment (.env), never from code defaults
that embed secrets. Hosts and ports default to the local compose stack on localhost."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

from streamhouse_retail.errors import ConfigError

PROJECT_ROOT = Path(__file__).resolve().parent.parent
VALID_PROFILES = ("local", "cloud")


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None or value == "":
        raise ConfigError(f"Missing required environment variable {name}; see .env.example")
    return value


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc


@dataclass(frozen=True)
class Settings:
    profile: str
    kafka_bootstrap: str
    kafka_security: dict[str, str]
    schema_registry_url: str
    schema_registry_auth: str
    database_url: str
    flink_gateway_url: str
    flink_rest_url: str
    flink_kafka_bootstrap: str
    lightning_host: str
    lightning_port: int
    lightning_url: str
    lightning_api_key: str
    lightning_api_secret: str
    iceberg_catalog_url: str
    iceberg_catalog_url_flink: str
    iceberg_warehouse: str
    s3_endpoint: str
    s3_endpoint_flink: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    cloud_env_id: str
    cloud_cluster_id: str
    cloud_region: str
    cloud_provider: str
    output_dir: Path
    input_dir: Path

    @property
    def is_cloud(self) -> bool:
        return self.profile == "cloud"


def _sr_auth() -> str:
    """'key:secret' for Schema Registry basic auth, or '' when no key is configured."""
    key = os.environ.get("SCHEMA_REGISTRY_API_KEY", "")
    secret = os.environ.get("SCHEMA_REGISTRY_API_SECRET", "")
    return f"{key}:{secret}" if key else ""


def load_settings(env_file: Path | None = None) -> Settings:
    """Load settings from the process environment, reading .env first when present."""
    load_dotenv(env_file or PROJECT_ROOT / ".env", override=False)
    profile = os.environ.get("STREAMHOUSE_PROFILE", "local").lower()
    if profile not in VALID_PROFILES:
        raise ConfigError(f"STREAMHOUSE_PROFILE must be one of {VALID_PROFILES}, got {profile!r}")

    security: dict[str, str] = {}
    if profile == "cloud":
        security = {
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": _env("CONFLUENT_KAFKA_API_KEY"),
            "sasl.password": _env("CONFLUENT_KAFKA_API_SECRET"),
        }
        bootstrap = _env("CONFLUENT_BOOTSTRAP_SERVERS")
    else:
        bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")

    lightning_port = _env_int("LIGHTNING_PORT", 8090)
    host = os.environ.get("LIGHTNING_HOST", "127.0.0.1")
    return Settings(
        profile=profile,
        kafka_bootstrap=bootstrap,
        kafka_security=security,
        schema_registry_url=os.environ.get("SCHEMA_REGISTRY_URL", ""),
        schema_registry_auth=_sr_auth(),
        database_url=os.environ.get("DATABASE_URL", f"sqlite:///{PROJECT_ROOT / 'data' / 'streamhouse.db'}"),
        flink_gateway_url=os.environ.get("FLINK_GATEWAY_URL", "http://localhost:8083"),
        flink_rest_url=os.environ.get("FLINK_REST_URL", "http://localhost:8081"),
        flink_kafka_bootstrap=os.environ.get("FLINK_KAFKA_BOOTSTRAP", "kafka:9092"),
        lightning_host=host,
        lightning_port=lightning_port,
        lightning_url=os.environ.get("LIGHTNING_URL", f"http://{host}:{lightning_port}"),
        lightning_api_key=os.environ.get("CONFLUENT_RTCE_API_KEY", ""),
        lightning_api_secret=os.environ.get("CONFLUENT_RTCE_API_SECRET", ""),
        iceberg_catalog_url=os.environ.get("ICEBERG_CATALOG_URL", "http://localhost:8181"),
        iceberg_catalog_url_flink=os.environ.get("ICEBERG_CATALOG_URL_FLINK", "http://iceberg-rest:8181"),
        iceberg_warehouse=os.environ.get("ICEBERG_WAREHOUSE", "s3://warehouse/"),
        s3_endpoint=os.environ.get("S3_ENDPOINT", "http://localhost:8333"),
        s3_endpoint_flink=os.environ.get("S3_ENDPOINT_FLINK", "http://seaweedfs:8333"),
        s3_access_key=os.environ.get("S3_ACCESS_KEY", ""),
        s3_secret_key=os.environ.get("S3_SECRET_KEY", ""),
        s3_region=os.environ.get("S3_REGION", "us-east-1"),
        cloud_env_id=os.environ.get("CONFLUENT_ENV_ID", ""),
        cloud_cluster_id=os.environ.get("CONFLUENT_CLUSTER_ID", ""),
        cloud_region=os.environ.get("CONFLUENT_REGION", "us-east-1"),
        cloud_provider=os.environ.get("CONFLUENT_CLOUD", "aws").lower(),
        output_dir=Path(os.environ.get("OUTPUT_DIR", PROJECT_ROOT / "output")),
        input_dir=Path(os.environ.get("INPUT_DIR", PROJECT_ROOT / "input")),
    )
