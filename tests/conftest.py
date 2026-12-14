"""Shared fixtures. Tests never touch Kafka, Flink or the network."""

import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from streamhouse_retail.db import Database  # noqa: E402
from streamhouse_retail.seed import default_reference  # noqa: E402


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in list(os.environ):
        if name.startswith(("CONFLUENT_", "STREAMHOUSE_", "KAFKA_", "LIGHTNING_", "DATABASE_URL")):
            monkeypatch.delenv(name, raising=False)


@pytest.fixture
def ref():
    return default_reference()


@pytest.fixture
def mem_db():
    db = Database("sqlite://:memory:")
    yield db
    db.close()
