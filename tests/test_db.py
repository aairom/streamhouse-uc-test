"""Tests for db.py."""

import pytest

from streamhouse_retail.db import Database, backend_of, init_schema
from streamhouse_retail.errors import ConfigError


def test_backend_detection():
    assert backend_of("sqlite:///x.db") == "sqlite"
    assert backend_of("postgresql://u:p@h/db") == "postgres"
    with pytest.raises(ConfigError):
        backend_of("mysql://x")


def test_init_schema_is_idempotent(mem_db):
    init_schema(mem_db)
    init_schema(mem_db)
    assert mem_db.table_exists("ref_products")


def test_transaction_rolls_back(mem_db):
    mem_db.execute("CREATE TABLE t (a INTEGER PRIMARY KEY)")
    with pytest.raises(Exception):
        with mem_db.transaction():
            mem_db._conn.execute("INSERT INTO t VALUES (1)")
            raise RuntimeError("boom")
    assert mem_db.query("SELECT COUNT(*) AS n FROM t")[0]["n"] == 0


def test_file_database_created(tmp_path):
    db = Database(f"sqlite:///{tmp_path}/sub/x.db")
    try:
        db.execute("CREATE TABLE t (a INTEGER)")
        assert db.table_exists("t") and not db.table_exists("zzz")
    finally:
        db.close()
