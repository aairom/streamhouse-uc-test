import pytest

from streamhouse_retail.db import Database, backend_of, init_schema
from streamhouse_retail.errors import ConfigError
from streamhouse_retail.seed import (
    CARRIERS, PRODUCTS, WAREHOUSES, default_reference, load_reference, main, make_customers, seed_reference,
)


def test_backend_detection():
    assert backend_of("sqlite:///x.db") == "sqlite"
    assert backend_of("postgresql://u:p@h/db") == "postgres"
    with pytest.raises(ConfigError):
        backend_of("mysql://x")


def test_schema_and_seed_idempotent(mem_db):
    init_schema(mem_db)
    init_schema(mem_db)
    first = seed_reference(mem_db, customers=20)
    second = seed_reference(mem_db, customers=20)
    assert first == second == {"ref_warehouses": len(WAREHOUSES), "ref_carriers": len(CARRIERS),
                               "ref_products": len(PRODUCTS), "ref_customers": 20}
    ref = load_reference(mem_db)
    assert len(ref.products) == len(PRODUCTS) and ref.customers[0].customer_id == "C-00001"


def test_load_reference_requires_schema(mem_db):
    with pytest.raises(RuntimeError):
        load_reference(mem_db)


def test_customers_deterministic():
    assert make_customers(10) == make_customers(10)
    assert default_reference().products[0].sku == "SKU-1001"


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


def test_seed_main(tmp_path, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path}/seed.db")
    assert main(["--customers", "5"]) == 0
    db = Database(f"sqlite:///{tmp_path}/seed.db")
    try:
        assert db.query("SELECT COUNT(*) AS n FROM ref_customers")[0]["n"] == 5
    finally:
        db.close()
