"""Reference data seed and loader. `python -m streamhouse_retail.seed` creates the schema and loads it."""

from __future__ import annotations

import argparse
import random
from dataclasses import dataclass

from streamhouse_retail.config import load_settings
from streamhouse_retail.db import Database, init_schema
from streamhouse_retail.logging_utils import get_logger, setup_logging

log = get_logger(__name__)

# The flash-sale hero product and the carrier that fails during the storyline.
HERO_SKU = "SKU-1001"
HERO_WAREHOUSE = "WH-WEST"
FLAKY_CARRIER = "ECONOPOST"
FLAKY_WAREHOUSE = "WH-EAST"

WAREHOUSES = [
    ("WH-EAST", "Newark Fulfilment Centre", "US-EAST", 6.0),
    ("WH-WEST", "Reno Fulfilment Centre", "US-WEST", 5.0),
    ("WH-CENTRAL", "Dallas Fulfilment Centre", "US-CENTRAL", 8.0),
]
CARRIERS = [
    ("SWIFTSHIP", "SwiftShip Express", 12.0, 0.04),
    ("ROADRUNNER", "RoadRunner Freight", 20.0, 0.10),
    ("ECONOPOST", "EconoPost Ground", 30.0, 0.22),
]
# (sku, name, category, unit_price, popularity weight, initial stock per warehouse)
PRODUCTS = [
    ("SKU-1001", "Aurora Trail Running Shoe", "Footwear", 129.0, 3.0, 60),
    ("SKU-1002", "Summit 40L Backpack", "Bags", 149.0, 2.0, 400),
    ("SKU-1003", "Glacier Insulated Jacket", "Outerwear", 219.0, 1.5, 300),
    ("SKU-1004", "Ridge Merino Base Layer", "Apparel", 79.0, 2.5, 500),
    ("SKU-1005", "Beacon Headlamp 600", "Gear", 49.0, 3.5, 800),
    ("SKU-1006", "Orbit Insulated Bottle", "Gear", 29.0, 4.0, 1200),
    ("SKU-1007", "Canyon Hiking Pole Set", "Gear", 89.0, 1.2, 350),
    ("SKU-1008", "Drift Waterproof Shell", "Outerwear", 189.0, 1.4, 320),
    ("SKU-1009", "Pioneer 2P Tent", "Camping", 329.0, 0.8, 150),
    ("SKU-1010", "Ember Camp Stove", "Camping", 69.0, 1.8, 450),
    ("SKU-1011", "Cirrus Sleeping Bag", "Camping", 159.0, 1.1, 260),
    ("SKU-1012", "Vista Polarised Sunglasses", "Accessories", 99.0, 2.2, 600),
]
TIERS = ("STANDARD", "PLUS", "VIP")
REGIONS = ("US-EAST", "US-WEST", "US-CENTRAL")


@dataclass(frozen=True)
class Warehouse:
    warehouse_id: str
    name: str
    region: str
    handling_hours: float


@dataclass(frozen=True)
class Carrier:
    carrier_id: str
    name: str
    transit_hours: float
    delay_propensity: float


@dataclass(frozen=True)
class Product:
    sku: str
    name: str
    category: str
    unit_price: float
    popularity: float
    initial_stock: int


@dataclass(frozen=True)
class Customer:
    customer_id: str
    name: str
    tier: str
    region: str


@dataclass(frozen=True)
class Reference:
    warehouses: list[Warehouse]
    carriers: list[Carrier]
    products: list[Product]
    customers: list[Customer]


_UPSERT = {
    "ref_warehouses": "INSERT INTO ref_warehouses (warehouse_id, name, region, handling_hours) VALUES (?,?,?,?) "
                      "ON CONFLICT (warehouse_id) DO UPDATE SET name=excluded.name, region=excluded.region, "
                      "handling_hours=excluded.handling_hours",
    "ref_carriers": "INSERT INTO ref_carriers (carrier_id, name, transit_hours, delay_propensity) VALUES (?,?,?,?) "
                    "ON CONFLICT (carrier_id) DO UPDATE SET name=excluded.name, transit_hours=excluded.transit_hours, "
                    "delay_propensity=excluded.delay_propensity",
    "ref_products": "INSERT INTO ref_products (sku, name, category, unit_price, popularity, initial_stock) "
                    "VALUES (?,?,?,?,?,?) ON CONFLICT (sku) DO UPDATE SET name=excluded.name, "
                    "category=excluded.category, unit_price=excluded.unit_price, popularity=excluded.popularity, "
                    "initial_stock=excluded.initial_stock",
    "ref_customers": "INSERT INTO ref_customers (customer_id, name, tier, region) VALUES (?,?,?,?) "
                     "ON CONFLICT (customer_id) DO UPDATE SET name=excluded.name, tier=excluded.tier, "
                     "region=excluded.region",
}

_FIRST = ("Alex", "Sam", "Jordan", "Taylor", "Morgan", "Casey", "Riley", "Jamie", "Avery", "Quinn")
_LAST = ("Rivera", "Chen", "Okafor", "Novak", "Haddad", "Silva", "Kowalski", "Tanaka", "Murphy", "Berg")


def make_customers(count: int = 200, seed: int = 7) -> list[tuple[str, str, str, str]]:
    """Deterministic synthetic customers (names are fictional; no personal data)."""
    rng = random.Random(seed)
    rows = []
    for n in range(1, count + 1):
        tier = rng.choices(TIERS, weights=(80, 15, 5))[0]
        rows.append((f"C-{n:05d}", f"{rng.choice(_FIRST)} {rng.choice(_LAST)}", tier, rng.choice(REGIONS)))
    return rows


def seed_reference(db: Database, customers: int = 200) -> dict[str, int]:
    """Load (or refresh) all reference tables. Idempotent."""
    db.executemany(_UPSERT["ref_warehouses"], WAREHOUSES)
    db.executemany(_UPSERT["ref_carriers"], CARRIERS)
    db.executemany(_UPSERT["ref_products"], PRODUCTS)
    db.executemany(_UPSERT["ref_customers"], make_customers(customers))
    counts = {t: db.query(f"SELECT COUNT(*) AS n FROM {t}")[0]["n"] for t in _UPSERT}
    log.info("reference data loaded: %s", counts)
    return counts


def load_reference(db: Database) -> Reference:
    """Read the reference tables back as typed objects (ordered for determinism)."""
    for table in _UPSERT:
        if not db.table_exists(table):
            raise RuntimeError(f"{table} is missing; run: python -m streamhouse_retail.seed")
    return Reference(
        warehouses=[Warehouse(**r) for r in db.query("SELECT * FROM ref_warehouses ORDER BY warehouse_id")],
        carriers=[Carrier(**r) for r in db.query("SELECT * FROM ref_carriers ORDER BY carrier_id")],
        products=[Product(**r) for r in db.query("SELECT * FROM ref_products ORDER BY sku")],
        customers=[Customer(**r) for r in db.query("SELECT * FROM ref_customers ORDER BY customer_id")],
    )


def default_reference() -> Reference:
    """In-memory reference data (no database), used by --dry-run and tests."""
    return Reference(
        warehouses=[Warehouse(*w) for w in WAREHOUSES],
        carriers=[Carrier(*c) for c in CARRIERS],
        products=[Product(*p) for p in PRODUCTS],
        customers=[Customer(*c) for c in make_customers()],
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Create the reference schema and load seed data.")
    parser.add_argument("--customers", type=int, default=200, help="number of synthetic customers")
    args = parser.parse_args(argv)
    setup_logging()
    settings = load_settings()
    db = Database(settings.database_url)
    try:
        init_schema(db)
        seed_reference(db, args.customers)
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
