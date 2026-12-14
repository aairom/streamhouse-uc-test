import pytest

from streamhouse_retail.errors import QueryRejected
from streamhouse_retail.lightning.guard import check_query, tokenize

T = {"order_state", "sku_stock_health"}


def ok(sql, **kw):
    return check_query(sql, T, **kw)


def test_accepts_plain_select_and_adds_limit():
    q = ok("select order_id, sla_risk from order_state where sla_risk = 'HIGH' order by as_of desc")
    assert q.tables == ("order_state",) and q.sql.endswith("LIMIT 200") and q.limit == 200


def test_limit_is_capped_and_kept_when_lower():
    assert ok("SELECT * FROM order_state LIMIT 10").limit == 10
    assert ok("SELECT * FROM order_state LIMIT 5000").sql.endswith("LIMIT 200")
    assert ok("SELECT * FROM order_state;;").sql.count(";") == 0


def test_strings_and_comments_do_not_confuse_the_parser():
    q = ok("SELECT * FROM order_state WHERE order_id = 'a;b -- not a comment' /* c */ -- tail")
    assert "a;b -- not a comment" in q.sql
    assert ok("SELECT * FROM order_state WHERE order_id = 'it''s'").tables == ("order_state",)
    assert ok('SELECT "order_id" FROM order_state').tables == ("order_state",)


@pytest.mark.parametrize("sql", [
    "", "   ", "DELETE FROM order_state", "UPDATE order_state SET qty = 1", "INSERT INTO order_state VALUES (1)",
    "DROP TABLE order_state", "SELECT * FROM order_state; DROP TABLE order_state",
    "SELECT * FROM order_state WHERE 1=1; SELECT 1", "PRAGMA table_info(order_state)",
    "ATTACH DATABASE 'x' AS y", "WITH a AS (SELECT 1) SELECT * FROM order_state",
    "SELECT * FROM order_state UNION SELECT * FROM sku_stock_health",
    "SELECT * FROM order_state JOIN sku_stock_health ON 1=1", "SELECT * FROM order_state, sku_stock_health",
    "SELECT * FROM sqlite_master", "SELECT * FROM \"sqlite_master\"", "SELECT * FROM pg_catalog.pg_tables",
    "SELECT * FROM information_schema.tables", "SELECT * FROM nope", "SELECT 1",
    "SELECT COUNT(*) FROM order_state", "SELECT sku FROM order_state GROUP BY sku",
    "SELECT * FROM order_state LIMIT 5 OFFSET 5", "SELECT * FROM order_state LIMIT 0",
    "SELECT * FROM order_state LIMIT 5 -- x\n ORDER BY sku", "SELECT load_extension('x') FROM order_state",
    "SELECT * FROM order_state WHERE x = 'unterminated", "SELECT pg_sleep(10) FROM order_state",
    "SELECT * INTO t FROM order_state", "SELECT * FROM", "SELECT * FROM (SELECT 1)",
    "SELECT * FROM order_state WHERE a = 1 EXPLAIN", "SELECT \x00 FROM order_state",
])
def test_rejects(sql):
    with pytest.raises(QueryRejected):
        ok(sql)


def test_length_limit():
    with pytest.raises(QueryRejected, match="longer"):
        ok("SELECT * FROM order_state WHERE a = '" + "x" * 3000 + "'")
    with pytest.raises(QueryRejected):
        check_query(None, T)


def test_group_by_hint():
    with pytest.raises(QueryRejected, match="Iceberg"):
        ok("SELECT sku FROM order_state GROUP BY sku")


def test_tokenize():
    assert tokenize("SELECT a, 'x y' -- c\n FROM t") == ["SELECT", "a", ",", "'x y'", "FROM", "t"]
    with pytest.raises(QueryRejected):
        tokenize("SELECT 'oops")
