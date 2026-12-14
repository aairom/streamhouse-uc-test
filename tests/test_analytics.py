"""Tests for analytics: the SQL runs on small in-memory Arrow tables; PyIceberg is replaced by fakes."""

import json
from datetime import datetime, timedelta
from types import SimpleNamespace

import pyarrow as pa
import pytest

from streamhouse_retail import analytics
from streamhouse_retail.errors import StreamhouseError

T0 = datetime(2026, 1, 10, 12, 0, 0)


def ts(hours):
    return T0 + timedelta(hours=hours)


@pytest.fixture
def frames():
    """Orders O1..O4 (O4 is 10 days old); O2 breached, O3 at risk; two warehouses; a duplicated alert."""
    orders = pa.table({
        "order_id": ["O1", "O2", "O3", "O4"],
        "warehouse": ["WH-A", "WH-A", "WH-B", "WH-B"],
        "order_ts": [ts(-1), ts(-2), ts(-3), ts(-24 * 10)],
    })
    shipments = pa.table({
        "order_id": ["O1", "O1", "O2", "O3", "O4"],
        "status": ["SHIPPED", "DELIVERED", "SHIPPED", "SHIPPED", "SHIPPED"],
        "event_ts": [ts(1), ts(5), ts(0), ts(1), ts(-24 * 10 + 9)],
    })
    alerts = pa.table({
        "order_id": ["O2", "O2", "O2", "O3"],
        "sku": ["SKU-1", "SKU-1", "SKU-1", "SKU-2"],
        "warehouse": ["WH-A", "WH-A", "WH-A", "WH-B"],
        "carrier": ["C1", "C1", "C1", "C2"],
        "risk_reason": ["STOCK_SHORTAGE"] * 3 + ["CARRIER_DELAY"],
        "sla_risk": ["HIGH", "BREACHED", "HIGH", "HIGH"],
    })
    kpis = pa.table({
        "kpi_key": ["WH-A|1", "WH-A|1", "WH-B|1"],
        "warehouse": ["WH-A", "WH-A", "WH-B"],
        "window_start": [ts(0), ts(0), ts(0)],
        "window_end": [ts(1), ts(2), ts(1)],      # the second WH-A version is newer
        "events": [5, 9, 4], "shipped": [2, 3, 1], "delivered": [0, 1, 0],
        "late_deliveries": [0, 0, 0], "delayed": [0, 1, 0], "backordered": [0, 0, 1],
    })
    return {"orders": orders, "shipment_events": shipments, "sla_breach_alerts": alerts, "fulfilment_kpis": kpis}


def test_sla_summary_counts_window_and_breaches(frames):
    report = analytics.run_report(frames, days=7)
    assert report["sla_summary"] == [{"orders": 3, "orders_at_risk": 2, "orders_breached": 1,
                                      "at_risk_pct": 66.67, "breach_pct": 33.33}]
    wide = analytics.run_report(frames, days=30)["sla_summary"][0]
    assert wide["orders"] == 4


def test_order_to_ship_hours_by_warehouse(frames):
    rows = {r["warehouse"]: r for r in analytics.run_report(frames, 7)["order_to_ship_hours"]}
    assert rows["WH-A"]["shipped_orders"] == 2 and rows["WH-A"]["avg_hours"] == 2.0   # O1: 2h, O2: 2h
    assert rows["WH-B"] == {"warehouse": "WH-B", "shipped_orders": 1, "avg_hours": 4.0}


def test_alert_drivers_count_distinct_orders(frames):
    report = analytics.run_report(frames, 7)
    assert report["alert_drivers_by_sku"][0] == {"sku": "SKU-1", "risk_reason": "STOCK_SHORTAGE", "orders": 1}
    assert report["alert_drivers_by_warehouse"][0]["orders"] == 1
    assert {r["sku"] for r in report["alert_drivers_by_sku"]} == {"SKU-1", "SKU-2"}


def test_kpis_keep_newest_version_per_key(frames):
    kpis = {r["warehouse"]: r for r in analytics.run_report(frames, 7)["warehouse_kpis"]}
    assert kpis["WH-A"]["events"] == 9 and kpis["WH-A"]["delivered"] == 1   # not 5 + 9
    assert kpis["WH-B"]["backordered"] == 1


def test_days_must_be_positive(frames):
    with pytest.raises(StreamhouseError, match="at least 1"):
        analytics.run_report(frames, 0)


def test_render_and_write_report(frames, tmp_path):
    report = analytics.run_report(frames, 7)
    md = analytics.render_markdown(report)
    assert "## SLA breach rate" in md and "| WH-A |" in md
    assert "_no rows_" in analytics.render_markdown({**report, "alert_drivers_by_sku": []})
    paths = analytics.write_report(report, tmp_path / "new" / "output", datetime(2026, 1, 2, 3, 4, 5))
    assert [p.name for p in paths] == ["20260102_030405_analytics_report.json", "20260102_030405_analytics_report.md"]
    assert json.loads(paths[0].read_text())["window_days"] == 7


class NoSuchTableError(Exception):
    pass


class FakeScan:
    def __init__(self, n):
        self.n = n

    def to_arrow(self):
        return pa.table({"x": list(range(self.n))})


class FakeTable:
    def __init__(self, counts):
        self.counts = counts            # snapshot_id -> rows
        self.metadata = SimpleNamespace(snapshots=[SimpleNamespace(snapshot_id=i, timestamp_ms=1_700_000_000_000 + i)
                                                    for i in counts])

    def scan(self, snapshot_id=None):
        return FakeScan(self.counts[snapshot_id] if snapshot_id else max(self.counts.values()))


@pytest.fixture
def settings():
    from streamhouse_retail.config import load_settings
    return load_settings()


@pytest.fixture
def patch_load_table(monkeypatch):
    def install(table):
        monkeypatch.setattr(analytics, "load_table", lambda catalog, settings, ident: table)
    return install


def test_time_travel_compares_first_and_latest_snapshot(settings, patch_load_table):
    patch_load_table(FakeTable({3: 30, 1: 10, 2: 20}))
    result = analytics.time_travel(settings, "orders", catalog=object())
    assert result["snapshots"] == 3 and result["first"]["rows"] == 10 and result["latest"]["rows"] == 30
    assert result["rows_added_since_first"] == 20


def test_time_travel_needs_two_snapshots(settings, patch_load_table):
    patch_load_table(FakeTable({1: 10}))
    with pytest.raises(StreamhouseError, match="1 snapshot"):
        analytics.time_travel(settings, "orders", catalog=object())


def test_load_frames_reads_every_table_and_hints_on_missing(settings, monkeypatch):
    class Cat:
        pass
    monkeypatch.setattr(analytics, "load_table", lambda c, s, ident: SimpleNamespace(scan=lambda: FakeScan(2)))
    frames = analytics.load_frames(settings, Cat())
    assert set(frames) == {"orders", "shipment_events", "sla_breach_alerts", "fulfilment_kpis"}

    def missing(c, s, ident):
        raise NoSuchTableError(ident)
    monkeypatch.setattr(analytics, "load_table", missing)
    with pytest.raises(StreamhouseError, match="tableflow start"):
        analytics.load_frames(settings, Cat())

    def broken(c, s, ident):
        raise OSError("s3 down")
    monkeypatch.setattr(analytics, "load_table", broken)
    with pytest.raises(StreamhouseError, match="OSError"):
        analytics.load_frames(settings, Cat())


class FakeEvolutionTable:
    """Just enough of a PyIceberg table to exercise schema_evolution's flow."""

    def __init__(self):
        self.fields = ["id", "note"]
        self.rows, self.snaps = [], 0

    def schema(self):
        return SimpleNamespace(fields=[SimpleNamespace(name=n) for n in self.fields])

    def append(self, data):
        for row in data.to_pylist():
            self.rows.append({f: row.get(f) for f in self.fields} | {k: v for k, v in row.items() if k in self.fields})
        self.snaps += 1

    def update_schema(self):
        table = self

        class Ctx:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def add_column(self, name, typ):
                table.fields.append(name)
                for r in table.rows:
                    r[name] = None
        return Ctx()

    @property
    def metadata(self):
        return SimpleNamespace(snapshots=[0] * self.snaps)

    def scan(self):
        return SimpleNamespace(to_arrow=lambda: SimpleNamespace(to_pylist=lambda: list(self.rows)))


def test_schema_evolution_flow(settings, monkeypatch):
    table = FakeEvolutionTable()
    calls = []

    class Cat:
        def drop_table(self, ident):
            calls.append(("drop", ident))
            raise NoSuchTableError(ident)

        def create_table(self, ident, schema):
            calls.append(("create", ident))
    monkeypatch.setattr(analytics, "load_table", lambda c, s, ident: table)
    result = analytics.schema_evolution(settings, Cat())
    assert calls == [("drop", "retail.schema_demo"), ("create", "retail.schema_demo")]
    assert result["columns_before"] == ["id", "note"] and result["columns_after"] == ["id", "note", "priority"]
    assert [r["priority"] for r in result["rows"]] == [None, None, "HIGH"] and result["snapshots"] == 2


def test_schema_evolution_reports_drop_failure(settings):
    class Cat:
        def drop_table(self, ident):
            raise RuntimeError("catalog down")
    with pytest.raises(StreamhouseError, match="cannot reset"):
        analytics.schema_evolution(settings, Cat())


def test_main_commands(monkeypatch, capsys, tmp_path, frames):
    monkeypatch.setenv("OUTPUT_DIR", str(tmp_path))
    monkeypatch.setattr(analytics, "load_frames", lambda s: frames)
    assert analytics.main(["report", "--days", "7"]) == 0
    out = capsys.readouterr().out
    assert "SLA breach rate" in out and len(list(tmp_path.glob("*_analytics_report.*"))) == 2
    monkeypatch.setattr(analytics, "time_travel", lambda s, t: {"table": t})
    assert analytics.main(["time-travel", "--table", "orders"]) == 0 and '"orders"' in capsys.readouterr().out
    monkeypatch.setattr(analytics, "schema_evolution", lambda s: {"ok": True})
    assert analytics.main(["schema-evolution"]) == 0


def test_main_errors_and_cloud(monkeypatch):
    monkeypatch.setattr(analytics, "load_frames", lambda s: (_ for _ in ()).throw(StreamhouseError("no tables")))
    assert analytics.main(["report"]) == 1
    monkeypatch.setenv("STREAMHOUSE_PROFILE", "cloud")
    for name in ("CONFLUENT_KAFKA_API_KEY", "CONFLUENT_KAFKA_API_SECRET", "CONFLUENT_BOOTSTRAP_SERVERS"):
        monkeypatch.setenv(name, "x")   # nosecret - test value
    assert analytics.main(["report"]) == 2
