from pathlib import Path
from types import SimpleNamespace

import pytest

from streamhouse_retail import flinkjobs
from streamhouse_retail.config import load_settings
from streamhouse_retail.errors import FlinkGatewayError, StreamhouseError


class FakeClient:
    def __init__(self, running=None):
        self.running, self.executed, self.cancelled = running or {}, [], []
        self.sessions = []

    def wait_ready(self, t):
        return None

    def running_job_names(self):
        return self.running

    def session(self, name):
        client = self

        class Ctx:
            def __enter__(self):
                client.sessions.append(name)
                return name

            def __exit__(self, *a):
                return False
        return Ctx()

    def execute(self, session, stmt):
        self.executed.append((session, stmt))

    def list_jobs(self):
        return [{"name": "streamhouse-x", "state": "RUNNING", "jid": "9"}]

    def cancel_job(self, jid):
        self.cancelled.append(jid)


def write_sql(tmp_path: Path, jobs=("20-a.sql",), name="streamhouse-a"):
    (tmp_path / "10-views.sql").write_text("CREATE TEMPORARY VIEW v AS SELECT 1;")
    for f in jobs:
        (tmp_path / f).write_text(f"SET 'pipeline.name' = '{name}'; INSERT INTO sink_order_state SELECT '${{KAFKA_BOOTSTRAP}}';")
    return tmp_path


def test_real_sql_files_are_valid():
    prelude, jobs = flinkjobs.load_jobs()
    assert prelude and {j.name for j in jobs} == {
        "streamhouse-order-state", "streamhouse-sku-stock-health", "streamhouse-sla-breach-alerts",
        "streamhouse-fulfilment-kpis"}


def test_load_jobs_errors(tmp_path):
    with pytest.raises(StreamhouseError, match="missing"):
        flinkjobs.load_jobs(tmp_path)
    (tmp_path / "10-views.sql").write_text("SELECT 1;")
    with pytest.raises(StreamhouseError, match="no job files"):
        flinkjobs.load_jobs(tmp_path)
    (tmp_path / "20-x.sql").write_text("INSERT INTO t SELECT 1;")
    with pytest.raises(StreamhouseError, match="pipeline.name"):
        flinkjobs.load_jobs(tmp_path)


def test_submit_starts_and_skips(tmp_path):
    sql = write_sql(tmp_path)
    settings = load_settings(tmp_path / "none.env")
    fresh = FakeClient()
    assert flinkjobs.submit(fresh, settings, sql) == {"streamhouse-a": "started"}
    assert any("kafka:9092" in s for _, s in fresh.executed)
    assert any("CREATE TABLE IF NOT EXISTS sink_order_state" in s for _, s in fresh.executed)
    busy = FakeClient(running={"streamhouse-a": "1"})
    assert flinkjobs.submit(busy, settings, sql) == {"streamhouse-a": "running"}
    assert busy.executed == []


def test_submit_only_filter(tmp_path):
    sql = write_sql(tmp_path)
    settings = load_settings(tmp_path / "none.env")
    assert flinkjobs.submit(FakeClient(), settings, sql, only="20-a.sql") == {"streamhouse-a": "started"}
    with pytest.raises(StreamhouseError):
        flinkjobs.submit(FakeClient(), settings, sql, only="zzz")


def test_status_and_cancel():
    client = FakeClient(running={"streamhouse-x": "9", "streamhouse-y": "8"})
    assert flinkjobs.status(client)[0]["state"] == "RUNNING"
    assert flinkjobs.cancel(client, only="x") == ["streamhouse-x"] and client.cancelled == ["9"]


def test_template_values():
    values = flinkjobs.template_values(load_settings(Path("/nonexistent.env")))
    assert values["KAFKA_BOOTSTRAP"] == "kafka:9092" and "S3_ENDPOINT" in values


def test_main_commands(monkeypatch, capsys, tmp_path):
    client = FakeClient()
    monkeypatch.setattr(flinkjobs, "client_from", lambda s: client)
    sql = write_sql(tmp_path)
    assert flinkjobs.main(["submit", "--sql-dir", str(sql)]) == 0
    assert "started" in capsys.readouterr().out
    assert flinkjobs.main(["status"]) == 0 and "RUNNING" in capsys.readouterr().out
    assert flinkjobs.main(["cancel"]) == 0

    def boom(*a, **k):
        raise FlinkGatewayError("down")
    monkeypatch.setattr(flinkjobs, "submit", boom)
    assert flinkjobs.main(["submit"]) == 1


def test_main_refuses_cloud(monkeypatch):
    monkeypatch.setenv("STREAMHOUSE_PROFILE", "cloud")
    monkeypatch.setenv("CONFLUENT_BOOTSTRAP_SERVERS", "b:9092")
    monkeypatch.setenv("CONFLUENT_KAFKA_API_KEY", "k")
    monkeypatch.setenv("CONFLUENT_KAFKA_API_SECRET", "s")
    assert flinkjobs.main(["status"]) == 2
