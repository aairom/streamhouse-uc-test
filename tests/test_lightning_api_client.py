import pytest
from fastapi.testclient import TestClient

from streamhouse_retail.config import load_settings
from streamhouse_retail.errors import QueryRejected, StreamhouseError
from streamhouse_retail.lightning import api as api_mod
from streamhouse_retail.lightning import cli
from streamhouse_retail.lightning.api import ConsumerThread, create_app, lightning_database_url
from streamhouse_retail.lightning.client import LightningClient, latest_per_key
from streamhouse_retail.lightning.store import LightningStore, load_config


@pytest.fixture
def http(mem_db):
    store = LightningStore(mem_db, load_config())
    store.create_tables()
    from tests.test_lightning_store import state
    store.apply("order_state", [(f"O{i}", state(order_id=f"O{i}", risk="HIGH" if i % 2 else "OK")) for i in range(6)])
    started = []

    class Bg:
        def start(self): started.append("start")
        def stop(self): started.append("stop")
    with TestClient(create_app(store, Bg())) as client:
        yield client
    assert started == ["start", "stop"]


def test_health_and_tables(http):
    assert http.get("/health").json()["status"] == "ok"
    assert {t["name"] for t in http.get("/tables").json()} >= {"order_state", "inventory_history"}


def test_query_ok_and_cap(http):
    body = http.post("/query", json={"query": "SELECT order_id FROM order_state WHERE sla_risk = 'HIGH'"}).json()
    assert body["row_count"] == 3 and body["result"]["schema"]["columns"] == [{"name": "order_id"}]
    assert http.post("/query", json={"query": "SELECT * FROM order_state LIMIT 2"}).json()["row_count"] == 2


@pytest.mark.parametrize("sql", ["DROP TABLE order_state", "SELECT * FROM sqlite_master",
                                 "SELECT * FROM order_state; SELECT 1", "SELECT nope FROM order_state"])
def test_query_rejected_is_400(http, sql):
    assert http.post("/query", json={"query": sql}).status_code == 400


def test_query_validation(http):
    assert http.post("/query", json={}).status_code == 422
    assert http.post("/query", json={"query": ""}).status_code == 422


def test_database_url_and_consumer_thread():
    assert lightning_database_url("sqlite:///data/streamhouse.db").endswith("lightning.db")
    assert lightning_database_url("postgresql://x") == "postgresql://x"
    ran = []

    class F:
        def run(self, stop): ran.append(stop.is_set()); stop.wait(1)
    t = ConsumerThread(F)
    t.start()
    t.stop()
    assert ran == [False]
    ConsumerThread(lambda: 1 / 0)._run()  # crash is logged, not raised


class Resp:
    def __init__(self, code, body):
        self.status_code, self._b, self.text = code, body, str(body)

    def json(self): return self._b
    def raise_for_status(self): pass


class Http:
    def __init__(self, resp): self.resp, self.calls = resp, []

    def post(self, url, json=None, auth=None, timeout=None):
        self.calls.append((url, json, auth))
        if isinstance(self.resp, Exception):
            raise self.resp
        return self.resp

    def get(self, url, timeout=None, **kw): return self.resp


def local():
    return load_settings()


def test_client_local_query_and_errors():
    ok = Resp(200, {"result": {"schema": {"columns": [{"name": "a"}]}, "data": [[1], [2]]}})
    c = LightningClient(local(), http=Http(ok))
    assert c.query("SELECT a FROM t") == [{"a": 1}, {"a": 2}]
    with pytest.raises(QueryRejected, match="nope"):
        LightningClient(local(), http=Http(Resp(400, {"detail": "nope"}))).query("x")
    with pytest.raises(StreamhouseError, match="HTTP 500"):
        LightningClient(local(), http=Http(Resp(500, {"detail": "x"}))).query("x")
    import requests
    with pytest.raises(StreamhouseError, match="not reachable"):
        LightningClient(local(), http=Http(requests.ConnectionError())).query("x")
    assert LightningClient(local(), http=Http(Resp(200, {"status": "ok"}))).health() == {"status": "ok"}
    assert LightningClient(local(), http=Http(Resp(200, [{"name": "t"}]))).tables() == [{"name": "t"}]


def cloud_settings(monkeypatch, tmp_path, rtce=True):
    for k, v in {"STREAMHOUSE_PROFILE": "cloud", "CONFLUENT_BOOTSTRAP_SERVERS": "b:9092",
                 "CONFLUENT_KAFKA_API_KEY": "k", "CONFLUENT_KAFKA_API_SECRET": "s",
                 "CONFLUENT_ENV_ID": "env-1", "CONFLUENT_CLUSTER_ID": "lkc-1", "CONFLUENT_REGION": "eu-west-1"}.items():
        monkeypatch.setenv(k, v)
    if rtce:
        monkeypatch.setenv("CONFLUENT_RTCE_API_KEY", "rk")
        monkeypatch.setenv("CONFLUENT_RTCE_API_SECRET", "rs")
    return load_settings(tmp_path / "x.env")


def test_client_cloud_endpoint_and_body(monkeypatch, tmp_path):
    s = cloud_settings(monkeypatch, tmp_path)
    http = Http(Resp(200, {"result": {"schema": {"columns": [{"name": "a"}]}, "data": [[1]]}}))
    c = LightningClient(s, http=http)
    assert c.query("SELECT a FROM t") == [{"a": 1}]
    url, body, auth = http.calls[0]
    assert url == "https://sql.eu-west-1.aws.confluent.cloud/query/v1alpha1"
    assert body == {"catalog_name": "env-1", "database_name": "lkc-1", "query": "SELECT a FROM t"}
    assert auth == ("rk", "rs") and c.tables() == [] and c.health() == {"status": "cloud"}


def test_client_cloud_requires_credentials(monkeypatch, tmp_path):
    with pytest.raises(StreamhouseError):
        LightningClient(cloud_settings(monkeypatch, tmp_path, rtce=False))


def test_latest_per_key():
    rows = [{"k": "a", "v": "1"}, {"k": "a", "v": "3"}, {"k": "a", "v": "2"}, {"k": "b", "v": None}]
    assert sorted(latest_per_key(rows, "k", "v"), key=lambda r: r["k"]) == [{"k": "a", "v": "3"}, {"k": "b", "v": None}]


class CloudHttp:
    def __init__(self, existing=(), list_code=200, post_code=200):
        self.existing, self.list_code, self.post_code, self.posted = existing, list_code, post_code, []

    def get(self, url, **kw):
        return Resp(self.list_code, {"data": [{"spec": {"topic_name": t}} for t in self.existing]})

    def post(self, url, json=None, **kw):
        self.posted.append(json["spec"]["topic_name"])
        return Resp(self.post_code, {})


def test_enable_cloud(monkeypatch, tmp_path):
    s = cloud_settings(monkeypatch, tmp_path)
    http = CloudHttp(existing={"order_state"})
    assert cli.enable_cloud(s, http) == ["sku_stock_health", "sla_breach_alerts", "fulfilment_kpis"]
    with pytest.raises(StreamhouseError):
        cli.enable_cloud(s, CloudHttp(list_code=403))
    with pytest.raises(StreamhouseError):
        cli.enable_cloud(s, CloudHttp(post_code=500))
    monkeypatch.delenv("CONFLUENT_RTCE_API_KEY")
    with pytest.raises(StreamhouseError):
        cli.enable_cloud(load_settings(tmp_path / "x.env"), CloudHttp())


def test_cli_commands(monkeypatch, capsys):
    assert cli.main(["enable"]) == 0 and "order_state" in capsys.readouterr().out

    class FakeClient:
        def __init__(self, s): pass
        def health(self): return {"status": "ok"}
        def query(self, sql): return [{"a": 1}]
    monkeypatch.setattr(cli, "LightningClient", FakeClient)
    assert cli.main(["status"]) == 0 and '"ok"' in capsys.readouterr().out
    assert cli.main(["query", "SELECT 1"]) == 0 and '{"a": 1}' in capsys.readouterr().out
    monkeypatch.setattr(FakeClient, "health", lambda self: (_ for _ in ()).throw(StreamhouseError("down")))
    assert cli.main(["status"]) == 1


def test_build_default_app(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path}/streamhouse.db")
    app = api_mod.build_default_app()
    with TestClient(app.router.lifespan_context and app, raise_server_exceptions=False) as c:  # starts the thread
        assert c.get("/health").status_code == 200
