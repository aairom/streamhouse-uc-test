"""Tests for lightning/client.py."""

import pytest

from streamhouse_retail.config import load_settings
from streamhouse_retail.errors import QueryRejected, StreamhouseError
from streamhouse_retail.lightning.client import LightningClient, latest_per_key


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
