"""Tests for lightning/cli.py."""

import pytest

from streamhouse_retail.config import load_settings
from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.lightning import cli
from tests.test_client import Resp, cloud_settings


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
