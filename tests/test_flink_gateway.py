import pytest
import requests

from streamhouse_retail.errors import FlinkGatewayError
from streamhouse_retail.flink_gateway import FlinkGatewayClient, StatementResult, _head, root_cause


class Resp:
    def __init__(self, status=200, body=None, text=""):
        self.status_code, self._body, self.text = status, body, text
        self.content = b"x" if body is not None or text else b""

    def json(self):
        if self._body is None:
            raise ValueError("no json")
        return self._body


class FakeHttp:
    """Routes (method, url-suffix) to queued responses."""

    def __init__(self, routes):
        self.routes, self.calls = routes, []

    def request(self, method, url, timeout=None, **kw):
        self.calls.append((method, url))
        for (m, suffix), queue in self.routes.items():
            if m == method and url.endswith(suffix):
                item = queue.pop(0) if len(queue) > 1 else queue[0]
                if isinstance(item, Exception):
                    raise item
                return item
        raise AssertionError(f"unrouted {method} {url}")


def client(routes, **kw):
    return FlinkGatewayClient("http://gw", "http://rest", poll_interval=0, retries=2, http=FakeHttp(routes), **kw)


def test_root_cause():
    assert root_cause(["boom\nCaused by: A\nCaused by: B: real"]) == "Caused by: B: real"
    assert root_cause("first line\nother") == "first line"
    assert root_cause(None) == "unknown error" and len(root_cause("x" * 2000)) == 600


def test_execute_returns_rows():
    c = client({
        ("POST", "/statements"): [Resp(body={"operationHandle": "op"})],
        ("GET", "/status"): [Resp(body={"status": "RUNNING"}), Resp(body={"status": "FINISHED"})],
        ("GET", "/result/0"): [Resp(body={"resultType": "PAYLOAD", "nextResultUri": "n",
                                          "results": {"columns": [{"name": "c"}], "data": [{"fields": [1]}]}})],
        ("GET", "/result/1"): [Resp(body={"resultType": "EOS", "results": {"columns": [], "data": []}})],
    })
    res = c.execute("sess", "SELECT 1;")
    assert res.columns == ["c"] and res.rows == [[1]] and res.first == 1


def test_execute_error_includes_cause():
    c = client({
        ("POST", "/statements"): [Resp(body={"operationHandle": "op"})],
        ("GET", "/status"): [Resp(body={"status": "ERROR"})],
        ("GET", "/result/0"): [Resp(500, {"errors": ["x\nCaused by: bad column"]})],
    })
    with pytest.raises(FlinkGatewayError, match="bad column"):
        c.execute("sess", "SELECT nope")


def test_execute_times_out():
    c = client({
        ("POST", "/statements"): [Resp(body={"operationHandle": "op"})],
        ("GET", "/status"): [Resp(body={"status": "RUNNING"})],
    }, statement_timeout=0)
    with pytest.raises(FlinkGatewayError, match="timed out"):
        c.execute("sess", "SELECT 1")


def test_http_error_and_non_json():
    c = client({("GET", "/overview"): [Resp(503, text="unavailable")]})
    with pytest.raises(FlinkGatewayError, match="HTTP 503"):
        c.overview()


def test_connection_errors_are_retried_then_raised(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda s: None)
    c = client({("GET", "/overview"): [requests.ConnectionError("down"), Resp(body={"jobs-running": 1})]})
    assert c.overview() == {"jobs-running": 1}
    c = client({("GET", "/overview"): [requests.Timeout("slow")]})
    with pytest.raises(FlinkGatewayError, match="cannot reach"):
        c.overview()


def test_wait_ready(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda s: None)
    ok = client({("GET", "/v1/info"): [Resp(body={})], ("GET", "/overview"): [Resp(body={})]})
    ok.wait_ready(5)
    bad = client({("GET", "/v1/info"): [Resp(503, {"message": "no"})]})
    with pytest.raises(FlinkGatewayError, match="not ready"):
        bad.wait_ready(0)


def test_session_lifecycle_and_close_errors():
    c = client({("POST", "/v1/sessions"): [Resp(body={"sessionHandle": "h"})],
                ("DELETE", "/v1/sessions/h"): [Resp(500, {"errors": ["gone"]})]})
    with c.session() as handle:
        assert handle == "h"
    assert ("DELETE", "http://gw/v1/sessions/h") in c.http.calls


def test_jobs():
    jobs = {"jobs": [{"name": "streamhouse-a", "jid": "1", "state": "RUNNING"},
                     {"name": "streamhouse-b", "jid": "2", "state": "FAILED"},
                     {"name": "other", "jid": "3", "state": "RUNNING"}]}
    c = client({("GET", "/jobs/overview"): [Resp(body=jobs)], ("PATCH", "/jobs/1"): [Resp(200, {})]})
    assert c.running_job_names() == {"streamhouse-a": "1"}
    c.cancel_job("1")
    assert ("PATCH", "http://rest/jobs/1") in c.http.calls


def test_helpers():
    assert StatementResult().first is None
    assert _head("a  b\n c", 100) == "a b c" and _head("x" * 300).endswith("...")
