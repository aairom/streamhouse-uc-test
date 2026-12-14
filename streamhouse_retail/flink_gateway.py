"""Thin client for the Flink SQL Gateway REST API and the Flink cluster REST API.

Only what the demo needs: open a session, run statements, read their results, list and cancel jobs.
Every call has a timeout, transient connection errors are retried, and failures surface as
`FlinkGatewayError` carrying the Flink root cause instead of a bare HTTP status.
"""

from __future__ import annotations

import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Iterator

import requests

from streamhouse_retail.errors import FlinkGatewayError
from streamhouse_retail.logging_utils import get_logger

log = get_logger(__name__)
_TERMINAL_OK = {"FINISHED"}
_TERMINAL_BAD = {"ERROR", "CANCELED", "CLOSED", "TIMEOUT"}
JOB_PREFIX = "streamhouse-"


@dataclass
class StatementResult:
    columns: list[str] = field(default_factory=list)
    rows: list[list[Any]] = field(default_factory=list)

    @property
    def first(self) -> Any:
        return self.rows[0][0] if self.rows and self.rows[0] else None


def root_cause(errors: list[str] | str | None) -> str:
    """Shorten a Flink stack trace to its most useful line (the last 'Caused by', else the first line)."""
    text = "\n".join(errors) if isinstance(errors, list) else (errors or "")
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    caused = [ln for ln in lines if "Caused by:" in ln]
    pick = caused[-1] if caused else (lines[0] if lines else "unknown error")
    return pick[:600]


class FlinkGatewayClient:
    def __init__(self, gateway_url: str, rest_url: str, timeout: float = 20.0, poll_interval: float = 0.5,
                 statement_timeout: float = 180.0, retries: int = 3, http: Any = None) -> None:
        self.gateway = gateway_url.rstrip("/")
        self.rest = rest_url.rstrip("/")
        self.timeout = timeout
        self.poll_interval = poll_interval
        self.statement_timeout = statement_timeout
        self.retries = retries
        self.http = http or requests.Session()

    # ---- transport -----------------------------------------------------------------------------
    def _call(self, method: str, url: str, **kwargs: Any) -> Any:
        last: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                resp = self.http.request(method, url, timeout=self.timeout, **kwargs)
            except (requests.ConnectionError, requests.Timeout) as exc:
                last = exc
                log.warning("%s %s failed (%s), attempt %d/%d", method, url, exc.__class__.__name__, attempt,
                            self.retries)
                time.sleep(min(2.0 * attempt, 5.0) if self.poll_interval else 0)
                continue
            if resp.status_code >= 400:
                try:
                    body = resp.json()
                except ValueError:
                    body = {"errors": [resp.text]}
                raise FlinkGatewayError(f"{method} {url} -> HTTP {resp.status_code}: "
                                        f"{root_cause(body.get('errors') or body.get('message'))}")
            return resp.json() if resp.content else {}
        raise FlinkGatewayError(f"cannot reach {url}: {last}")

    # ---- health --------------------------------------------------------------------------------
    def wait_ready(self, timeout: float = 120.0) -> None:
        """Block until the gateway and the cluster answer (used right after `compose up`)."""
        deadline = time.monotonic() + timeout
        while True:
            try:
                self._call("GET", f"{self.gateway}/v1/info")
                self._call("GET", f"{self.rest}/overview")
                return
            except FlinkGatewayError as exc:
                if time.monotonic() >= deadline:
                    raise FlinkGatewayError(f"Flink not ready after {timeout:.0f}s: {exc}") from exc
                time.sleep(2 if self.poll_interval else 0)

    def overview(self) -> dict[str, Any]:
        return self._call("GET", f"{self.rest}/overview")

    # ---- sessions and statements ---------------------------------------------------------------
    def open_session(self, name: str = "streamhouse", properties: dict[str, str] | None = None) -> str:
        body = {"sessionName": name, "properties": properties or {}}
        return self._call("POST", f"{self.gateway}/v1/sessions", json=body)["sessionHandle"]

    def close_session(self, handle: str) -> None:
        try:
            self._call("DELETE", f"{self.gateway}/v1/sessions/{handle}")
        except FlinkGatewayError as exc:  # closing is best effort
            log.debug("close_session: %s", exc)

    @contextmanager
    def session(self, name: str = "streamhouse", properties: dict[str, str] | None = None) -> Iterator[str]:
        handle = self.open_session(name, properties)
        try:
            yield handle
        finally:
            self.close_session(handle)

    def execute(self, session: str, statement: str, timeout: float | None = None) -> StatementResult:
        """Run one statement and return its (first page of) results. Raises FlinkGatewayError on failure."""
        stmt = statement.strip().rstrip(";")
        op = self._call("POST", f"{self.gateway}/v1/sessions/{session}/statements",
                        json={"statement": stmt})["operationHandle"]
        base = f"{self.gateway}/v1/sessions/{session}/operations/{op}"
        deadline = time.monotonic() + (timeout or self.statement_timeout)
        while True:
            status = self._call("GET", f"{base}/status")["status"]
            if status in _TERMINAL_OK:
                break
            if status in _TERMINAL_BAD:
                detail = ""
                try:
                    self._call("GET", f"{base}/result/0")
                except FlinkGatewayError as exc:
                    detail = str(exc)
                raise FlinkGatewayError(f"statement {status}: {_head(stmt)} | {detail}")
            if time.monotonic() >= deadline:
                raise FlinkGatewayError(f"statement timed out after {timeout or self.statement_timeout:.0f}s: "
                                        f"{_head(stmt)}")
            time.sleep(self.poll_interval)
        return self._fetch(base)

    def _fetch(self, base: str) -> StatementResult:
        result = StatementResult()
        token = 0
        for _ in range(1000):
            page = self._call("GET", f"{base}/result/{token}", params={"rowFormat": "JSON"})
            payload = page.get("results") or {}
            if not result.columns:
                result.columns = [c["name"] for c in payload.get("columns", [])]
            result.rows += [row["fields"] for row in payload.get("data", [])]
            if page.get("resultType") == "EOS" or not page.get("nextResultUri"):
                break
            token += 1
        return result

    # ---- jobs (cluster REST) -------------------------------------------------------------------
    def list_jobs(self, prefix: str = JOB_PREFIX) -> list[dict[str, Any]]:
        jobs = self._call("GET", f"{self.rest}/jobs/overview").get("jobs", [])
        return [j for j in jobs if j.get("name", "").startswith(prefix)]

    def running_job_names(self, prefix: str = JOB_PREFIX) -> dict[str, str]:
        """Map job name -> job id for jobs that are running or restarting."""
        live = {"RUNNING", "RESTARTING", "CREATED", "INITIALIZING", "RECONCILING"}
        return {j["name"]: j["jid"] for j in self.list_jobs(prefix) if j.get("state") in live}

    def cancel_job(self, job_id: str) -> None:
        self._call("PATCH", f"{self.rest}/jobs/{job_id}", params={"mode": "cancel"})


def _head(statement: str, n: int = 160) -> str:
    one = " ".join(statement.split())
    return one if len(one) <= n else one[:n] + "..."
