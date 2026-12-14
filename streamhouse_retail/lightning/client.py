"""Query client shared by the dashboard and the CLI.

Local profile: the Lightning API from this project. Cloud profile: Confluent's Lightning Query endpoint,
which needs Basic auth and the environment and cluster ids. Both return the same shape from `query()`.
Because Lightning returns every version of an upserted row, `latest_per_key()` keeps the newest per key.
"""

from __future__ import annotations

from typing import Any

import requests

from streamhouse_retail.config import Settings
from streamhouse_retail.errors import QueryRejected, StreamhouseError


class LightningClient:
    def __init__(self, settings: Settings, timeout: float = 10.0, http: Any = None) -> None:
        self.settings = settings
        self.timeout = timeout
        self.http = http or requests.Session()
        if settings.is_cloud:
            if not (settings.lightning_api_key and settings.cloud_env_id and settings.cloud_cluster_id):
                raise StreamhouseError("cloud profile needs CONFLUENT_RTCE_API_KEY/SECRET, "
                                       "CONFLUENT_ENV_ID and CONFLUENT_CLUSTER_ID")
            self.url = f"https://sql.{settings.cloud_region}.{settings.cloud_provider}.confluent.cloud/query/v1alpha1"
        else:
            self.url = f"{settings.lightning_url.rstrip('/')}/query"

    def query(self, sql: str) -> list[dict[str, Any]]:
        """Run a SELECT and return rows as dicts. Raises QueryRejected for a refused query."""
        if self.settings.is_cloud:
            body = {"catalog_name": self.settings.cloud_env_id, "database_name": self.settings.cloud_cluster_id,
                    "query": sql}
            auth: Any = (self.settings.lightning_api_key, self.settings.lightning_api_secret)
        else:
            body, auth = {"query": sql}, None
        try:
            resp = self.http.post(self.url, json=body, auth=auth, timeout=self.timeout)
        except requests.RequestException as exc:
            raise StreamhouseError(f"Lightning is not reachable at {self.url}: {exc.__class__.__name__}") from exc
        if resp.status_code == 400:
            raise QueryRejected(_detail(resp))
        if resp.status_code >= 400:
            raise StreamhouseError(f"Lightning returned HTTP {resp.status_code}: {_detail(resp)}")
        result = resp.json().get("result", {})
        names = [c["name"] for c in result.get("schema", {}).get("columns", [])]
        return [dict(zip(names, row)) for row in result.get("data", [])]

    def tables(self) -> list[dict[str, Any]]:
        if self.settings.is_cloud:
            return []
        resp = self.http.get(f"{self.settings.lightning_url.rstrip('/')}/tables", timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def health(self) -> dict[str, Any]:
        if self.settings.is_cloud:
            return {"status": "cloud"}
        resp = self.http.get(f"{self.settings.lightning_url.rstrip('/')}/health", timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()


def _detail(resp: Any) -> str:
    try:
        body = resp.json()
        return str(body.get("detail") or body.get("message") or body)
    except ValueError:
        return resp.text[:200]


def latest_per_key(rows: list[dict[str, Any]], key: str, version: str) -> list[dict[str, Any]]:
    """Collapse versions: keep the row with the greatest `version` per `key` (Lightning returns all)."""
    best: dict[Any, dict[str, Any]] = {}
    for row in rows:
        k = row[key]
        if k not in best or (row[version] or "") >= (best[k][version] or ""):
            best[k] = row
    return list(best.values())
