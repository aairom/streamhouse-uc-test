"""Lightning command line.

    python -m streamhouse_retail.lightning.cli status            tables and row counts (API must be running)
    python -m streamhouse_retail.lightning.cli query "SELECT ..."  run a read-only query
    python -m streamhouse_retail.lightning.cli enable            local: show the enabled topics;
                                                                  cloud: enable Lightning on the topics (REST)
"""

from __future__ import annotations

import argparse
import json
from typing import Any

import requests

from streamhouse_retail.config import Settings, load_settings
from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.lightning.client import LightningClient
from streamhouse_retail.lightning.store import load_config
from streamhouse_retail.logging_utils import get_logger, setup_logging
from streamhouse_retail.topics import DATA_PRODUCT_TOPICS

log = get_logger(__name__)
RTCE_URL = "https://api.confluent.cloud/rtce/v1/rtce-topics"


def enable_cloud(settings: Settings, http: Any = None) -> list[str]:
    """Enable Lightning on every data-product topic through the Confluent REST API (idempotent)."""
    if not (settings.lightning_api_key and settings.cloud_env_id and settings.cloud_cluster_id):
        raise StreamhouseError("set CONFLUENT_RTCE_API_KEY/SECRET, CONFLUENT_ENV_ID and CONFLUENT_CLUSTER_ID")
    http = http or requests
    auth = (settings.lightning_api_key, settings.lightning_api_secret)
    listing = http.get(RTCE_URL, auth=auth, timeout=30, params={
        "environment": settings.cloud_env_id, "spec.kafka_cluster": settings.cloud_cluster_id})
    if listing.status_code >= 400:
        raise StreamhouseError(f"cannot list Lightning topics: HTTP {listing.status_code}")
    existing = {item.get("spec", {}).get("topic_name") for item in listing.json().get("data", [])}
    enabled = []
    for topic in DATA_PRODUCT_TOPICS:
        if topic in existing:
            log.info("%s: already enabled", topic)
            continue
        body = {"spec": {"cloud": settings.cloud_provider.upper(), "region": settings.cloud_region,
                         "topic_name": topic, "description": f"Streamhouse retail demo: {topic}",
                         "environment": {"id": settings.cloud_env_id},
                         "kafka_cluster": {"id": settings.cloud_cluster_id}}}
        resp = http.post(RTCE_URL, json=body, auth=auth, timeout=30)
        if resp.status_code >= 400:
            raise StreamhouseError(f"enabling Lightning on {topic} failed: HTTP {resp.status_code}")
        enabled.append(topic)
        log.info("%s: enabling (phase PENDING -> ACTIVE)", topic)
    return enabled


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Streamhouse Lightning tools.")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    sub.add_parser("enable")
    q = sub.add_parser("query")
    q.add_argument("sql")
    args = parser.parse_args(argv)
    setup_logging()
    settings = load_settings()
    try:
        if args.command == "enable":
            if settings.is_cloud:
                print("enabled: " + (", ".join(enable_cloud(settings)) or "nothing new"))
            else:
                for t in load_config().tables.values():
                    print(f"{t.name:20} topic={t.topic:18} key={','.join(t.key):24} mode={t.mode}")
            return 0
        client = LightningClient(settings)
        if args.command == "status":
            print(json.dumps(client.health(), indent=2))
        else:
            for row in client.query(args.sql):
                print(json.dumps(row, default=str))
        return 0
    except (StreamhouseError, requests.RequestException) as exc:
        log.error("%s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
