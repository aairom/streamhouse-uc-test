"""Create every topic in the contract (idempotent). Upsert topics are compacted, append topics keep 7 days.

    python -m streamhouse_retail.create_topics [--recreate]
"""

from __future__ import annotations

import argparse
from typing import Any

from confluent_kafka.admin import AdminClient, NewTopic

from streamhouse_retail.config import Settings, load_settings
from streamhouse_retail.errors import StreamhouseError
from streamhouse_retail.logging_utils import get_logger, setup_logging
from streamhouse_retail.topics import TOPICS, TopicSpec

log = get_logger(__name__)
SEVEN_DAYS_MS = str(7 * 24 * 3600 * 1000)


def topic_config(spec: TopicSpec) -> dict[str, str]:
    """Broker-side settings for a topic: compaction for upsert semantics, time retention otherwise."""
    if spec.semantics == "upsert":
        return {"cleanup.policy": "compact", "min.cleanable.dirty.ratio": "0.1", "segment.ms": "60000"}
    return {"cleanup.policy": "delete", "retention.ms": SEVEN_DAYS_MS}


def admin_client(settings: Settings) -> AdminClient:
    return AdminClient({"bootstrap.servers": settings.kafka_bootstrap, "broker.address.family": "v4",
                        **settings.kafka_security})


def _wait(futures: dict[str, Any], what: str, tolerate: tuple[str, ...] = ()) -> list[str]:
    done: list[str] = []
    for name, fut in futures.items():
        try:
            fut.result(timeout=30)
            done.append(name)
        except Exception as exc:  # confluent_kafka raises KafkaException
            if any(code in str(exc) for code in tolerate):
                continue
            raise StreamhouseError(f"{what} failed for {name}: {exc}") from exc
    return done


def ensure_topics(settings: Settings, recreate: bool = False, replication: int = 1) -> list[str]:
    """Create missing topics; with recreate=True delete and re-create them. Returns created names."""
    admin = admin_client(settings)
    try:
        existing = set(admin.list_topics(timeout=15).topics)
    except Exception as exc:
        raise StreamhouseError(f"cannot reach Kafka at {settings.kafka_bootstrap}: {exc}") from exc

    if recreate:
        doomed = [n for n in TOPICS if n in existing]
        if doomed:
            _wait(admin.delete_topics(doomed, operation_timeout=30), "delete", ("UNKNOWN_TOPIC",))
            log.info("deleted topics: %s", doomed)
            existing -= set(doomed)

    wanted = [
        NewTopic(spec.name, num_partitions=spec.partitions, replication_factor=replication,
                 config=topic_config(spec))
        for spec in TOPICS.values() if spec.name not in existing
    ]
    if not wanted:
        log.info("all %d topics already exist", len(TOPICS))
        return []
    created = _wait(admin.create_topics(wanted, operation_timeout=30), "create", ("TOPIC_ALREADY_EXISTS",))
    log.info("created topics: %s", created)
    return created


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Create the Streamhouse retail Kafka topics.")
    parser.add_argument("--recreate", action="store_true", help="delete and re-create the topics (drops data)")
    args = parser.parse_args(argv)
    setup_logging()
    settings = load_settings()
    if settings.is_cloud:
        log.info("cloud profile: topics are managed by Terraform (terraform/confluent-cloud); nothing to do")
        return 0
    ensure_topics(settings, recreate=args.recreate)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
