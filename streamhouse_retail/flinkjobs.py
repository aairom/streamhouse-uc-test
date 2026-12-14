"""Submit, inspect and cancel the Flink SQL jobs in `flink/sql/`.

    python -m streamhouse_retail.flinkjobs submit [--only NAME] [--sql-dir DIR]
    python -m streamhouse_retail.flinkjobs status
    python -m streamhouse_retail.flinkjobs cancel [--only NAME]

Each `NN-*.sql` file after the `10-views.sql` prelude is one streaming job. Its name comes from
`SET 'pipeline.name' = '...'`. `submit` is idempotent: a job whose name is already running is skipped.
"""

from __future__ import annotations

import argparse
import re
from dataclasses import dataclass
from pathlib import Path

from streamhouse_retail.config import PROJECT_ROOT, Settings, load_settings
from streamhouse_retail.errors import FlinkGatewayError, StreamhouseError
from streamhouse_retail.flink_gateway import JOB_PREFIX, FlinkGatewayClient
from streamhouse_retail.flink_sql import split_statements, standard_tables, substitute
from streamhouse_retail.logging_utils import get_logger, setup_logging

log = get_logger(__name__)
SQL_DIR = PROJECT_ROOT / "flink" / "sql"
PRELUDE = "10-views.sql"
_NAME = re.compile(r"SET\s+'pipeline\.name'\s*=\s*'([^']+)'", re.IGNORECASE)


@dataclass(frozen=True)
class Job:
    name: str
    file: str
    statements: list[str]


def load_jobs(sql_dir: Path = SQL_DIR) -> tuple[list[str], list[Job]]:
    """Return (prelude statements, jobs). Jobs are the numbered SQL files other than the prelude."""
    prelude_path = sql_dir / PRELUDE
    if not prelude_path.exists():
        raise StreamhouseError(f"missing {prelude_path}")
    prelude = split_statements(prelude_path.read_text(encoding="utf-8"))
    jobs: list[Job] = []
    for path in sorted(sql_dir.glob("[0-9][0-9]-*.sql")):
        if path.name == PRELUDE:
            continue
        statements = split_statements(path.read_text(encoding="utf-8"))
        match = next((m for s in statements if (m := _NAME.search(s))), None)
        if not match or not match.group(1).startswith(JOB_PREFIX):
            raise StreamhouseError(f"{path.name} must SET 'pipeline.name' to a name starting with {JOB_PREFIX!r}")
        jobs.append(Job(match.group(1), path.name, statements))
    if not jobs:
        raise StreamhouseError(f"no job files found in {sql_dir}")
    return prelude, jobs


def template_values(settings: Settings) -> dict[str, str]:
    return {
        "KAFKA_BOOTSTRAP": settings.flink_kafka_bootstrap,
        "ICEBERG_CATALOG_URL": settings.iceberg_catalog_url_flink,
        "ICEBERG_WAREHOUSE": settings.iceberg_warehouse,
        "S3_ENDPOINT": settings.s3_endpoint_flink,
        "S3_ACCESS_KEY": settings.s3_access_key,
        "S3_SECRET_KEY": settings.s3_secret_key,
        "S3_REGION": settings.s3_region,
    }


def client_from(settings: Settings) -> FlinkGatewayClient:
    return FlinkGatewayClient(settings.flink_gateway_url, settings.flink_rest_url)


def submit(client: FlinkGatewayClient, settings: Settings, sql_dir: Path = SQL_DIR,
           only: str | None = None) -> dict[str, str]:
    """Start every job that is not already running. Returns {job name: 'started' | 'running'}."""
    prelude, jobs = load_jobs(sql_dir)
    if only:
        jobs = [j for j in jobs if only in (j.name, j.file) or j.name.endswith(only)]
        if not jobs:
            raise StreamhouseError(f"no job matches {only!r}")
    values = template_values(settings)
    ddl = [substitute(s, values) for s in standard_tables()]
    client.wait_ready(60)
    running = client.running_job_names()
    outcome: dict[str, str] = {}
    for job in jobs:
        if job.name in running:
            log.info("%s already running (%s)", job.name, running[job.name])
            outcome[job.name] = "running"
            continue
        log.info("submitting %s from %s", job.name, job.file)
        with client.session(job.name) as session:
            for stmt in [*ddl, *prelude]:
                client.execute(session, stmt)
            for stmt in job.statements:
                client.execute(session, substitute(stmt, values))
        outcome[job.name] = "started"
    return outcome


def status(client: FlinkGatewayClient) -> list[dict[str, str]]:
    return [{"name": j["name"], "state": j["state"], "id": j["jid"]} for j in client.list_jobs()]


def cancel(client: FlinkGatewayClient, only: str | None = None) -> list[str]:
    cancelled = []
    for name, job_id in client.running_job_names().items():
        if only and only not in name:
            continue
        client.cancel_job(job_id)
        cancelled.append(name)
        log.info("cancelled %s", name)
    return cancelled


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Manage the Streamhouse Flink SQL jobs.")
    parser.add_argument("command", choices=["submit", "status", "cancel"])
    parser.add_argument("--only", help="job name (or suffix, or file name) to act on")
    parser.add_argument("--sql-dir", type=Path, default=SQL_DIR)
    args = parser.parse_args(argv)
    setup_logging()
    settings = load_settings()
    if settings.is_cloud:
        log.error("the cloud profile runs Flink statements in Confluent Cloud: see terraform/confluent-cloud")
        return 2
    client = client_from(settings)
    try:
        if args.command == "submit":
            for name, state in submit(client, settings, args.sql_dir, args.only).items():
                print(f"{state:8} {name}")
        elif args.command == "status":
            rows = status(client)
            for row in rows:
                print(f"{row['state']:10} {row['name']}  {row['id']}")
            if not rows:
                print("no streamhouse jobs")
        else:
            names = cancel(client, args.only)
            print("cancelled: " + (", ".join(names) or "nothing"))
    except (FlinkGatewayError, StreamhouseError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
