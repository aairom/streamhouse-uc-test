# Quickstart

Get the Northwind Outfitters Streamhouse demo running on your machine in about ten minutes (the first start
builds the Flink image and pulls the other images).

## 1. Prerequisites

| Tool | Notes |
|---|---|
| Podman 5+ with `podman compose` | The VM needs **7 CPUs and 6 GiB** (`podman machine set --cpus 7 --memory 6144`, machine stopped) |
| Python 3.11+ and [uv](https://docs.astral.sh/uv/) | The Python code uses a project-local `.venv` |
| Free ports | 8501 dashboard, 8090 Lightning API, 8081 Flink UI, 8083 Flink SQL Gateway, 19092 Kafka, 8181 Iceberg REST, 8333 S3, 5432 PostgreSQL (optional). Never 5000 on macOS (AirDrop) |

## 2. Configure

```bash
cp .env.example .env
```

Open `.env` and replace every `CHANGE_ME` (S3 keys, database password). Nothing secret is stored in the
repository; `.env` is git-ignored. The other defaults work as they are.

## 3. Create the Python environment

```bash
bash .bob/skills/python-env/scripts/setup_env.sh .
```

Re-run it whenever `requirements.txt` changes.

## 4. Start everything

```bash
scripts/start.sh
```

It starts the Podman machine if needed (detached, so the VM survives the script), the containers, creates the
Kafka topics, seeds the reference database, backfills one day of orders when Kafka is empty, submits the four
Flink jobs and the four Tableflow jobs, then launches the Lightning API, the dashboard and a live event
generator. Options: `--no-datagen` (no live events), `--infra` (containers only).

When it finishes it prints the URLs:

* Dashboard: <http://localhost:8501> (start on the **Lightning Tables** page)
* Lightning API docs: <http://127.0.0.1:8090/docs>
* Flink UI: <http://localhost:8081>

Wait about two minutes for the first Flink checkpoint and the first Iceberg snapshots.

## 5. Explore

```bash
PY=.venv/bin/python
$PY -m streamhouse_retail.lightning.explorer                       # the enabled Lightning Tables
$PY -m streamhouse_retail.lightning.cli query "SELECT order_id, sla_risk, risk_reason FROM order_state WHERE sla_risk = 'HIGH' LIMIT 5"
$PY -m streamhouse_retail.lightning.explorer order_state <order_id>   # Kafka versions next to the table row
$PY -m streamhouse_retail.flinkjobs status                         # 4 data-product jobs
$PY -m streamhouse_retail.tableflow status                         # Iceberg snapshots
$PY -m streamhouse_retail.analytics report --days 7                # writes output/<timestamp>_analytics_report.md
$PY -m streamhouse_retail.analytics time-travel --table orders
$PY -m streamhouse_retail.analytics schema-evolution
```

The story in the data: a flash sale drains the stock of a few SKUs (`STOCKOUT`, backorders), one carrier starts
delaying shipments (`CARRIER_DELAY`), orders cross their promise (`BREACHED`), then a restock arrives. Watch the
**At-risk orders** and **SKU stock health** pages change as events flow.

## 6. Use PostgreSQL instead of SQLite (optional)

```bash
# in .env: DATABASE_URL=postgresql://streamhouse:<your password>@localhost:5432/streamhouse
set -a; . ./.env; set +a
podman compose --profile postgres up -d
```

The Lightning store and the reference data use `DATABASE_URL`, so restart the Lightning API (`scripts/stop.sh`,
`scripts/start.sh`).

## 7. Test

```bash
.venv/bin/python -m pytest -q          # unit tests, no containers needed
scripts/smoke_test.sh                  # checks the running stack (topics, jobs, Lightning, Iceberg, dashboard)
```

## 8. Stop and clean up

```bash
scripts/stop.sh            # stops the dashboard, Lightning API and generator
scripts/stop.sh --all      # also cancels the Flink jobs and stops the containers
scripts/cleanup.sh --dry-run && scripts/cleanup.sh   # removes .venv, node_modules, __pycache__
scripts/cleanup-images.sh  # removes the pulled container images
```

Data lives in the containers' writable layers: `stop` keeps it, `podman compose down` resets the demo (Kafka and Iceberg data are deleted).

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `podman ps` hangs or fails | The VM is stopped. Run `scripts/start.sh`; it starts the machine detached. Starting it inside another command kills the VM when that command exits |
| Containers show `Exited` after a restart | `scripts/start.sh` restarts them and resubmits the Flink jobs (job state is not persisted) |
| Iceberg reads fail with "Premature end of Content-Length" | SeaweedFS lost volume data after a VM crash. Remove `seaweedfs`, `seaweedfs-init` and `iceberg-rest` (`podman compose rm -sf ...`), start again; this resets the Iceberg tables |
| Flink jobs `RESTARTING` | Check `.venv/bin/python -m streamhouse_retail.flinkjobs status` and the Flink UI; the usual cause is too little VM memory |
| `could not connect to Kafka` from the host | Use `localhost:19092` (external listener); `kafka:9092` only works inside the compose network |
| Dashboard pages say a service is down | See the **Component health** page |

## Cloud profile

Optional and untested without an account: see [`terraform/confluent-cloud/README.md`](../terraform/confluent-cloud/README.md).
