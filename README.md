# Streamhouse Retail Fulfilment Demo (Northwind Outfitters)

A runnable demonstration of the [Streamhouse](https://github.com/confluentinc/quickstart-streamhouse) pattern
on a retail order-fulfilment scenario. Orders, stock levels and shipment events flow through **Apache Kafka**,
are turned into four *data products* by **Apache Flink**, are served as **Lightning Tables** for millisecond
point lookups, and land as **Apache Iceberg** tables through **Tableflow** for history and analytics.

The business question: *which orders will miss their delivery promise, why, and what happened over the last
week?* The generator plants a story you can watch unfold: a flash sale drains stock, a carrier starts delaying
shipments, and a restock arrives.

| Streamhouse piece | Where it is in this project |
|---|---|
| **Kafka topics** | 3 raw topics (`orders`, `inventory_levels`, `shipment_events`) and 4 data-product topics, defined once in [`topics.py`](streamhouse_retail/topics.py) |
| **Flink jobs** | [`flink/sql/`](flink/sql): `order_state`, `sku_stock_health`, `sla_breach_alerts`, `fulfilment_kpis` (temporal join, aggregation, first-row dedup, tumbling window) |
| **Lightning Tables** (focus) | [`streamhouse_retail/lightning/`](streamhouse_retail/lightning): API, store, read-only query guard, explorer, client; first page of the dashboard |
| **Tableflow** | [`tableflow.py`](streamhouse_retail/tableflow.py) + [`config/tableflow.yaml`](config/tableflow.yaml): Kafka topic to Iceberg table, a snapshot per checkpoint |
| **Apache Iceberg** | REST catalog + S3-compatible storage; [`analytics.py`](streamhouse_retail/analytics.py) reports, time travel, schema evolution |
| **Database** | SQLite by default, PostgreSQL with a compose profile ([`db/`](db)) |

## What is real and what is emulated

This matters, so read it before judging the demo.

* **Local profile (default).** Kafka (KRaft), Flink, the Iceberg REST catalog and S3 storage are the real
  open-source products running in Podman. **Lightning Tables and Tableflow are emulations**: Lightning Tables
  and Tableflow are Confluent Cloud services, so the local stack imitates their behaviour (a Kafka consumer
  keeps a SQLite/PostgreSQL table per topic; a Flink job per topic writes Iceberg). It teaches the concepts and
  the data flow; it does not reproduce the managed service's performance or guarantees.
* **Cloud profile (optional).** [`terraform/confluent-cloud/`](terraform/confluent-cloud) and
  [`flink/sql/cloud/`](flink/sql/cloud) target the managed services. It is covered by static tests only and
  has **never been applied against a real account**.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        GEN[datagen.py<br/>orders, stock, shipments]
        DB[(SQLite / PostgreSQL<br/>reference data)]
    end
    DB --> GEN
    GEN --> RAW

    subgraph Kafka
        RAW[orders<br/>inventory_levels<br/>shipment_events]
        DP[order_state<br/>sku_stock_health<br/>sla_breach_alerts<br/>fulfilment_kpis]
    end

    RAW --> FLINK{{Apache Flink<br/>4 SQL jobs}}
    FLINK --> DP

    DP --> LT[Lightning Tables<br/>latest row per key]
    LT --> API[Lightning API :8090<br/>read-only SQL]
    API --> DASH[Streamlit dashboard :8501]
    API --> EXP[Explorer CLI<br/>topic vs table]

    RAW --> TF{{Tableflow<br/>Flink job per topic}}
    DP --> TF
    TF --> ICE[(Apache Iceberg<br/>REST catalog + S3)]
    ICE --> ANA[analytics.py<br/>report, time travel,<br/>schema evolution]
    ICE --> DASH
```

## Workflow

```mermaid
sequenceDiagram
    participant G as datagen
    participant K as Kafka
    participant F as Flink
    participant L as Lightning Table
    participant T as Tableflow
    participant I as Iceberg
    participant U as Dashboard / CLI
    G->>K: order, stock and shipment events
    K->>F: raw topics
    F->>K: order_state, alerts, KPIs, stock health
    K->>L: consumer upserts the newest version per key
    U->>L: SELECT ... WHERE order_id = '...' (milliseconds)
    K->>T: every topic
    T->>I: Iceberg snapshot per checkpoint
    U->>I: historical report, time travel
```

More detail: [`Docs/Architecture.md`](Docs/Architecture.md).

## Application Flow Diagram

![Animated technical flow: Kafka, Flink, Lightning Tables, Tableflow and Iceberg](Docs/streamhouse-application-flow.gif)

*Figure: the technical flow in eight steps (500 ms per frame). Events enter Kafka, Flink turns them into data products, Lightning Tables serve the latest state and Tableflow writes the history to Iceberg. Regenerate it with `.venv/bin/python -m streamhouse_retail.flow_gif`; the GIF is also available as [`Docs/streamhouse-application-flow.gif`](Docs/streamhouse-application-flow.gif).*

## Quick start

Requirements: macOS or Linux, [Podman](https://podman.io) (7 CPUs and 6 GiB for the VM), Python 3.11+ and
[uv](https://docs.astral.sh/uv/). Full steps and troubleshooting: [`Docs/Quickstart.md`](Docs/Quickstart.md).

```bash
cp .env.example .env                       # then replace every CHANGE_ME
bash .bob/skills/python-env/scripts/setup_env.sh .      # creates .venv with uv
scripts/start.sh                           # containers, topics, Flink jobs, Tableflow, Lightning, dashboard, generator
```

`start.sh` prints the URLs: dashboard <http://localhost:8501>, Lightning API <http://127.0.0.1:8090>,
Flink UI <http://127.0.0.1:8081>. It is idempotent: run it again after a restart. Stop with `scripts/stop.sh`
(`--all` also cancels the Flink jobs and stops the containers).

## Try it

```bash
# 1. Lightning Tables: a point lookup, and the Kafka messages behind it
.venv/bin/python -m streamhouse_retail.lightning.explorer                    # every table: topic, key, rows
.venv/bin/python -m streamhouse_retail.lightning.explorer order_state <order_id>
.venv/bin/python -m streamhouse_retail.lightning.cli query \
  "SELECT order_id, sla_risk, risk_reason FROM order_state WHERE sla_risk = 'HIGH' LIMIT 5"

# 2. Flink and Tableflow
.venv/bin/python -m streamhouse_retail.flinkjobs status
.venv/bin/python -m streamhouse_retail.tableflow status                      # Iceberg snapshots per table

# 3. Iceberg analytics (writes output/<timestamp>_analytics_report.{json,md})
.venv/bin/python -m streamhouse_retail.analytics report --days 7
.venv/bin/python -m streamhouse_retail.analytics time-travel --table orders
.venv/bin/python -m streamhouse_retail.analytics schema-evolution
```

The dashboard has six pages: **Lightning Tables** (first), At-risk orders, SKU stock health, Alerts feed,
Iceberg history and Component health.

## Lightning Tables

A Lightning Table is a Kafka topic you can query with SQL at point-lookup speed. The topic stays an
append-only log of versions; the table shows the newest version of each key. [`config/lightning.yaml`](config/lightning.yaml)
lists the enabled topics:

| Table | Key | Mode | Question it answers |
|---|---|---|---|
| `order_state` | `order_id` | latest | Where is this order, and is it at risk? |
| `sku_stock_health` | `sku` | latest | Is this SKU about to stock out? |
| `sla_breach_alerts` | `order_id`, `sla_risk` | latest | Which orders were flagged, and when? |
| `inventory_levels` | `inventory_key` | latest | Stock now, per SKU and warehouse |
| `inventory_history` | `inventory_key`, `as_of` | history | Every stock version (Lightning's raw output) |

The query endpoint is read-only: single `SELECT`, no aggregates or `GROUP BY` (as in the real service), at
most 200 rows, a 5 s timeout and a 2000-character limit.

## Project layout

```
compose.yaml            Kafka, Flink (JobManager, TaskManager, SQL Gateway), SeaweedFS, Iceberg REST, optional PostgreSQL
config/                 Flink, Lightning and Tableflow configuration
db/                     SQLite and PostgreSQL schemas (reference data)
flink/                  Containerfile and SQL jobs (flink/sql/cloud for Confluent Cloud)
streamhouse_retail/     Python package: datagen, flinkjobs, lightning/, tableflow, analytics, dashboard/
terraform/confluent-cloud/   optional cloud profile
scripts/                start.sh, stop.sh, cleanup.sh, cleanup-images.sh, smoke_test.sh, cloud_env.sh
tests/                  pytest suite (no containers needed)
Docs/                   Quickstart, Architecture and the illustrated HTML guides
```

## Testing

```bash
.venv/bin/python -m pytest -q                    # unit tests, no containers needed
scripts/smoke_test.sh                            # optional: checks the running stack end to end
```

## Cloud profile

Set `STREAMHOUSE_PROFILE=cloud` after deploying [`terraform/confluent-cloud`](terraform/confluent-cloud/README.md)
(Kafka, Flink materialized tables, Lightning Tables, Tableflow, Avro with Schema Registry). It bills by the hour;
the README there covers cost and `terraform destroy`.

## Data and cleanup

* Data lives in the containers' writable layers: `podman compose stop` (what `scripts/stop.sh --all` runs)
  keeps it, `podman compose down` **resets the demo** (Kafka topics and Iceberg tables are gone).
  `scripts/stop.sh` without `--all` only stops the host processes.
* `scripts/cleanup.sh` removes `.venv`, `node_modules` and `__pycache__` (`--dry-run` first).
  `scripts/cleanup-images.sh` removes the pulled container images.
* If the Podman VM crashes, containers come back as `Exited`: run `scripts/start.sh` again. Flink job state is
  not kept, so the script resubmits the jobs.

## License

Licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0). This project follows the
structure and ideas of [confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse)
(Copyright Confluent, Inc., Apache-2.0); the Terraform and the cloud Flink SQL are adapted from it. The
container images keep their own licenses (Apache Kafka, Apache Flink and Apache Iceberg: Apache-2.0;
SeaweedFS: Apache-2.0; PostgreSQL: PostgreSQL License).
