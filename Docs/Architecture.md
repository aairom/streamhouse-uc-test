# Architecture

The demo follows the Streamhouse idea: **one stream of business events in Kafka, shaped once by Flink into data
products, then consumed two ways**: Lightning Tables for "what is true right now" and Iceberg (through
Tableflow) for "what happened over time". One topic contract ([`topics.py`](../streamhouse_retail/topics.py))
drives the Flink DDL, the Lightning tables, the Iceberg tables and the cloud Avro schemas, so the components
cannot drift apart.

## Components

```mermaid
flowchart TD
    subgraph Host["Host (Python, .venv)"]
        GEN[datagen.py]
        SEED[seed.py + db.py]
        FJ[flinkjobs.py<br/>submit SQL through the gateway]
        TFL[tableflow.py<br/>submit Tableflow jobs]
        subgraph LT["lightning/"]
            CONS[consumer.py<br/>Kafka to store]
            STORE[store.py<br/>one table per topic]
            GUARD[guard.py<br/>read-only SQL check]
            API[api.py :8090]
            CLI[cli.py, client.py, explorer.py]
        end
        ANA[analytics.py<br/>PyIceberg + DuckDB]
        DASH[dashboard/ :8501<br/>Streamlit]
    end

    subgraph Podman["Podman (compose.yaml)"]
        KAFKA[(Kafka KRaft<br/>:19092 / kafka:9092)]
        JM[Flink JobManager :8081]
        TM[Flink TaskManager<br/>8 slots]
        SQLGW[Flink SQL Gateway :8083]
        REST[Iceberg REST catalog :8181]
        S3[(SeaweedFS S3 :8333<br/>warehouse + flink-state)]
        PG[(PostgreSQL :5432<br/>optional profile)]
    end

    DBF[(SQLite file<br/>data/streamhouse.db)]

    SEED --> DBF
    SEED -.-> PG
    DBF --> GEN
    GEN -->|JSON| KAFKA
    FJ --> SQLGW --> JM --> TM
    TFL --> SQLGW
    KAFKA <--> TM
    TM -->|checkpoints| S3
    TM -->|Iceberg commits| REST
    REST --> S3
    KAFKA --> CONS --> STORE
    STORE --- DBF
    STORE -.-> PG
    GUARD --> API
    STORE --> API
    API --> CLI
    API --> DASH
    S3 --> ANA
    REST --> ANA
    ANA --> DASH
```

## Data flow

```mermaid
flowchart LR
    O[orders] --> J1
    I[inventory_levels] --> J1
    S[shipment_events] --> J1
    J1{{order_state<br/>temporal join + SLA rule}} --> OS[order_state]
    I --> J2{{sku_stock_health<br/>aggregation}} --> SH[sku_stock_health]
    S --> J3{{sla_breach_alerts<br/>first-row dedup}} --> AL[sla_breach_alerts]
    S --> J4{{fulfilment_kpis<br/>1 h tumbling window}} --> KP[fulfilment_kpis]
    OS & SH & AL --> LT[(Lightning Tables)]
    I --> LT
    O & S & AL & KP --> IC[(Iceberg tables)]
```

| Topic | Kind | Key | Semantics | Lightning | Iceberg |
|---|---|---|---|---|---|
| `orders` | raw | `order_id` | append | | yes |
| `inventory_levels` | raw | `inventory_key` | upsert | yes (`latest` and `history`) | |
| `shipment_events` | raw | `shipment_id` | upsert (append in Iceberg) | | yes |
| `order_state` | data product | `order_id` | upsert | yes | |
| `sku_stock_health` | data product | `sku` | upsert | yes | |
| `sla_breach_alerts` | data product | `order_id` | append | yes | yes |
| `fulfilment_kpis` | data product | `kpi_key` | upsert | | yes |

## Flink jobs

All four jobs run on event time with a 5 s watermark delay. The shared prelude
([`flink/sql/10-views.sql`](../flink/sql/10-views.sql)) defines the SLA risk rule once:

* **`order_state`**: each shipment event is joined to the stock *at the time of the event* (event-time temporal
  join against the versioned inventory table), then classified `OK`, `HIGH` or `BREACHED` with a reason
  (`CARRIER_DELAY`, `STOCK_SHORTAGE`, `PROMISE_PASSED`, `LATE_DELIVERY`).
* **`sku_stock_health`**: sums stock and reservations per SKU (`STOCKOUT`, `LOW`, `HEALTHY`).
* **`sla_breach_alerts`**: one alert the first time an order is `HIGH` and once more when it is `BREACHED`.
* **`fulfilment_kpis`**: hourly KPIs per warehouse.

Flink checkpoints every 15 s into the `flink-state` bucket; each checkpoint also commits an Iceberg snapshot.

## Lightning Tables (local emulation)

```mermaid
sequenceDiagram
    participant K as Kafka topic
    participant C as consumer.py
    participant S as store.py
    participant A as api.py
    participant G as guard.py
    participant U as Client
    K->>C: batch of messages
    C->>S: upsert (newest version wins, stale versions ignored)
    C->>K: commit offsets after the batch is applied
    U->>A: POST /query {sql}
    A->>G: check_query(sql)
    G-->>A: single SELECT, no aggregates, no DDL, one table
    A->>S: execute with row cap and timeout
    S-->>U: rows
```

* **At-least-once and idempotent.** Offsets are committed after the batch is stored; upserts are version-aware,
  so replays never move a row backwards.
* **Modes.** `latest` keeps one row per key; `history` keeps every version, like Lightning's raw output.
* **Query guard.** Only a single `SELECT` over enabled tables. Aggregates and `GROUP BY` are rejected because
  the real service does not offer them either; the dashboard counts rows with filters instead.
* **Explorer.** Shows the Kafka messages of one key beside the table row, which is the clearest way to see
  what a Lightning Table is.

## Tableflow and Iceberg (local emulation)

One Flink job per topic in [`config/tableflow.yaml`](../config/tableflow.yaml) writes the topic to an Iceberg
table (REST catalog, S3 storage). Every successful checkpoint is a snapshot, which gives time travel. All four
tables use `append` mode because PyIceberg cannot read Iceberg v2 equality deletes; readers keep the newest row
per key (`QUALIFY row_number() ... ORDER BY window_end DESC`). The upsert DDL path still exists in
`tableflow.py` and is covered by tests. `analytics.py` offers a report, time travel and schema evolution.

## Profiles

| | `local` (default) | `cloud` |
|---|---|---|
| Kafka | KRaft broker in Podman | Confluent Cloud, SASL_SSL |
| Flink | Flink 1.20 + SQL Gateway | Confluent Cloud Flink, `flink/sql/cloud/` |
| Value format | JSON | Avro + Schema Registry (`avro_publisher.py`) |
| Lightning Tables | Emulation | Managed service |
| Tableflow, Iceberg | Emulation, Iceberg REST + SeaweedFS | Managed Tableflow |
| Provisioning | `compose.yaml` | `terraform/confluent-cloud/` |

The cloud profile has never been applied to a real account; static tests (`tests/test_cloud_sql.py`) check
that its SQL matches the topic contract and the local risk rule.

## Technology stack

Versions are the ones pinned in `compose.yaml`, `flink/Containerfile`, `requirements*.txt` and
`terraform/confluent-cloud/versions.tf`; Python package versions in the "Installed" column are the ones installed in the
project's `.venv` when this page was written. "Local" means the Podman stack of the default profile, "cloud"
means the optional Confluent Cloud profile (never applied to a real account).

### Runtimes and languages

| Technology | Version | Where | Role |
|---|---|---|---|
| Python | 3.11+ (3.13 in the `.venv`) | host | Generator, Lightning service, dashboard, analytics, tests |
| Java (OpenJDK) | 17 | Flink image (`flink:1.20.1-java17`) | Runs Flink; the `env.java.opts` in `config/flink-config.yaml` carry the Java 17 module flags |
| Flink SQL | 1.20 dialect (local), Confluent dialect (cloud) | `flink/sql/`, `flink/sql/cloud/` | All stream-processing logic (no Java or Python job code) |
| SQL (SQLite, PostgreSQL dialects) | n/a | `db/` | Reference-data schemas and the Lightning store |
| Bash | n/a | `scripts/` | Lifecycle scripts, smoke test, audits |
| HCL (Terraform) | `>= 1.0` | `terraform/confluent-cloud/` | Cloud provisioning |
| Mermaid, HTML, CSS | n/a | `Docs/`, `README.md` | Diagrams and the static illustrated guides (no scripts, no external assets) |

### Messaging, data platforms and storage

| Technology | Version | Where | Role |
|---|---|---|---|
| Apache Kafka | 3.9.0 (`apache/kafka`), KRaft, one node | local | Event backbone. `AUTO_CREATE_TOPICS=false`, 24 h retention, external listener `127.0.0.1:19092` |
| Confluent Cloud Kafka and Schema Registry | managed | cloud | Same topics with Avro schemas, SASL_SSL |
| Apache Iceberg | 1.10.1 | local and cloud | ACID table format for the lakehouse (REST catalog, v2 tables) |
| Iceberg REST catalog | `apache/iceberg-rest-fixture` 1.10.1, `S3FileIO` | local, `:8181` | Catalog for the warehouse `s3://warehouse/` |
| SeaweedFS | 4.03 (`chrislusf/seaweedfs`), S3 gateway | local, `:8333` | Object store. Buckets `warehouse` and `flink-state` are created by the one-shot `seaweedfs-init` |
| SQLite | bundled with Python | host, `data/streamhouse.db` | Default database for reference data and the Lightning store |
| PostgreSQL | 16 (`postgres:16-alpine`) | local, compose profile `postgres`, `:5432` | Production-grade alternative to SQLite |
| Apache Parquet | `write.format.default=parquet`, Iceberg format-version 2 | S3 | Data files of the Iceberg tables, written by the Flink jobs and read through PyIceberg and PyArrow |
| Confluent Lightning Tables, Tableflow | managed | cloud | Managed versions of the two services below |
| Lightning Tables emulation | `streamhouse_retail/lightning/` | host, `:8090` | Kafka consumer into SQLite or PostgreSQL, queried through a read-only API. **Emulation, not the Confluent service** |
| Tableflow emulation | `streamhouse_retail/tableflow.py` | Flink jobs | One Flink job per topic, Kafka to Iceberg. **Emulation, not the Confluent service** |

### Stream processing

| Technology | Version | Where | Role |
|---|---|---|---|
| Apache Flink | 1.20.1 | local, custom image `localhost/streamhouse-flink:1.20.1` | JobManager `:8081`, TaskManager (8 slots, 1536 MB), SQL Gateway `:8083` |
| Flink SQL Gateway | 1.20.1 (jar copied from `opt/` to `lib/`) | local | REST entry point used by `flinkjobs.py` and `tableflow.py` to submit SQL |
| `flink-sql-connector-kafka` | 3.4.0-1.20 | image | Kafka source and sink |
| `iceberg-flink-runtime-1.20` | 1.10.1 | image | Iceberg sink and catalog |
| `iceberg-aws-bundle` | 1.10.1 | image | S3 access for Iceberg |
| `flink-shaded-hadoop-2-uber` | 2.8.3-10.0 | image | Hadoop classes needed by the Iceberg connector |
| `flink-s3-fs-hadoop` | 1.20.1 (built-in plugin) | image | S3 checkpoints and savepoints in `flink-state` |
| Confluent Cloud Flink | managed | cloud | Runs `flink/sql/cloud/` (including `CREATE OR ALTER MATERIALIZED TABLE`) |

Flink settings (`config/flink-config.yaml`): event time with a 5 s watermark delay, exactly-once checkpoints every
15 s, `hashmap` state backend, exponential-delay restart strategy, state TTL 24 h. The four jobs use an
event-time temporal join, an aggregation, first-row deduplication and a one-hour tumbling window.

### Python libraries

| Library | Constraint in `requirements*.txt` | Installed | Used for |
|---|---|---|---|
| `confluent-kafka` | `>=2.6,<3` | 2.16.2 | Producer (`datagen.py`), consumer (`lightning/consumer.py`, `explorer.py`), `AdminClient` (`create_topics.py`, dashboard health) |
| `fastapi` | `>=0.115,<1` | 0.168.0 | Lightning API (`GET /health`, `GET /tables`, `POST /query`) |
| `uvicorn` | `>=0.32,<1` | 0.56.0 | ASGI server of the Lightning API |
| `pydantic` | `>=2.9,<3` | 2.14.4 | Request and response models |
| `streamlit` | `>=1.40,<2` | 1.68.0 | Six-page dashboard on `:8501` |
| `pandas` | `>=2.2,<4` | 3.1.2 | Tables and charts in the dashboard |
| `pyiceberg[pyarrow]` | `>=0.9,<1` | 0.12.0 | Iceberg catalog access, time travel, schema evolution (`analytics.py`, `tableflow.py`) |
| `duckdb` | `>=1.1,<2` | 1.5.6 | Analytical SQL over the Iceberg data (`analytics.py`) |
| `psycopg[binary]` | `>=3.2,<4` | 3.3.10 | PostgreSQL driver (`db.py`), loaded only when PostgreSQL is selected |
| `requests` | `>=2.32,<3` | 2.34.2 | Clients for the Lightning API, the Flink REST API and the SQL Gateway |
| `pillow` | `>=10,<14` | 13.0.0 | Draws the animated application-flow GIF (`flow_gif.py`) |
| `python-dotenv` | `>=1.0,<2` | 1.2.4 | Loads `.env` (`config.py`) |
| `pyyaml` | `>=6.0,<7` | 6.0.4 | Reads `config/lightning.yaml` and `config/tableflow.yaml` |
| `confluent-kafka[avro,schemaregistry]`, `fastavro` | `>=2.6,<3`, `>=1.9,<2` | cloud profile only (`requirements-cloud.txt`) | Avro serialisation with Schema Registry (`avro_publisher.py`) |
| `pytest`, `httpx` | `>=8.3`, `>=0.27,<1` | 9.2.0, 0.29.0 | Tests (`requirements-dev.txt`); `httpx` powers the FastAPI test client |

### Build, deployment and infrastructure

| Technology | Version | Role |
|---|---|---|
| Podman and Podman Compose | Podman 6.x, VM with 7 CPUs and 6 GiB | Runs the local stack. `compose.yaml` also works with Docker Compose |
| Containerfile (`flink/Containerfile`) | multi-stage, valid as a Dockerfile | Stage 1 (`alpine:3.20`) downloads the connector jars and verifies their SHA-1 from Maven Central; stage 2 is `flink:1.20.1-java17` without any build tool |
| `uv` | 0.x | Creates `.venv` and installs `requirements*.txt` |
| Terraform | `>= 1.0` | Cloud profile. Providers `confluentinc/confluent ~> 2.73` and `hashicorp/random ~> 3.1` |
| Confluent resources (Terraform) | n/a | Environment, Kafka cluster, Flink compute pool, Flink statements, service accounts, role bindings, API keys, Tableflow topic |
| Bash scripts | n/a | `start.sh` (detached launch, prints the URLs), `stop.sh`, `cleanup.sh`, `cleanup-images.sh`, `smoke_test.sh`, `cloud_env.sh`, `github-push.sh` |
| Git | n/a | `.gitignore` keeps secrets, data and generated folders out of the repository |

Container hardening: every service drops all Linux capabilities and sets `no-new-privileges`; ports are published
on `127.0.0.1` only. Data lives in the containers' writable layers, so `compose stop` keeps it and
`compose down` resets the demo.

### Testing and quality

| Tool | Scope |
|---|---|
| `pytest` | 259 unit tests in `tests/`; no containers needed. They include static checks of the cloud SQL against the topic contract |
| `scripts/smoke_test.sh` | Opt-in integration test of a running stack (7 checks: Kafka topics, Flink jobs, Lightning rows, Iceberg snapshots, dashboard) |
| `.bob/skills/test-gate`, `project-audit`, `secure-config` | Project gates: run the tests, audit the project rules, scan for hard-coded secrets |

### Monitoring and observability

There is no Prometheus, Grafana or tracing stack; the demo relies on these built-in signals:

| Signal | Where |
|---|---|
| Container health checks | Every service in `compose.yaml` |
| Flink web UI (jobs, checkpoints, back pressure) | `http://localhost:8081` |
| Dashboard "Component health" page | Streamlit, built on `dashboard/data.py` |
| Lightning API health | `GET /health` on `:8090` |
| Application logs | `logging_utils.py` (one format, levels from `LOG_LEVEL`); host processes write to `.run/*.log`, containers to the Podman log |
| Smoke test | `scripts/smoke_test.sh` |

### Other architectural components

| Component | Role |
|---|---|
| Topic contract (`topics.py`) | Single source for the Flink DDL, Lightning tables, Iceberg tables and cloud Avro schemas |
| Query guard (`lightning/guard.py`) | Accepts a single `SELECT` over enabled tables, rejects aggregates, DDL and multiple statements |
| Error model (`errors.py`) | `StreamhouseError` hierarchy |
| Configuration (`config.py`) | Reads and validates `.env`; `.env.example` lists every variable |
| Data generator (`datagen.py`) and seed (`seed.py`) | Deterministic reference data and a stream of order, stock and shipment events |
| Illustrated guides | Three static HTML documents, see [See also](#see-also) |

## See also

* [`streamhouse-overview.html`](streamhouse-overview.html): business overview for non-technical readers.
* [`streamhouse-user-walkthrough.html`](streamhouse-user-walkthrough.html): user guide with three user stories and a ten-step walkthrough.
* [`streamhouse-demo.html`](streamhouse-demo.html): technical overview with the live screens.
* [`Quickstart.md`](Quickstart.md): setup, run and troubleshooting.

## Configuration and security

* All settings come from `.env` (see `.env.example`); nothing is hard-coded. `config.py` validates them.
* Every container drops all capabilities, forbids privilege escalation and publishes ports on `127.0.0.1` only.
* The Lightning API is read-only and bound to loopback.
* Errors derive from `StreamhouseError` (`errors.py`); logging is set up once in `logging_utils.py`.

## Design decisions

| Decision | Reason |
|---|---|
| Python only | One language for generator, services, dashboard and tests |
| SQLite default, PostgreSQL profile | No setup for a laptop demo, production-grade option one flag away |
| Flink SQL files instead of Java | The SQL is the logic; the same rule exists in the cloud dialect |
| One topic contract | Prevents drift between Kafka, Flink, Lightning, Iceberg and Avro |
| Emulating Lightning and Tableflow locally | They are managed services; the emulation keeps the demo free and offline |
