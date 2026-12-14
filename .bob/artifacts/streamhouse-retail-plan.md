# Streamhouse Retail Fulfilment Demo - Implementation Plan

## Top-Level Overview

**Goal.** Build a runnable, local-first Streamhouse demo for an online retailer ("Northwind Outfitters", synthetic data). The demo keeps the current state of orders, inventory and shipments always fresh. It computes SLA-breach risk in real time and serves it to a dashboard, while also landing history in an Apache Iceberg lakehouse for analytics.

**Reference.** The upstream project [confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) (Apache-2.0) frames a Streamhouse as: *Kafka topics -> Flink materialized tables -> Lightning Tables (low-latency current-state queries) -> Tableflow (topics as Iceberg tables)*. We reuse its pattern as seen in `docs/flight-disruptions/workshop.md` and `data-model.md`:
- raw topics, plus Flink-computed "data products" that are upsert and keyed;
- Lightning returns every version of a row, so readers take the newest per key by `as_of`;
- a 200-row query cap;
- an append-only staging table for streaming consumers;
- a "work backwards from business questions" data model;
- Tableflow lands the data products in Iceberg for Athena-style history queries.

Upstream only touches Tableflow lightly (`data-model.md` lists Iceberg tables via Tableflow plus Athena queries, and `docs/superpowers/specs/2026-11-26-tableflow-root-design.md` covers a separate Terraform root). Its exact configuration was not reviewed, so the cloud profile's Tableflow behaviour must be checked against `terraform/tableflow` and the Confluent docs during implementation.

**Decisions confirmed with the user.**
| Topic | Decision |
|---|---|
| Runtime model | Hybrid: a local-first stack by default, plus an optional Confluent Cloud profile (Terraform, Flink SQL, enablement scripts). One `.env` flag (`STREAMHOUSE_PROFILE=local\|cloud`) selects the profile. The generator and dashboard are shared. |
| Use case | New original use case: real-time order fulfilment and inventory (orders, inventory, shipments, SLA breach risk). |
| Languages | Python only (generator, Flink SQL submission via the SQL Gateway REST API, Lightning service, Tableflow service, Streamlit dashboard). |
| Database | SQLite by default; PostgreSQL via a compose profile. |

**Honesty boundary (must appear in README).** Lightning Tables and Tableflow are Confluent Cloud managed features. Locally they are *faithful emulations*:
- Local Lightning = a Python service that materializes topics into SQLite/Postgres and exposes a read-only query API with the same semantics.
- Local Tableflow = a config-driven service that submits Flink SQL jobs (Kafka -> Iceberg) via the SQL Gateway.

Kafka, Flink and Iceberg are the real open-source components. The cloud profile uses the real managed features. It cannot be verified without a Confluent account, so it is documented as untested.

### Business questions (data model works backwards from these)
1. Which open orders are at risk of missing their ship-by or delivery promise right now, and why (stock shortage, carrier delay)? (live - Lightning)
2. Which SKUs have more open demand than available stock? (live - Lightning)
3. SLA breach rate and average order-to-ship time over the last 7 days. (history - Iceberg)
4. Which SKUs and warehouses caused the most breaches? (history - Iceberg)

### Data model (Kafka topics)
| Topic | Kind | Key | Notes |
|---|---|---|---|
| `orders` | raw, append | `order_id` | sku, qty, channel, order_ts, promised_ship_by, promised_delivery_by |
| `inventory_levels` | raw, upsert | `sku\|warehouse` | on_hand, reserved, as_of |
| `shipment_events` | raw, append | `shipment_id` | order_id, status (LABEL_CREATED, SHIPPED, IN_TRANSIT, DELAYED, DELIVERED), carrier, estimated_delivery, event_ts |
| `order_state` | Flink data product, upsert | `order_id` | fulfilment_status, stock_available, estimated_delivery, `sla_risk` (OK, HIGH, BREACHED), `risk_reason` |
| `sku_stock_health` | Flink data product, upsert | `sku` | open_demand, available_stock, shortage_flag |
| `sla_breach_alerts` | Flink, append | `order_id` | first time an order turned HIGH/BREACHED (also the staging stream for consumers) |
| `fulfilment_kpis` | Flink, windowed | `window_start` + `warehouse` | 1-minute tumbling: orders, shipped, breached, avg order-to-ship seconds |

Reference data (products, warehouses, carriers, customers) lives in the database (SQLite/Postgres) and seeds the generator. This demonstrates the database schema and initialization requirement.

### Architecture (local profile)
```mermaid
flowchart LR
    DB[(SQLite or Postgres reference data)] --> GEN[Python data generator]
    GEN --> K[(Kafka KRaft topics)]
    K --> FL[Flink jobs via SQL Gateway]
    FL --> K
    K --> LT[Lightning service]
    LT --> STORE[(SQLite or Postgres serving store)]
    STORE --> API[Lightning query API]
    API --> DASH[Streamlit dashboard]
    K --> TF[Tableflow service]
    TF --> FL
    FL --> ICE[(Iceberg tables on MinIO via REST catalog)]
    ICE --> AN[PyIceberg DuckDB analytics]
    AN --> DASH
```

The cloud profile swaps Kafka, Flink and Iceberg for Confluent Cloud (Kafka, Flink materialized tables, Lightning Tables, Tableflow). It keeps the same generator and dashboard, with the dashboard's query client pointed at the Lightning REST endpoint.

---

## Sub-Tasks

Each sub-task is independently implementable and reviewable. Do them in order. Update `Status` after completion and add hand-off notes under *Relevant Context* for the next sub-task.

### 1. Project scaffold and governance
- **Intent.** Establish the layout and the project rules (AGENTS.md precedence) before code exists.
- **Expected Outcomes.** Empty-but-valid project: Python env builds, `.gitignore` correct, config pattern in place, docs skeleton present.
- **Todo List.**
  1. Create the layout: package `streamhouse_retail/` at the project root, plus `config/`, `db/`, `flink/`, `terraform/`, `scripts/`, `tests/`, `Docs/`, `input/` and `output/` (each with `.gitkeep`).
  2. Run skill `git-hygiene` to create `.gitignore`.
  3. Create `requirements.txt` and `requirements-dev.txt`, then run skill `python-env` (uv, `.venv`).
     - Candidate libraries: `confluent-kafka`, `requests`, `fastapi`, `uvicorn`, `streamlit`, `pyiceberg`, `duckdb`, `psycopg`, `pydantic-settings`, `pytest`.
     - Pin versions only after checking Flink, Iceberg and Kafka connector compatibility in sub-task 3.
  4. Create `.env.example` listing every variable (profile, bootstrap servers, DB URL, ports, Flink gateway URL, catalog URL, MinIO credentials placeholders). Read config via one `config.py` and never hard-code URLs (skill `secure-config`).
  5. Create a shared logging setup (`logging_utils.py`) and a base exception set.
  6. Run skill `project-docs` for the README, `Docs/Quickstart.md` and `Docs/Architecture.md` skeletons. Record the Apache-2.0 license and the upstream attribution.
  7. Run skill `project-lifecycle-scripts` for `scripts/start.sh`, `stop.sh`, `cleanup.sh` and `cleanup-images.sh`. Wire the real commands in later sub-tasks.
- **Relevant Context.**
  - `AGENTS.md` and `.bob/rules/*`.
  - Skills in `.bob/skills/`.
  - Avoid port 5000 (macOS AirDrop). Planned ports: Streamlit 8501, Lightning API 8090, Flink UI 8081, SQL Gateway 8083, Kafka external 19092, MinIO 9000/9001, Iceberg REST 8181.
  - Platform is macOS arm64 with Podman; check that the images have arm64 variants.
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

### 2. Domain model, database schema and seed data
- **Intent.** Define the reference data and the shared event schemas once, so every component agrees.
- **Expected Outcomes.** Database initializes on SQLite or Postgres from scripts. Typed event models exist and are validated.
- **Todo List.**
  1. Write `db/schema.sqlite.sql` and `db/schema.postgres.sql` for the reference tables (`products`, `warehouses`, `carriers`, `customers`). Add the Lightning serving tables (`lightning_current`, `lightning_history`) in sub-task 6, or define them here as a placeholder.
  2. Write seed scripts (SKUs with a stock profile, 3-4 warehouses, 3 carriers with different delay propensity).
  3. Write `streamhouse_retail/db.py`: an `init_db` entry point that picks the backend from `DATABASE_URL`, is idempotent and has clear error messages.
  4. Define Pydantic models for `orders`, `inventory_levels` and `shipment_events` (serialized as JSON; no schema registry locally, so keep the Flink DDL aligned).
  5. Document the topic contract in `Docs/Architecture.md` (the table above).
- **Relevant Context.** Upstream `docs/flight-disruptions/data-model.md` for the contract style (key column naming, `as_of`).
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

### 3. Infrastructure: compose stack and Flink image
- **Intent.** One-command local infra for the real open-source components.
- **Expected Outcomes.** `scripts/start.sh` brings up Kafka (KRaft), Flink JobManager and TaskManager, the Flink SQL Gateway, MinIO, an Iceberg REST catalog and (optionally) Postgres. All services pass healthchecks.
- **Todo List.**
  1. Write `compose.yaml`, compatible with Podman Compose. Profiles: default, plus `postgres`.
  2. Write `flink/Containerfile` (multi-stage; follow skill `container-images`: pinned tags, non-root, no secrets). It adds the connector jars: Kafka SQL connector, Iceberg Flink runtime, and S3/Hadoop jars for MinIO.
  3. Write `config/flink-conf.yaml` and enable checkpointing (needed for Iceberg commits).
  4. Write `scripts/create_topics.py` for idempotent topic creation (partitions, compaction for upsert topics).
  5. Verify version compatibility (Flink, Kafka connector, Iceberg runtime, Iceberg REST image) against the official compatibility documentation and pin the versions in one place (`.env.example` or `versions.env`).
  6. Wire `start.sh` and `stop.sh`: detached start, health wait, print the URLs.
- **Relevant Context.**
  - Iceberg Flink docs (https://iceberg.apache.org/docs/latest/flink/).
  - The Iceberg REST catalog image choice needs verification during implementation.
  - Skill `container-images` provides `lint_containerfile.sh`.
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

### 4. Data generator
- **Intent.** Reproducible, realistic synthetic traffic with a scripted storyline, as upstream does with RA417.
- **Expected Outcomes.** `python -m streamhouse_retail.datagen` publishes reference-driven orders, inventory updates and shipment events to Kafka. It supports `--seed`, `--speed`, `--dry-run`, `--history` and `--reset` (tombstones).
- **Todo List.**
  1. Implement producers with delivery callbacks, retry and structured logging (`confluent-kafka`).
  2. Implement the baseline simulation: order arrival rate, reservation of stock, shipment lifecycle with per-carrier delay behaviour.
  3. Implement a scripted storyline, for example a "flash sale": one SKU's stock drains in a few minutes and a carrier delay wave hits one warehouse. Orders for the SKU flip OK -> HIGH -> BREACHED, so the dashboard shows a visible live event.
  4. Implement `--history N`: backfill N days of finished orders and shipments (for Iceberg analytics) with timestamps in the past.
  5. Write a unit test for determinism (same seed gives same output) and for schema conformance.
- **Relevant Context.** Upstream `scripts/airport_datagen.py` for the CLI conventions only; do not copy code.
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

### 5. Flink SQL jobs and gateway submitter
- **Intent.** Real-time processing logic expressed in Flink SQL, submitted programmatically.
- **Expected Outcomes.** `python -m streamhouse_retail.flinkjobs submit` creates the source/sink tables and starts the continuous jobs. It is idempotent: re-running does not duplicate running jobs.
- **Todo List.**
  1. Write the ordered SQL files in `flink/sql/`:
     - `10-sources.sql`: Kafka source tables with event-time watermarks.
     - `20-order_state.sql`: join orders with the latest shipment event and inventory. Compute `sla_risk` and `risk_reason` (HIGH when the estimated delivery is within a configured margin of the promise or stock is short; BREACHED when the promise has passed).
     - `30-sku_stock_health.sql`: aggregate open demand versus available stock per SKU.
     - `40-sla_breach_alerts.sql`: emit the first transition to HIGH/BREACHED, using the changelog-to-append pattern from upstream (`TO_CHANGELOG` is Confluent-specific, so use the open-source Flink equivalent here).
     - `50-fulfilment_kpis.sql`: 1-minute tumbling windows.
     - Sinks are `upsert-kafka` for data products.
  2. Implement `flink_gateway.py`: a SQL Gateway REST client (open session, execute statement, poll the operation, list jobs) with timeouts, retries and clear errors.
  3. Implement a submit/status/cancel CLI that reads the SQL files, templates the connection settings from config and skips statements whose jobs are already running.
  4. Keep the Confluent Cloud variants of these statements in `terraform/` or `flink/sql/cloud/` (sub-task 9). Note the differences instead of forcing one dialect.
- **Relevant Context.** Upstream `workshop.md` Lab 2 and Lab 4 for the materialized-table and changelog patterns. Some functions are Confluent Cloud specific, so expect per-profile SQL.
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

### 6. Lightning service (local emulation)
- **Intent.** Show a Lightning Table: low-latency, query-able current state of any enabled topic.
- **Expected Outcomes.** A service consumes the enabled topics and materializes them into the serving store. A read-only HTTP API answers SQL-like queries against current state with the 200-row cap. Latest-per-key and keep-all-versions modes are both supported, mirroring upstream behaviour.
- **Todo List.**
  1. Write `config/lightning.yaml` listing the enabled topics, key and `as_of` field per topic, and the mode (latest or history).
  2. Implement a consumer loop with idempotent upserts into SQLite/Postgres (batching, backoff, graceful shutdown).
  3. Implement the FastAPI endpoint with a strict read-only guard (SELECT only, single statement, allow-listed tables, row cap, query timeout). This is a security-sensitive input path.
  4. Implement a small client library shared with the dashboard.
  5. Add an `enable`/`status` CLI for the topic list (echoing the "Enable Lightning Table" step in the upstream lab).
  6. Add a SQLite vs Postgres test matrix.
- **Relevant Context.** Upstream `workshop.md` Lab 3. The serving store is the database requirement for "production-grade" use through the `postgres` profile.
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

### 7. Tableflow service (local emulation) and Iceberg analytics
- **Intent.** Show topics becoming ACID Iceberg tables with no hand-written pipelines, and answer the historical business questions.
- **Expected Outcomes.** A config-driven service submits Kafka -> Iceberg Flink jobs for the selected topics. The Iceberg tables are registered in the REST catalog on MinIO. Analytics scripts run the historical queries.
- **Todo List.**
  1. Write `config/tableflow.yaml` (topic -> table, upsert or append, partition spec).
  2. Implement `streamhouse_retail/tableflow` to generate DDL and `INSERT INTO ... SELECT` statements and submit them through the gateway client (reuse sub-task 5). Include a status command showing the table, snapshot count and last commit time.
  3. Write `analytics/queries` (DuckDB or PyIceberg) for business questions 3 and 4. Output results to `output/` with timestamped names (skill `io-folders`).
  4. Include a small demonstration of Iceberg features: schema evolution (add a column) and time travel (query an earlier snapshot).
  5. Add tests for DDL generation. Document eventual-consistency behaviour (commits happen at checkpoint intervals).
- **Relevant Context.** Upstream `data-model.md` (Athena queries over Tableflow tables) as the model for the history questions.
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

### 8. Streamlit dashboard
- **Intent.** A single local UI that shows live state (Lightning) and history (Iceberg).
- **Expected Outcomes.** A dashboard at port 8501 with pages for live operations (at-risk orders, SKU shortages, storyline progress), a Lightning query box (read-only) and historical KPIs.
- **Todo List.**
  1. Implement the dashboard against the Lightning client, using a cached refresh loop.
  2. Add an "At-risk orders" table with `risk_reason`, a "SKU stock health" view and a recent-alerts feed.
  3. Add a historical page reading the Iceberg analytics results.
  4. Show component health (Kafka, Flink jobs, Lightning lag, last Iceberg commit).
  5. Handle service-down states with clear messages instead of tracebacks.
- **Relevant Context.** The UI must run locally with no cloud dependency (`ui.md`). Streamlit is the preferred option.
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

### 9. Confluent Cloud profile (optional)
- **Intent.** Show the real managed Lightning Tables and Tableflow, with the same generator and dashboard.
- **Expected Outcomes.** `terraform/confluent-cloud/` provisions the environment, cluster, topics and Flink compute pool. Cloud-dialect Flink SQL files and an enablement script cover Lightning and Tableflow. Setting `STREAMHOUSE_PROFILE=cloud` changes only connection settings.
- **Todo List.**
  1. Write Terraform with the Confluent provider (environment, Kafka cluster, API keys, topics, Flink compute pool). Do not commit secrets; read them from `TF_VAR_*` and `.env`.
  2. Write cloud-dialect Flink SQL (materialized tables, as in upstream workshop Lab 2) in `flink/sql/cloud/`.
  3. Research how Lightning Tables and Tableflow are enabled programmatically (Terraform resource, CLI or API) in the current Confluent docs. If only the UI is available, document the manual steps like the upstream lab does. Do not invent resources.
  4. Add the profile switch in `config.py`. In cloud mode the generator authenticates with SASL and the dashboard calls the Lightning REST endpoint.
  5. Document cost, clean-up (`terraform destroy`) and the "untested without an account" caveat.
- **Relevant Context.** Upstream `terraform/` folder (not yet reviewed in detail; read `terraform/airline-demo` and `terraform/tableflow` first). The upstream `existing_env.py` and `deploy.py` are references for cloud-side flows.
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

### 10. Tests, documentation and compliance
- **Intent.** Meet the project rules and prove the whole pipeline works end to end.
- **Expected Outcomes.** All unit tests pass via skill `test-gate`. An integration smoke test brings up the stack, runs the storyline and asserts results at each layer. Docs and scripts are complete.
- **Todo List.**
  1. Write unit tests for: config, db init (SQLite and Postgres), models, generator determinism, Flink gateway client (mocked HTTP), Lightning guard (SQL injection cases), Tableflow DDL generation, dashboard data functions.
  2. Write `scripts/smoke_test.sh` (an integration run, opt-in because it needs containers). It asserts messages on the topics, rows in `order_state`, a Lightning query result and an Iceberg snapshot.
  3. Complete the README (diagrams, workflow, setup, run, test, troubleshooting, license, honesty boundary), `Docs/Quickstart.md` and `Docs/Architecture.md`.
  4. Finish `scripts/cleanup.sh` and `cleanup-images.sh`.
  5. Run the skills `test-gate`, `secure-config` (secret scan), `container-images` linter, `git-hygiene --check` and `project-audit`. Fix all findings.
- **Relevant Context.** `.bob/skills/test-gate/scripts/run_tests.sh` must exit 0 before completion.
- **Status.** `[x] done` (see Docs/Architecture.md for the final design)

---

## Risks and open items
- **Version compatibility.** The Flink, Iceberg runtime and Kafka connector versions must match; check the official matrices in sub-task 3.
- **Image availability.** Verify the arm64 images and the chosen Iceberg REST catalog image.
- **Dialect differences.** Open-source Flink SQL differs from Confluent Cloud Flink SQL (for example `TO_CHANGELOG`, `CREATE MATERIALIZED TABLE`, AI functions), so the SQL is kept per profile.
- **Cloud profile.** Not verifiable without a Confluent account; the plan does not claim otherwise.
- **Resource use.** The full stack (Kafka, Flink, MinIO, REST catalog, optional Postgres) is memory heavy; document the minimum resources for Podman.
- **Scope.** The cloud profile (sub-task 9) is the most separable and can be dropped without breaking the local demo.
