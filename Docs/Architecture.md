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
