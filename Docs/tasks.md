# Streamhouse retail demo: task list (ON HOLD)

Paused: 2026-12-14. Resume from **"Resume here"** below.
Full plan: `.bob/artifacts/streamhouse-retail-plan.md`. Its Status lines are still all `[ ] pending` and need updating.

## Goal

A runnable Streamhouse demo ("Northwind Outfitters" retail order fulfilment), based on
https://github.com/confluentinc/quickstart-streamhouse (Apache-2.0). Python only. SQLite by default, PostgreSQL via
a compose profile. It must showcase:

- Kafka topics
- Flink jobs
- Apache Iceberg
- **Lightning Tables** (the centrepiece)
- Tableflow

It also needs config files for every service, DB schema and init scripts, a data generator, a README, error
handling and logging. `STREAMHOUSE_PROFILE=local|cloud` switches between the local stack and the optional
Confluent Cloud profile.

## Standing decisions

- **Lightning Tables in Kafka is the focus. Do not do more security or guard work.** The read-only query guard stays as is.
- Update README, Quickstart and Architecture as features land, not only at the end.
- Keep shell commands short. Long compound commands were cancelled twice.
- Honesty boundary for the README: local Lightning and Tableflow are **emulations**. The cloud profile is untested without a Confluent account.

## Project rules to respect

- Python uses `uv` and `.venv`. After `requirements.txt` changes run `bash .bob/skills/python-env/scripts/setup_env.sh .`.
- No hard-coded secrets, emails, usernames or URLs. Use `.env`, documented in `.env.example`.
- Scripts live in `scripts/` and are executable. Documents live in `Docs/`.
- Outputs go to `output/YYYYmmdd_HHMMSS_<name>`.
- Never use port 5000.
- Every `.py` module needs a `test_<module>.py`, found anywhere outside `.venv`, `output`, `input` and `.bob`. The test-gate checks this by file name.
- Final checks:
  - `bash .bob/skills/test-gate/scripts/run_tests.sh .`
  - `bash .bob/skills/secure-config/scripts/scan_secrets.sh`
  - `bash .bob/skills/git-hygiene/scripts/ensure_gitignore.sh --check`
  - `bash .bob/skills/container-images/scripts/lint_containerfile.sh flink/Containerfile`
  - `bash .bob/skills/project-audit/scripts/audit.sh .`

## Environment notes

- **Podman:** commands need `sandbox: false`. Start the VM with `podman machine start >/dev/null 2>&1;`.
  - Compose: `set -a; . ./.env; set +a; podman compose up -d ...`
  - Sizing: 7 CPUs and 6 GiB.
  - `compose down` wipes all data. `stop` keeps it.
- **Background processes:** launch with `python3 -c "subprocess.Popen(cmd, shell=True, start_new_session=True)"`.
- **Scripts run from `/tmp`:** they need `PYTHONPATH=$PWD`.
- **`write_file` limits:** the SAST scanner blocks `write_file` for Containerfiles and compose files that have findings. Keep the hardening (`cap_drop`, `no-new-privileges`, loopback ports, HEALTHCHECK). Large files must be written in chunks.
- **Kafka clients:** set `"broker.address.family": "v4"` in any new librdkafka client.

| Service | Port (127.0.0.1 only) |
|---|---|
| Streamlit | 8501 |
| Lightning API | 8090 |
| Flink UI | 8081 |
| Flink SQL Gateway | 8083 |
| Kafka external / internal | 19092 / `kafka:9092` |
| Iceberg REST | 8181 |
| SeaweedFS S3 | 8333 |
| Postgres | 5432 |

## State at pause

**Live stack:**
- Podman containers are up: kafka, seaweedfs, iceberg-rest, flink jobmanager, taskmanager and sql-gateway. Postgres is not started.
- All **8 Flink jobs are RUNNING**:
  - the 4 data-product jobs (`streamhouse-order-state`, `-sku-stock-health`, `-sla-breach-alerts`, `-fulfilment-kpis`)
  - the 4 Tableflow jobs (`streamhouse-tableflow-orders`, `-shipment_events`, `-sla_breach_alerts`, `-fulfilment_kpis`)
- The Lightning API process on `127.0.0.1:8090` is still running. It was started before the last guard tweak, so restart it.
- Kafka holds about 5k historical events from `datagen --history 1 --no-live`.

**Tests:** 155 passed (`.venv/bin/python -m pytest -q`).

**Changed externally since I last looked:** `config/flink-config.yaml` and `streamhouse_retail/lightning/guard.py`. Review both before editing them. `numberOfTaskSlots` is 8 and the checkpoint dirs are `s3://flink-state/...`.

**Bug found and fixed in this session:** the JobManager and SQL Gateway containers were running with a stale `config.yaml` (`file:///flink-state/...`). Jobs failed to restore from checkpoints and sat in RESTARTING. After `compose up -d --no-deps --force-recreate flink-jobmanager flink-taskmanager flink-sql-gateway`, `state.checkpoints.dir` is `s3://flink-state/checkpoints`. If any job shows RESTARTING again, check `curl 127.0.0.1:8081/jobs/<id>/exceptions`.

## Done

- [x] 1. Scaffold: `.env`, `.env.example`, `.gitignore`, requirements, config, errors, logging
- [x] 3a. Infrastructure: `compose.yaml`, `flink/Containerfile`, `config/flink-config.yaml`, `config/seaweedfs-entrypoint.sh`, `create_topics`
- [x] 4. Data generator `datagen.py`, with the flash-sale, carrier-delay and restock storyline, plus tests
- [x] 5. Flink SQL jobs, SQL Gateway client, `flinkjobs` CLI and tests (verified live)
- [x] 6a. Lightning service: `guard`, `store`, `consumer`, `api`, `client`, `cli`, tests (verified live)
- [x] 6b-i. Lightning Tables explorer `lightning/explorer.py` and `tests/test_explorer.py` (11 tests). Verified live. For one `order_id` it shows 2 Kafka versions next to 1 Lightning row.
- [x] 7a. `config/tableflow.yaml` and `streamhouse_retail/tableflow.py` (`start`, `status`, `stop`). Verified live: Iceberg snapshots commit.

## Resume here

### Step 1: finish Tableflow and Iceberg (task 7)

- [ ] Write `tests/test_tableflow.py`. The module has none yet, and the test-gate will fail without it. Cover:
  - `load_config` errors: upsert on an append topic, unknown topic, empty config
  - `catalog_ddl`, `table_ddl` (append vs upsert) and `job_statements` ordering and placeholder substitution
  - `start` idempotency, `--only`, and unknown-topic errors, using a fake gateway client
  - `stop`
  - `table_status` and `format_status` with a fake catalog (including `NoSuchTableError` and an empty table)
  - `main` with the cloud profile returning 2
- [ ] Re-verify live that checkpoints complete on all 8 jobs.
  - Command: `curl 127.0.0.1:8081/jobs/<jid>/checkpoints`, then check `counts.completed` and `counts.failed`.
  - The last attempt was cancelled before this showed output.
- [ ] Re-run `python -m streamhouse_retail.tableflow start`, then `status`.
  - The `fulfilment_kpis` upsert table showed 0 snapshots at the last check. Confirm it commits.
  - Also confirm the `orders` job is running. It was after the restart.
- [ ] Write `streamhouse_retail/analytics.py` and `tests/test_analytics.py`, using PyIceberg and DuckDB over the Iceberg tables.
  - Use `tableflow.load_table()`. It overrides the catalog's `seaweedfs:8333` S3 endpoint with the host-side one.
  - Business questions: SLA breach rate and average order-to-ship time over 7 days, and the SKUs and warehouses behind the most breaches.
  - Write results to `output/YYYYmmdd_HHMMSS_*`.
  - Add schema-evolution and time-travel demos.

### Step 2: Streamlit dashboard (task 8)

- [ ] `streamhouse_retail/dashboard/app.py` plus a tested data layer (`test_dashboard_data.py` or similar).
- [ ] **Lightning Tables page (centrepiece):**
  - each enabled Kafka topic with its key
  - latest-per-key rows next to the raw topic messages, via `lightning.explorer` and `LightningClient`
- [ ] Other pages:
  - at-risk orders
  - SKU stock health
  - alerts feed
  - Iceberg history from `analytics`
  - component health with friendly down-states

### Step 3: wire the lifecycle scripts (task 3b)

- [ ] `scripts/start.sh` should:
  - bring up the compose stack
  - create topics
  - seed the DB
  - submit the Flink jobs and Tableflow jobs
  - start the Lightning API, the generator and the dashboard, all detached
  - print the URLs
  - quote `.env` values that contain spaces
- [ ] `scripts/stop.sh`, plus `PROJECT_IMAGES` in `cleanup-images.sh`, and make `cleanup.sh` finish.

### Step 4: cloud profile (task 9)

- [ ] `terraform/confluent-cloud/*`: environment, cluster, topics, Flink compute pool, Tableflow and the AWS IAM pieces.
  - Provider: `confluent ~> 2.73`.
  - Resources: `confluent_tableflow_topic`, `confluent_provider_integration`, `confluent_catalog_integration`, `confluent_role_binding`.
- [ ] `flink/sql/cloud/*`: Confluent Cloud dialect (`CREATE OR ALTER MATERIALIZED TABLE`, `TO_CHANGELOG`).
- [ ] Avro producer path (`requirements-cloud.txt`, `topics.avro_schema`).
- [ ] Lightning enablement uses `POST https://api.confluent.cloud/rtce/v1/rtce-topics`. Queries go to `https://sql.{region}.{cloud}.confluent.cloud/query/v1alpha1`. The cloud-enable command already exists in `lightning/cli.py`.
- [ ] Document cost and cleanup.

### Step 5: docs and compliance (task 10)

- [ ] Rewrite `README.md`, `Docs/Quickstart.md` and `Docs/Architecture.md`. All three are still generic skeletons. They need:
  - Mermaid architecture and workflow diagrams
  - a Lightning Tables section
  - a License section (Apache-2.0, with upstream attribution)
  - the honesty boundary
  - Podman VM sizing
- [ ] `scripts/smoke_test.sh`: an opt-in integration test.
- [ ] Update the plan file's Status lines.
- [ ] **Test-gate naming.** The gate matches files by name (`test_<module>.py`). At pause it reported 11 modules as `UNTESTED`, although all 155 tests pass:
  - `lightning/store.py`, `client.py`, `api.py`, `cli.py`, `consumer.py` and `guard.py`. Their tests are in `test_lightning_store.py`, `test_lightning_api_client.py` and `test_lightning_guard.py`. `consumer.py` and `cli.py` have no test of their own, so check whether they need one.
  - `db.py` and `seed.py`, covered by `test_db_and_seed.py`.
  - `errors.py` and `logging_utils.py`, covered by `test_errors_and_logging.py`.
  - `tableflow.py`, which has no tests yet (Step 1).

  Fix by splitting or renaming the test files to `test_<module>.py`. Check with `bash .bob/skills/test-gate/scripts/run_tests.sh . | grep UNTESTED`.
- [ ] Run the final checks listed under "Project rules to respect". Re-lint `flink/Containerfile`.
- [ ] Cleanup:
  - remove the empty `tests/lightning/` directory
  - remove `__pycache__` noise
  - do not touch `_blog/`, `_sources/`, or `.bob/`

## Quick commands to resume

```bash
# 1. Is the stack up? (Podman needs sandbox: false)
podman machine start >/dev/null 2>&1; podman ps --format '{{.Names}} {{.Status}}'

# 2. Jobs, Lightning tables, Iceberg tables
.venv/bin/python -m streamhouse_retail.flinkjobs status
.venv/bin/python -m streamhouse_retail.lightning.explorer
.venv/bin/python -m streamhouse_retail.tableflow status

# 3. If a job is missing
.venv/bin/python -m streamhouse_retail.flinkjobs submit
.venv/bin/python -m streamhouse_retail.tableflow start

# 4. Tests
.venv/bin/python -m pytest -q
```

If the stack is down, run `set -a; . ./.env; set +a; podman compose up -d`, then
`python -m streamhouse_retail.create_topics`, then
`python -m streamhouse_retail.datagen --history 1 --no-live`, then the two submit/start commands above.
