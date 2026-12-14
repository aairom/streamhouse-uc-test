# Confluent Cloud profile (optional, untested without an account)

This Terraform root deploys the Northwind Outfitters demo on Confluent Cloud, the managed home of
Streamhouse: **Kafka topics**, **Flink** (materialized tables), **Lightning Tables** and **Tableflow**
(Iceberg in managed storage). It is modelled on `terraform/core` and `terraform/tableflow` of
[confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) (Apache-2.0).

> **Status.** The author wrote this root without a Confluent Cloud account. It is covered by static tests
> (`tests/test_cloud_sql.py`: SQL versus the topic contract, the risk rule versus the local job, Terraform
> wiring) but has **never been applied**. Run `terraform plan` and read it before `apply`.
> The default local profile does not need any of this.

## What it creates

| Resource | Purpose |
|---|---|
| Environment (Stream Governance ADVANCED), Kafka cluster (Standard, single zone), Schema Registry | Topics and Avro schemas |
| Flink compute pool (`max_cfu`, default 10) | Runs the statements in `flink/sql/cloud/` |
| 3 raw tables and 4 materialized tables | `orders`, `inventory_levels`, `shipment_events` and the four data products |
| Service account `app-manager` + Kafka, Schema Registry, Flink and Tableflow keys | The generator and the Flink statements |
| Service account `rtce-reader` + Global API key | Lightning Tables queries (read-only) |
| `confluent_tableflow_topic` (5 topics) | Iceberg tables in Confluent managed storage |

## Deploy

```bash
cd terraform/confluent-cloud
cp terraform.tfvars.example terraform.tfvars
export TF_VAR_confluent_cloud_api_key=...      # organisation API key, never put it in a file
export TF_VAR_confluent_cloud_api_secret=...
terraform init && terraform plan
terraform apply

cd ../.. && scripts/cloud_env.sh                # writes .env.cloud (git-ignored)
cat .env.cloud >> .env                          # then set STREAMHOUSE_PROFILE=cloud in .env
uv pip install -r requirements-cloud.txt        # Avro + Schema Registry client
.venv/bin/python -m streamhouse_retail.lightning.cli enable    # enable Lightning on the 4 data products
.venv/bin/python -m streamhouse_retail.datagen --history 2      # Avro events through Schema Registry
```

Query Lightning Tables with `python -m streamhouse_retail.lightning.cli query "SELECT * FROM order_state LIMIT 5"`.
The Python code does not create the cloud topics: the Flink `CREATE TABLE` statements do (and register the
Avro schemas), so apply Terraform before publishing.

## Differences from the local profile

| | Local | Cloud |
|---|---|---|
| Flink SQL | `flink/sql/*.sql`, open-source Flink 1.20 | `flink/sql/cloud/*.sql`, Confluent Cloud dialect (`CREATE OR ALTER MATERIALIZED TABLE`, `avro-registry`) |
| Value format | JSON | Avro + Schema Registry (`streamhouse_retail/avro_publisher.py`) |
| Lightning Tables | Emulated by `streamhouse_retail/lightning` | The managed service (`/rtce/v1/rtce-topics`) |
| Tableflow | Emulated by `streamhouse_retail/tableflow.py` into an Iceberg REST catalog | Managed Tableflow |
| `sla_breach_alerts` first-row rule | processing time | event time (no processing time on Confluent Cloud) |

## Cost and cleanup

A Standard cluster, a Flink pool and Stream Governance ADVANCED bill by the hour while they exist.
Destroy everything when you are done:

```bash
cd terraform/confluent-cloud && terraform destroy
rm -f ../../.env.cloud
```

Terraform state holds the API secrets in clear text: keep `terraform.tfstate` local and out of git (it is
git-ignored).
