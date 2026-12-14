"""Consistency checks for the Confluent Cloud profile: Flink SQL, Terraform and the topic contract.

No cloud access is needed: the cloud SQL is checked against the local SQL (same risk rule, same columns)
and against the topic contract, and Terraform is checked for the files it loads.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from streamhouse_retail.topics import DATA_PRODUCT_TOPICS, RAW_TOPICS, TOPICS

ROOT = Path(__file__).resolve().parent.parent
CLOUD_SQL = ROOT / "flink" / "sql" / "cloud"
LOCAL_SQL = ROOT / "flink" / "sql"
TF = ROOT / "terraform" / "confluent-cloud"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _case_blocks(sql: str, alias: str) -> str:
    """The CASE ... END AS <alias> expression, whitespace-normalised."""
    match = re.search(r"CASE(.*?)END AS " + alias, sql, re.S)
    assert match, f"no CASE ... AS {alias}"
    return " ".join(match.group(1).split())


def _table_columns(sql: str) -> list[str]:
    body = sql.split(" (\n", 1)[1].split("\n) DISTRIBUTED", 1)[0]
    cols = []
    for line in body.splitlines():
        line = line.strip().rstrip(",")
        if not line or line.startswith(("PRIMARY", "WATERMARK")):
            continue
        cols.append(line.split()[0].strip("`"))
    return cols


@pytest.mark.parametrize("name", RAW_TOPICS + DATA_PRODUCT_TOPICS)
def test_every_topic_has_exactly_one_cloud_statement(name):
    hits = [p for p in CLOUD_SQL.glob("*.sql") if re.search(rf"CREATE (OR ALTER )?(MATERIALIZED )?TABLE (IF NOT EXISTS )?{name}\b", _read(p))]
    assert len(hits) == 1, f"{name}: {[p.name for p in hits]}"


@pytest.mark.parametrize("name", RAW_TOPICS + DATA_PRODUCT_TOPICS)
def test_cloud_columns_match_the_topic_contract(name):
    path = next(p for p in CLOUD_SQL.glob("*.sql") if re.search(rf"CREATE (OR ALTER )?(MATERIALIZED )?TABLE (IF NOT EXISTS )?{name}\b", _read(p)))
    assert _table_columns(_read(path)) == TOPICS[name].column_names


def test_risk_rule_is_identical_to_the_local_job():
    local = _read(LOCAL_SQL / "10-views.sql")
    for alias in ("sla_risk", "risk_reason"):
        expected = _case_blocks(local, alias).replace("x.", "")
        for cloud_file in ("20-order_state.sql", "40-sla_breach_alerts.sql"):
            assert _case_blocks(_read(CLOUD_SQL / cloud_file), alias) == expected, (cloud_file, alias)


def test_stock_thresholds_match_the_local_job():
    local = _read(LOCAL_SQL / "30-sku_stock_health.sql")
    cloud = _read(CLOUD_SQL / "30-sku_stock_health.sql")
    for needle in ("<= 0 THEN 'STOCKOUT'", "< 15 THEN 'LOW'"):
        assert needle in local and needle in cloud


def test_cloud_sql_uses_cloud_dialect_only():
    for path in CLOUD_SQL.glob("*.sql"):
        text = _read(path)
        assert "TIMESTAMP(3)" not in text.replace("TIMESTAMP_LTZ(3)", ""), path.name
        assert "connector" not in text and "'topic'" not in text, f"{path.name}: connector options are implicit"
        assert "proc" not in re.findall(r"\bproc\b", text), f"{path.name}: no processing time on Confluent Cloud"
        assert "avro-registry" in text


def test_upsert_topics_are_compacted_and_keyed():
    for name, spec in TOPICS.items():
        if spec.kind != "data_product" or spec.semantics != "upsert":
            continue
        path = next(p for p in CLOUD_SQL.glob("*.sql") if re.search(rf"CREATE (OR ALTER )?(MATERIALIZED )?TABLE {name}\b", _read(p)))
        text = _read(path)
        assert f"PRIMARY KEY ({spec.key})" in text and "'kafka.cleanup-policy' = 'compact'" in text


def test_terraform_loads_every_cloud_sql_file():
    tf = _read(TF / "flink_statements.tf")
    for path in CLOUD_SQL.glob("*.sql"):
        assert path.name in tf, f"{path.name} is not referenced by flink_statements.tf"


def test_terraform_declares_the_lightning_and_tableflow_pieces():
    main, flow = _read(TF / "main.tf"), _read(TF / "tableflow.tf")
    assert 'id          = "global"' in main and "DeveloperRead" in main
    assert 'kind        = "Tableflow"' in flow and "confluent_tableflow_topic" in flow
    for topic in ("orders", "shipment_events", "order_state", "sla_breach_alerts", "fulfilment_kpis"):
        assert f'"{topic}"' in flow


def test_terraform_outputs_cover_the_env_variables():
    out = _read(TF / "outputs.tf")
    for name in ("bootstrap_servers", "kafka_api_key", "kafka_api_secret", "schema_registry_url",
                 "schema_registry_api_key", "schema_registry_api_secret", "rtce_api_key", "rtce_api_secret",
                 "environment_id", "kafka_cluster_id", "cloud_region"):
        assert f'output "{name}"' in out


def test_terraform_secrets_are_sensitive_and_not_hard_coded():
    out = _read(TF / "outputs.tf")
    assert out.count("sensitive = true") == 3
    assert "sensitive   = true" in _read(TF / "variables.tf")
    for path in TF.glob("*.tf*"):
        assert not re.search(r"(api_secret|password)\s*=\s*\"[^\"]+\"", _read(path)), path.name
