# Tableflow: materialise the topics as Apache Iceberg tables in Confluent managed storage, so there is no
# bucket, IAM role or catalog to operate. Use the S3 + AWS Glue variant of the upstream demo
# (terraform/tableflow/analytics.tf) when the tables must live in your own bucket.
#
# Tableflow follows each topic's changelog: the append topics (orders, shipment_events, sla_breach_alerts)
# become append-only Iceberg tables and the compacted upsert topics (order_state, fulfilment_kpis) become
# upsert tables. sku_stock_health and inventory_levels stay Kafka-only: Lightning serves their current state.

locals {
  tableflow_topics = var.enable_tableflow ? toset([
    "orders", "shipment_events", "order_state", "sla_breach_alerts", "fulfilment_kpis",
  ]) : toset([])
}

resource "confluent_api_key" "tableflow" {
  count = var.enable_tableflow ? 1 : 0

  display_name = "${local.name}-tableflow-key"
  description  = "Tableflow API key of the app-manager service account"

  owner {
    id          = confluent_service_account.app_manager.id
    api_version = confluent_service_account.app_manager.api_version
    kind        = confluent_service_account.app_manager.kind
  }

  managed_resource {
    id          = "tableflow"
    api_version = "tableflow/v1"
    kind        = "Tableflow"
  }

  depends_on = [confluent_role_binding.app_manager_env_admin]
}

resource "confluent_tableflow_topic" "demo" {
  for_each = local.tableflow_topics

  environment {
    id = confluent_environment.demo.id
  }
  kafka_cluster {
    id = confluent_kafka_cluster.demo.id
  }

  display_name  = each.value
  table_formats = ["ICEBERG"]

  managed_storage {}

  credentials {
    key    = confluent_api_key.tableflow[0].id
    secret = confluent_api_key.tableflow[0].secret
  }

  # The topics are created by the Flink statements, so they must exist first.
  depends_on = [
    confluent_flink_statement.sources,
    confluent_flink_statement.data_products,
  ]
}
