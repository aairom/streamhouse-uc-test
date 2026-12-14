# Every Flink object is one confluent_flink_statement whose body is the .sql file in
# flink/sql/cloud (the single source of truth, also readable on its own). Bare table names resolve against
# the catalog (environment) and database (cluster) in `properties`.
#
#   raw topics (orders, inventory_levels, shipment_events)      created in parallel
#     -> order_state, sku_stock_health, sla_breach_alerts, fulfilment_kpis   (materialized tables)

locals {
  sql_dir  = "${path.module}/../../flink/sql/cloud"
  catalog  = confluent_environment.demo.display_name
  database = confluent_kafka_cluster.demo.display_name

  sql_props = {
    "sql.current-catalog"  = local.catalog
    "sql.current-database" = local.database
  }

  # Idle join and aggregation state is dropped after three days (the default keeps it forever).
  stateful_sql_props = merge(local.sql_props, { "sql.state-ttl" = "3 d" })

  source_tables = {
    orders           = "10-source-orders.sql"
    inventory_levels = "11-source-inventory-levels.sql"
    shipment_events  = "12-source-shipment-events.sql"
  }

  data_products = {
    order_state       = "20-order_state.sql"
    sku_stock_health  = "30-sku_stock_health.sql"
    sla_breach_alerts = "40-sla_breach_alerts.sql"
    fulfilment_kpis   = "50-fulfilment_kpis.sql"
  }
}

resource "confluent_flink_statement" "sources" {
  for_each = local.source_tables

  organization { id = data.confluent_organization.main.id }
  environment { id = confluent_environment.demo.id }
  compute_pool { id = confluent_flink_compute_pool.demo.id }
  principal { id = confluent_service_account.app_manager.id }

  rest_endpoint = data.confluent_flink_region.demo.rest_endpoint
  credentials {
    key    = confluent_api_key.flink.id
    secret = confluent_api_key.flink.secret
  }

  statement_name = "northwind-table-${replace(each.key, "_", "-")}"
  statement      = file("${local.sql_dir}/${each.value}")
  properties     = local.sql_props

  lifecycle { ignore_changes = [properties] }
}

resource "confluent_flink_statement" "data_products" {
  for_each = local.data_products

  organization { id = data.confluent_organization.main.id }
  environment { id = confluent_environment.demo.id }
  compute_pool { id = confluent_flink_compute_pool.demo.id }
  principal { id = confluent_service_account.app_manager.id }

  rest_endpoint = data.confluent_flink_region.demo.rest_endpoint
  credentials {
    key    = confluent_api_key.flink.id
    secret = confluent_api_key.flink.secret
  }

  statement_name = "northwind-materialize-${replace(each.key, "_", "-")}"
  statement      = file("${local.sql_dir}/${each.value}")
  properties     = local.stateful_sql_props

  lifecycle { ignore_changes = [properties] }

  depends_on = [confluent_flink_statement.sources]
}
