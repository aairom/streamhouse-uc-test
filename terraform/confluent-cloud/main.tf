# ===========================================================================
# Northwind Outfitters Streamhouse demo on Confluent Cloud (AWS).
#
# Modelled on confluentinc/quickstart-streamhouse terraform/core (Apache-2.0). It creates:
#   environment (Stream Governance ADVANCED), Kafka cluster, Schema Registry, Flink compute pool,
#   an app-manager service account with the API keys the demo needs (Kafka, Schema Registry, Flink),
#   a read-only service account with the global key used for Lightning Tables (RTCE).
# The Flink statements (tables and materialized tables) are in flink_statements.tf and tableflow.tf adds
# the Iceberg tables.
#
# This root has not been applied against a live account by the author: review `terraform plan` first and run
# `terraform destroy` when you are done (see README.md for cost notes).
# ===========================================================================

resource "random_id" "suffix" {
  byte_length = 4
}

locals {
  cloud_provider = "AWS"
  name           = "${var.resource_prefix}-${random_id.suffix.hex}"
}

data "confluent_organization" "main" {}

resource "confluent_environment" "demo" {
  display_name = "${local.name}-env"

  stream_governance {
    package = "ADVANCED"
  }
}

resource "confluent_kafka_cluster" "demo" {
  display_name = "${local.name}-cluster"
  availability = "SINGLE_ZONE"
  cloud        = local.cloud_provider
  region       = var.cloud_region
  standard {}

  environment {
    id = confluent_environment.demo.id
  }
}

data "confluent_schema_registry_cluster" "demo" {
  environment {
    id = confluent_environment.demo.id
  }

  depends_on = [confluent_kafka_cluster.demo]
}

data "confluent_flink_region" "demo" {
  cloud  = local.cloud_provider
  region = var.cloud_region
}

resource "confluent_flink_compute_pool" "demo" {
  display_name = "${local.name}-pool"
  cloud        = local.cloud_provider
  region       = var.cloud_region
  max_cfu      = var.max_cfu

  environment {
    id = confluent_environment.demo.id
  }
}

# ---- identities -------------------------------------------------------------------------------------

resource "confluent_service_account" "app_manager" {
  display_name = "${local.name}-app-manager"
  description  = "Runs the Flink statements and the demo data generator"

  depends_on = [confluent_environment.demo]
}

resource "confluent_role_binding" "app_manager_env_admin" {
  principal   = "User:${confluent_service_account.app_manager.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.demo.resource_name
}

resource "confluent_api_key" "kafka" {
  display_name = "${local.name}-kafka-key"
  description  = "Kafka API key of the app-manager service account"

  owner {
    id          = confluent_service_account.app_manager.id
    api_version = confluent_service_account.app_manager.api_version
    kind        = confluent_service_account.app_manager.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.demo.id
    api_version = confluent_kafka_cluster.demo.api_version
    kind        = confluent_kafka_cluster.demo.kind

    environment {
      id = confluent_environment.demo.id
    }
  }

  depends_on = [confluent_role_binding.app_manager_env_admin]
}

resource "confluent_api_key" "schema_registry" {
  display_name = "${local.name}-sr-key"
  description  = "Schema Registry API key of the app-manager service account"

  owner {
    id          = confluent_service_account.app_manager.id
    api_version = confluent_service_account.app_manager.api_version
    kind        = confluent_service_account.app_manager.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.demo.id
    api_version = data.confluent_schema_registry_cluster.demo.api_version
    kind        = data.confluent_schema_registry_cluster.demo.kind

    environment {
      id = confluent_environment.demo.id
    }
  }

  depends_on = [confluent_role_binding.app_manager_env_admin]
}

resource "confluent_api_key" "flink" {
  display_name = "${local.name}-flink-key"
  description  = "Flink API key of the app-manager service account"

  owner {
    id          = confluent_service_account.app_manager.id
    api_version = confluent_service_account.app_manager.api_version
    kind        = confluent_service_account.app_manager.kind
  }

  managed_resource {
    id          = data.confluent_flink_region.demo.id
    api_version = data.confluent_flink_region.demo.api_version
    kind        = data.confluent_flink_region.demo.kind

    environment {
      id = confluent_environment.demo.id
    }
  }

  depends_on = [confluent_role_binding.app_manager_env_admin]
}

# ---- Lightning Tables (Real-Time Context Engine) ------------------------------------------------------
# A read-only identity: DeveloperRead on the topics and the Schema Registry subjects, plus the global API key
# the Lightning query endpoint authenticates with. The Lightning tables themselves are enabled per topic
# afterwards with `python -m streamhouse_retail.lightning.cli enable` (the REST call
# POST /rtce/v1/rtce-topics), because Terraform has no resource for them.

resource "confluent_service_account" "rtce_reader" {
  display_name = "${local.name}-rtce-reader"
  description  = "Read-only identity for Lightning Tables"

  depends_on = [confluent_environment.demo]
}

resource "confluent_role_binding" "rtce_topics" {
  principal   = "User:${confluent_service_account.rtce_reader.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${confluent_kafka_cluster.demo.rbac_crn}/kafka=${confluent_kafka_cluster.demo.id}/topic=*"
}

resource "confluent_role_binding" "rtce_subjects" {
  principal   = "User:${confluent_service_account.rtce_reader.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${data.confluent_schema_registry_cluster.demo.resource_name}/subject=*"
}

resource "confluent_api_key" "rtce_global" {
  display_name = "${local.name}-rtce-global-key"
  description  = "Global API key for Lightning Tables"

  owner {
    id          = confluent_service_account.rtce_reader.id
    api_version = confluent_service_account.rtce_reader.api_version
    kind        = confluent_service_account.rtce_reader.kind
  }

  managed_resource {
    id          = "global"
    api_version = "global/v1"
    kind        = "Global"
  }

  depends_on = [
    confluent_role_binding.rtce_topics,
    confluent_role_binding.rtce_subjects,
  ]
}
