# Values for .env. Secrets are marked sensitive; read them with `terraform output -raw <name>` or run
# scripts/cloud_env.sh, which writes a .env.cloud file for you.

output "cloud_region" {
  value = var.cloud_region
}

output "environment_id" {
  value = confluent_environment.demo.id
}

output "kafka_cluster_id" {
  value = confluent_kafka_cluster.demo.id
}

output "bootstrap_servers" {
  value = replace(confluent_kafka_cluster.demo.bootstrap_endpoint, "SASL_SSL://", "")
}

output "kafka_api_key" {
  value = confluent_api_key.kafka.id
}

output "kafka_api_secret" {
  value     = confluent_api_key.kafka.secret
  sensitive = true
}

output "schema_registry_url" {
  value = data.confluent_schema_registry_cluster.demo.rest_endpoint
}

output "schema_registry_api_key" {
  value = confluent_api_key.schema_registry.id
}

output "schema_registry_api_secret" {
  value     = confluent_api_key.schema_registry.secret
  sensitive = true
}

output "rtce_api_key" {
  value = confluent_api_key.rtce_global.id
}

output "rtce_api_secret" {
  value     = confluent_api_key.rtce_global.secret
  sensitive = true
}

output "flink_compute_pool_id" {
  value = confluent_flink_compute_pool.demo.id
}
