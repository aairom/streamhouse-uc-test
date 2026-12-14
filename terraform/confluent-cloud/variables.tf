# Variables for the Northwind Outfitters Streamhouse demo on Confluent Cloud (AWS only: Lightning Tables
# and Flink are used in an AWS region).

variable "confluent_cloud_api_key" {
  description = "Confluent Cloud API key (organisation level). Export it as TF_VAR_confluent_cloud_api_key."
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Confluent Cloud API secret. Export it as TF_VAR_confluent_cloud_api_secret."
  type        = string
  sensitive   = true
}

variable "resource_prefix" {
  description = "Prefix of every named resource; a random suffix is appended so deployments can coexist."
  type        = string
  default     = "northwind"

  validation {
    condition     = can(regex("^[a-z0-9-]{1,32}$", var.resource_prefix))
    error_message = "resource_prefix must be lowercase alphanumeric or hyphen, 1-32 characters."
  }
}

variable "cloud_region" {
  description = "AWS region. It must support Lightning Tables (Real-Time Context Engine) and Flink."
  type        = string
  default     = "us-east-1"
}

variable "max_cfu" {
  description = "Upper bound of the Flink compute pool, in CFUs. It caps the cost of the stream processing."
  type        = number
  default     = 10
}

variable "enable_tableflow" {
  description = "Create the Tableflow topics (Iceberg tables in Confluent managed storage)."
  type        = bool
  default     = true
}
