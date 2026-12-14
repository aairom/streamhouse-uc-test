#!/usr/bin/env bash
# Write the Confluent Cloud settings from `terraform output` into .env.cloud (git-ignored, mode 600).
# Usage: scripts/cloud_env.sh        then:  cat .env.cloud >> .env  (and set STREAMHOUSE_PROFILE=cloud)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TF_DIR="$ROOT/terraform/confluent-cloud"
OUT="$ROOT/.env.cloud"

command -v terraform >/dev/null || { echo "terraform is not installed (see terraform/confluent-cloud/README.md)" >&2; exit 1; }
[ -f "$TF_DIR/terraform.tfstate" ] || { echo "no state in $TF_DIR: run 'terraform apply' there first" >&2; exit 1; }

out() { terraform -chdir="$TF_DIR" output -raw "$1"; }

umask 077
cat > "$OUT" <<ENV
CONFLUENT_CLOUD=aws
CONFLUENT_REGION=$(out cloud_region)
CONFLUENT_ENV_ID=$(out environment_id)
CONFLUENT_CLUSTER_ID=$(out kafka_cluster_id)
CONFLUENT_BOOTSTRAP_SERVERS=$(out bootstrap_servers)
CONFLUENT_KAFKA_API_KEY=$(out kafka_api_key)
CONFLUENT_KAFKA_API_SECRET=$(out kafka_api_secret)
SCHEMA_REGISTRY_URL=$(out schema_registry_url)
SCHEMA_REGISTRY_API_KEY=$(out schema_registry_api_key)
SCHEMA_REGISTRY_API_SECRET=$(out schema_registry_api_secret)
CONFLUENT_RTCE_API_KEY=$(out rtce_api_key)
CONFLUENT_RTCE_API_SECRET=$(out rtce_api_secret)
ENV
echo "wrote $OUT (mode 600). Merge it into .env and set STREAMHOUSE_PROFILE=cloud."
