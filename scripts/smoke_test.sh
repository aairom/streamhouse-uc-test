#!/usr/bin/env bash
# Opt-in integration test of a RUNNING stack (start it first with scripts/start.sh).
# Checks: Kafka topics, Flink jobs, Lightning rows, Iceberg snapshots, dashboard. Exit code 0 = all passed.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
[ -f .env ] && { set -a; . ./.env; set +a; }
PY="$ROOT/.venv/bin/python"
LIGHTNING_URL="http://${LIGHTNING_HOST:-127.0.0.1}:${LIGHTNING_PORT:-8090}"
DASH_URL="http://${APP_HOST:-localhost}:${APP_PORT:-8501}"

FAILED=0
check() {  # check "name" command...
  local name="$1"; shift
  if "$@" >/tmp/smoke.$$ 2>&1; then echo "  ok    $name"; else echo "  FAIL  $name"; sed 's/^/        /' /tmp/smoke.$$ | tail -5; FAILED=$((FAILED + 1)); fi
}

topics_exist() {
  "$PY" - <<'PYEOF'
from confluent_kafka.admin import AdminClient
from streamhouse_retail.config import load_settings
from streamhouse_retail.topics import TOPICS
s = load_settings()
have = set(AdminClient({"bootstrap.servers": s.kafka_bootstrap, **s.kafka_security}).list_topics(timeout=10).topics)
missing = sorted(set(TOPICS) - have)
assert not missing, f"missing topics: {missing}"
PYEOF
}
flink_jobs_running() {
  "$PY" -m streamhouse_retail.flinkjobs status | tee /dev/stderr | grep -c RUNNING | awk '{ exit ($1 >= 4) ? 0 : 1 }'
}
lightning_has_rows() {
  curl -fsS "$LIGHTNING_URL/health" | "$PY" -c '
import json, sys
tables = json.load(sys.stdin)["tables"]
rows = {t["table"] if "table" in t else t.get("name"): t.get("rows", t.get("row_count", 0)) for t in tables} if isinstance(tables, list) else tables
print(rows)
assert rows.get("order_state", 0) > 0, "order_state has no rows"'
}
lightning_point_lookup() {
  "$PY" -m streamhouse_retail.lightning.cli query "SELECT order_id, sla_risk FROM order_state LIMIT 1" | grep -q order_id
}
lightning_rejects_writes() {
  [ "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$LIGHTNING_URL/query" -H 'content-type: application/json' \
       -d '{"query":"DELETE FROM order_state"}')" = "400" ]
}
iceberg_snapshots() {
  "$PY" -m streamhouse_retail.tableflow status | tee /dev/stderr | grep -q orders
}
dashboard_up() {
  [ "$(curl -s -o /dev/null -w '%{http_code}' "$DASH_URL/_stcore/health")" = "200" ]
}

echo "Smoke test ($LIGHTNING_URL, $DASH_URL)"
check "Kafka has all 7 topics"            topics_exist
check "at least 4 Flink jobs RUNNING"     flink_jobs_running
check "Lightning API serves order_state"  lightning_has_rows
check "Lightning point lookup works"      lightning_point_lookup
check "Lightning rejects a DELETE (400)"  lightning_rejects_writes
check "Iceberg tables have snapshots"     iceberg_snapshots
check "dashboard is healthy"              dashboard_up
rm -f /tmp/smoke.$$

if [ "$FAILED" -eq 0 ]; then echo "All checks passed."; else echo "$FAILED check(s) failed." >&2; exit 1; fi
