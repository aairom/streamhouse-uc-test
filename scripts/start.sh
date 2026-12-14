#!/usr/bin/env bash
# Start the whole Streamhouse retail demo and print the URLs.
#
#   scripts/start.sh            infrastructure + topics + Flink jobs + Tableflow + Lightning + dashboard + generator
#   scripts/start.sh --no-datagen   same, without the live event generator
#   scripts/start.sh --infra    only the containers (Kafka, Flink, SeaweedFS, Iceberg REST)
#
# Settings come from .env (see .env.example). Host processes run detached; pid files and logs live in .run/.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

WITH_DATAGEN=1; INFRA_ONLY=0
for arg in "$@"; do
  case "$arg" in
    --no-datagen) WITH_DATAGEN=0 ;;
    --infra) INFRA_ONLY=1 ;;
    -h|--help) sed -n '2,8p' "$0"; exit 0 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done

[ -f .env ] || { echo "ERROR: .env is missing; copy .env.example to .env and fill in the secrets" >&2; exit 1; }
set -a; . ./.env; set +a

APP_HOST="${APP_HOST:-localhost}"; APP_PORT="${APP_PORT:-8501}"
LIGHTNING_HOST="${LIGHTNING_HOST:-127.0.0.1}"; LIGHTNING_PORT="${LIGHTNING_PORT:-8090}"
for port in "$APP_PORT" "$LIGHTNING_PORT"; do
  if [ "$port" = "5000" ] && [ "$(uname -s)" = "Darwin" ]; then
    echo "ERROR: port 5000 is reserved for AirDrop on macOS; choose another port" >&2; exit 1
  fi
done

PY="$ROOT/.venv/bin/python"
[ -x "$PY" ] || { echo "ERROR: .venv is missing; run: bash .bob/skills/python-env/scripts/setup_env.sh ." >&2; exit 1; }
if [ "${STREAMHOUSE_PROFILE:-local}" = "cloud" ]; then
  echo "The cloud profile runs on Confluent Cloud: see terraform/confluent-cloud/README.md" >&2; exit 2
fi

RUN_DIR="$ROOT/.run"; mkdir -p "$RUN_DIR" "$ROOT/data" "$ROOT/output"

# ---- containers ---------------------------------------------------------------------------------
ENGINE="$(command -v podman || command -v docker || true)"
[ -n "$ENGINE" ] || { echo "ERROR: neither podman nor docker found" >&2; exit 1; }
if [ "$(basename "$ENGINE")" = "podman" ]; then
  # `podman machine start` must outlive this script on macOS, so it is started detached.
  if ! podman ps >/dev/null 2>&1; then
    echo "Starting the Podman machine ..."
    nohup podman machine start >"$RUN_DIR/podman-machine.log" 2>&1 &
    for _ in $(seq 1 60); do podman ps >/dev/null 2>&1 && break; sleep 2; done
    podman ps >/dev/null 2>&1 || { echo "ERROR: Podman is not reachable; see $RUN_DIR/podman-machine.log" >&2; exit 1; }
  fi
  COMPOSE=(podman compose)
else
  COMPOSE=(docker compose)
fi

echo "Starting containers (the first run builds the Flink image) ..."
"${COMPOSE[@]}" up -d --wait >"$RUN_DIR/compose.log" 2>&1 || {
  echo "ERROR: containers did not become healthy; see $RUN_DIR/compose.log" >&2; tail -5 "$RUN_DIR/compose.log" >&2; exit 1; }

if [ "$INFRA_ONLY" -eq 1 ]; then
  echo "Infrastructure is up. Flink UI: http://localhost:8081"; exit 0
fi

# ---- host processes -----------------------------------------------------------------------------
# launch NAME COMMAND...   start a detached process once; pid in .run/NAME.pid, log in .run/NAME.log
launch() {
  local name="$1"; shift
  local pidfile="$RUN_DIR/$name.pid"
  if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    echo "  $name already running (pid $(cat "$pidfile"))"; return 0
  fi
  # own session (setsid), so the process outlives this script and the terminal that started it
  nohup "$PY" -c 'import os, sys; os.setsid(); os.execvp(sys.argv[1], sys.argv[1:])' "$@" >"$RUN_DIR/$name.log" 2>&1 &
  echo $! >"$pidfile"
  sleep 1
  kill -0 "$(cat "$pidfile")" 2>/dev/null || {
    echo "ERROR: $name exited immediately; see $RUN_DIR/$name.log" >&2; rm -f "$pidfile"; exit 1; }
  echo "  $name started (pid $(cat "$pidfile"))"
}

step() { echo "$*"; }
step "Creating Kafka topics ..."
"$PY" -m streamhouse_retail.create_topics >>"$RUN_DIR/setup.log" 2>&1
step "Seeding the reference database ..."
"$PY" -m streamhouse_retail.seed >>"$RUN_DIR/setup.log" 2>&1

# Backfill only when the orders topic is empty (a fresh stack), so restarts never duplicate history.
if [ "$WITH_DATAGEN" -eq 1 ]; then
  EXISTING="$("$PY" - <<'PYEOF' 2>>"$RUN_DIR/setup.log" || echo 0
from confluent_kafka import Consumer
from streamhouse_retail.config import load_settings
from streamhouse_retail.lightning.explorer import topic_message_count
s = load_settings()
c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "broker.address.family": "v4", "group.id": "streamhouse-start"})
print(topic_message_count(c, "orders")[1])
PYEOF
)"
  if [ "${EXISTING:-0}" -eq 0 ]; then
    step "Backfilling one day of history ..."
    "$PY" -m streamhouse_retail.datagen --history 1 --no-live >>"$RUN_DIR/setup.log" 2>&1
  else
    step "Kafka already holds $EXISTING orders; skipping the backfill."
  fi
fi

step "Submitting the Flink jobs and the Tableflow jobs ..."
"$PY" -m streamhouse_retail.flinkjobs submit >>"$RUN_DIR/setup.log" 2>&1
"$PY" -m streamhouse_retail.tableflow start >>"$RUN_DIR/setup.log" 2>&1

step "Starting host processes ..."
launch lightning "$PY" -m streamhouse_retail.lightning.api
launch dashboard "$PY" -m streamlit run streamhouse_retail/dashboard/app.py \
  --server.port "$APP_PORT" --server.address 127.0.0.1 --server.headless true --browser.gatherUsageStats false
if [ "$WITH_DATAGEN" -eq 1 ]; then
  launch datagen "$PY" -m streamhouse_retail.datagen --history 0
fi

cat <<EOF

Streamhouse retail demo is running.
  Dashboard (Lightning Tables first)  http://$APP_HOST:$APP_PORT
  Lightning API and docs              http://$LIGHTNING_HOST:$LIGHTNING_PORT/docs
  Flink UI                            http://localhost:8081
  Iceberg REST catalog                http://localhost:8181/v1/config
Logs: $RUN_DIR/*.log   Stop: scripts/stop.sh   (scripts/stop.sh --all also stops the containers)
EOF
