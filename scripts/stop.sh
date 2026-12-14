#!/usr/bin/env bash
# Gracefully stop what start.sh launched (SIGTERM, then SIGKILL after a timeout).
#
#   scripts/stop.sh          stop the host processes (dashboard, Lightning API, generator); containers keep running
#   scripts/stop.sh --all    also cancel the Flink jobs and stop the containers (data is kept; `compose down` resets it)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$ROOT/.run"
TIMEOUT="${STOP_TIMEOUT:-15}"
ALL=0; [ "${1:-}" = "--all" ] && ALL=1

stop_pid() {
  local name="$1" pidfile="$RUN_DIR/$1.pid"
  [ -f "$pidfile" ] || { echo "  $name: not running"; return 0; }
  local pid; pid="$(cat "$pidfile")"
  if ! kill -0 "$pid" 2>/dev/null; then echo "  $name: not running (stale pid $pid)"; rm -f "$pidfile"; return 0; fi
  pkill -TERM -P "$pid" 2>/dev/null || true
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 "$TIMEOUT"); do
    kill -0 "$pid" 2>/dev/null || { rm -f "$pidfile"; echo "  $name: stopped"; return 0; }
    sleep 1
  done
  echo "  $name: graceful stop timed out after ${TIMEOUT}s; forcing"
  pkill -KILL -P "$pid" 2>/dev/null || true
  kill -KILL "$pid" 2>/dev/null || true
  rm -f "$pidfile"
}

echo "Stopping host processes ..."
for name in datagen dashboard lightning; do stop_pid "$name"; done

if [ "$ALL" -eq 1 ]; then
  if [ -f "$ROOT/.env" ]; then set -a; . "$ROOT/.env"; set +a; fi
  PY="$ROOT/.venv/bin/python"
  if [ -x "$PY" ]; then
    echo "Cancelling Flink jobs ..."
    (cd "$ROOT" && "$PY" -m streamhouse_retail.flinkjobs cancel) || echo "  (Flink was not reachable)"
  fi
  ENGINE="$(command -v podman || command -v docker || true)"
  if [ -n "$ENGINE" ]; then
    COMPOSE=("$ENGINE" compose); echo "Stopping containers (data is kept) ..."
    (cd "$ROOT" && "${COMPOSE[@]}" stop) || echo "  (could not reach the container engine)"
  fi
fi
echo "Done."
