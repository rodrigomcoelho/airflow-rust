#!/usr/bin/env bash
# W1: one warm Python bridge per worker slot. Three sequential tasks on one slot share the bridge
# process across the first two, a module-level side effect in the first Dag must not leak into the
# second task, and `RUST_WORKER_BRIDGE_MAX_TASKS=2` recycles the bridge before the third task.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
STATE_FILE="$HOME_DIR/bridge-pids.txt"
psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

cp harness/worker/fixtures/bridge_leak.py harness/worker/fixtures/bridge_probe.py dags/
cleanup() {
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
  pkill -f airflow-execution 2>/dev/null || true
  rm -f dags/bridge_leak.py dags/bridge_probe.py
  $COMPOSE start airflow-worker >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 60); do
  count=$(psql_q "select count(*) from dag where dag_id in ('bridge_leak', 'bridge_probe', 'bridge_recycle')")
  [ "$count" = "3" ] && break
  sleep 2
done
[ "$count" = "3" ] || {
  echo "the dag-processor did not pick up the bridge fixtures" >&2
  exit 1
}

pkill -f airflow-execution 2>/dev/null || true
pkill -f "target/debug/airflow-worker" 2>/dev/null || true
$COMPOSE stop airflow-worker >/dev/null
(sh scripts/run-rust-execution.sh > /tmp/bridge-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || {
  echo "the native Execution API did not start" >&2
  tail -20 /tmp/bridge-execution.log >&2
  exit 1
}

(AIRFLOW_HOME="$HOME_DIR" \
  AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
  AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
  AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:18093/execution/" \
  RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
  RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
  RUST_WORKER_CONCURRENCY=1 \
  RUST_WORKER_BRIDGE_MAX_TASKS=2 \
  BRIDGE_TEST_FILE="$STATE_FILE" \
  target/debug/airflow-worker > /tmp/worker-bridge.log 2>&1 &)
sleep 2

run_dag() {
  local dag="$1"
  local run="bridge_${dag}_run"
  curl -sS -o /dev/null -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d '{"is_paused": false}' "$BASE/api/v2/dags/$dag"
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
  local state=""
  for _ in $(seq 1 120); do
    state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = '$dag' and run_id = '$run'")
    case "$state" in success|failed) break ;; esac
    sleep 0.5
  done
  [ "$state" = "success" ] || {
    echo "$dag did not succeed: ${state:-missing}" >&2
    tail -30 /tmp/worker-bridge.log >&2
    exit 1
  }
}

run_dag bridge_leak
run_dag bridge_probe
run_dag bridge_recycle

cat "$STATE_FILE"
.venv/bin/python - "$STATE_FILE" <<'PY'
import sys

rows = [line.split() for line in open(sys.argv[1], encoding="utf-8").read().splitlines()]
assert [row[0] for row in rows] == ["leak", "probe", "recycle"], rows
leak_pid, probe_pid, recycle_pid = (int(row[1]) for row in rows)
assert leak_pid == probe_pid, f"leak and probe used different bridges: {rows}"
assert recycle_pid != probe_pid, f"bridge was not recycled after two workloads: {rows}"
print(f"bridge pool: leak/probe pid={leak_pid}, recycled pid={recycle_pid}")
PY

worker_pid=$(pgrep -f "target/debug/airflow-worker" | head -1)
children=$(pgrep -P "$worker_pid" || true)
[ "$(printf '%s\n' "$children" | grep -c .)" = "1" ] || {
  echo "expected one idle bridge under worker $worker_pid, got: $children" >&2
  exit 1
}
[ "$children" = "$(tail -1 "$STATE_FILE" | cut -d' ' -f2)" ] || {
  echo "idle child $children is not the warm bridge from the last task" >&2
  exit 1
}
echo "BRIDGE POOL MATCHES"
