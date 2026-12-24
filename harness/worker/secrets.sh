#!/usr/bin/env bash
# W2: the Rust supervisor's task log masks connection passwords/extras, sensitive variables and
# MaskSecret values in stdout, structured logs and exception tracebacks (including multiline).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

BASE="http://localhost:8080"
REST="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
VARIABLE_SECRET="variable-super-secret-123"
CONN_PASSWORD="connection-password-456"
CONN_EXTRA="connection-extra-secret-789"
MULTILINE_1="masked-multiline-secret-line1"
MULTILINE_2="masked-multiline-secret-line2"
psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

cp harness/worker/fixtures/secret_mask.py dags/
cleanup() {
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
  pkill -f airflow-execution 2>/dev/null || true
  rm -f dags/secret_mask.py
  $COMPOSE start airflow-worker >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d "{\"key\":\"secret_password\",\"value\":\"$VARIABLE_SECRET\",\"description\":\"harness\"}" \
  "$BASE/api/v2/variables"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d "{\"connection_id\":\"secret_conn\",\"conn_type\":\"http\",\"host\":\"example.com\",\"login\":\"user\",\"password\":\"$CONN_PASSWORD\",\"extra\":\"{\\\"token\\\":\\\"$CONN_EXTRA\\\"}\"}" \
  "$BASE/api/v2/connections"

for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from dag where dag_id='secret_mask'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id='secret_mask'")" = "1" ] || {
  echo "the dag-processor did not pick up secret_mask" >&2
  exit 1
}
psql_q "update dag set is_paused = false where dag_id = 'secret_mask'" >/dev/null

pkill -f airflow-execution 2>/dev/null || true
pkill -f "target/debug/airflow-worker" 2>/dev/null || true
$COMPOSE stop airflow-worker >/dev/null
(sh scripts/run-rust-execution.sh > /tmp/worker-secrets-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || { echo "the native Execution API did not start" >&2; exit 1; }

(AIRFLOW_HOME="$HOME_DIR" \
  AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
  AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
  AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:18093/execution/" \
  RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
  RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
  RUST_WORKER_CONCURRENCY=1 \
  target/debug/airflow-worker > /tmp/worker-secrets.log 2>&1 &)
sleep 2

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"secret_run_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/secret_mask/dagRuns"
state=""
for _ in $(seq 1 120); do
  state=$(psql_q "select coalesce(state, '') from task_instance where dag_id='secret_mask' and run_id='secret_run_1' and task_id='leak'")
  case "$state" in failed|success) break ;; esac
  sleep 1
done
[ "$state" = "failed" ] || { echo "secret_mask task did not finish failed ($state)" >&2; exit 1; }

log_file="$HOME_DIR/logs/dag_id=secret_mask/run_id=secret_run_1/task_id=leak/attempt=1.log"
for _ in $(seq 1 20); do [ -s "$log_file" ] && break; sleep 0.5; done
[ -s "$log_file" ] || { echo "task log file was not created: $log_file" >&2; exit 1; }

if grep -Fq -e "$VARIABLE_SECRET" -e "$CONN_PASSWORD" -e "$CONN_EXTRA" -e "$MULTILINE_1" -e "$MULTILINE_2" "$log_file"; then
  echo "a secret leaked into the task log" >&2
  grep -F -e "$VARIABLE_SECRET" -e "$CONN_PASSWORD" -e "$CONN_EXTRA" -e "$MULTILINE_1" -e "$MULTILINE_2" "$log_file" >&2
  exit 1
fi
grep -Fq '***' "$log_file" || { echo "the task log has no masked marker" >&2; exit 1; }
echo "TASK LOG SECRETS MASKED"
