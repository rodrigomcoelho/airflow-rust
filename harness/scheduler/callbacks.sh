#!/usr/bin/env bash
# The scheduler's DAG callback creation: a finished run with `on_success_callback` leaves a
# `callback` row, and the dag-processor executes it. The original stack and the all-native one
# (scheduler + worker + Execution API + triggerer + dag-processor) must produce the same context.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
WORK=""
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
cleanup() {
  pkill -f "airflow-scheduler" 2>/dev/null || true
  pkill -f "airflow-worker" 2>/dev/null || true
  pkill -f "airflow-triggerer" 2>/dev/null || true
  pkill -f "airflow-execution" 2>/dev/null || true
  pkill -f "airflow-dagproc" 2>/dev/null || true
  [ -n "$WORK" ] && rm -rf "$WORK"
  rm -f dags/callback_creation_probe.py logs/callback_creation.txt
  $COMPOSE start airflow-scheduler airflow-worker airflow-triggerer airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

# The probe must exist before the reset: the restarted dag-processor parses it with the seed.
cp harness/scheduler/fixtures/callback_creation_probe.py dags/callback_creation_probe.py
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'callback_creation_probe'")" = "1" ] && break
  sleep 2
done

if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-scheduler airflow-worker airflow-triggerer airflow-dag-processor >/dev/null 2>&1 || true
  pkill -f "airflow-scheduler" 2>/dev/null || true
  pkill -f "airflow-worker" 2>/dev/null || true
  pkill -f "airflow-triggerer" 2>/dev/null || true
  pkill -f "airflow-execution" 2>/dev/null || true
  (sh scripts/run-rust-execution.sh > /tmp/callback-creation-execution.log 2>&1 &)
  for _ in $(seq 1 30); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  (sh scripts/run-rust-scheduler.sh > /tmp/callback-creation-scheduler.log 2>&1 &)
  (RUST_WORKER_EXECUTION_URL="http://host.docker.internal:18093/execution/" \
    target/debug/airflow-worker > /tmp/callback-creation-worker.log 2>&1 &)
  (sh scripts/run-rust-triggerer.sh > /tmp/callback-creation-triggerer.log 2>&1 &)
  sleep 3
fi

rm -f logs/callback_creation.txt
curl -sS -o /dev/null -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' "$BASE/api/v2/dags/callback_creation_probe"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"callback_creation_1","logical_date":"2026-11-22T00:00:00Z"}' \
  "$BASE/api/v2/dags/callback_creation_probe/dagRuns"

for _ in $(seq 1 90); do
  state=$(psql_q "select state from dag_run where dag_id = 'callback_creation_probe' and run_id = 'callback_creation_1'")
  if [ "$state" = "success" ] || [ "$state" = "failed" ]; then break; fi
  sleep 2
done
if [ "$MODE" = "--rust" ]; then
  # The row exists once the scheduler's `update_run_state` ran; one dag-processor pass claims it.
  WORK="$(mktemp -d "$(pwd)/harness/scheduler/.callbacks.XXXXXX")"
  ROOTS_MAP="$(sh harness/lib/dagproc-roots.sh "$WORK/roots")"
  (RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
    RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw --entrypoint python3.13 airflow-dag-processor /scripts/dagproc_child.py" \
    RUST_DAGPROC_WORKDIR="$WORK" \
    RUST_DAGPROC_CHILD_WORK=/work \
    target/debug/airflow-dagproc --num-runs 1 > /tmp/callback-creation-dagproc.log 2>&1 &)
fi
for _ in $(seq 1 120); do
  [ -f logs/callback_creation.txt ] && break
  sleep 2
done

printf '### callback\n'
cat logs/callback_creation.txt 2>/dev/null || echo missing
printf '### run\n'
psql_q "select state from dag_run where dag_id = 'callback_creation_probe' and run_id = 'callback_creation_1'"
printf '### rows\n'
psql_q "select count(*) from callback where type = 'dag_processor'"
