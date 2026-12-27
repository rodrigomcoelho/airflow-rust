#!/usr/bin/env bash
# A task stuck in queued: the scheduler revokes it from the workers and requeues it twice, then
# fails it, and its `on_failure_callback` runs in the dag-processor. The only worker consumes
# another queue, so the task stays queued while the worker still receives the revocations.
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
  docker ps -q --filter "name=airflow-original-airflow-worker-run" | xargs -r docker stop >/dev/null 2>&1 || true
  [ -n "$WORK" ] && rm -rf "$WORK"
  rm -f dags/task_callback_probe.py logs/task_callback_probe.txt
  $COMPOSE start airflow-scheduler airflow-worker airflow-triggerer airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

cp harness/scheduler/fixtures/task_callback_probe.py dags/task_callback_probe.py
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'task_callback_probe'")" = "1" ] && break
  sleep 2
done
curl -sS -o /dev/null -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' "$BASE/api/v2/dags/task_callback_probe"

if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-scheduler airflow-worker airflow-triggerer airflow-dag-processor >/dev/null 2>&1 || true
  pkill -f "airflow-scheduler" 2>/dev/null || true
  pkill -f "airflow-worker" 2>/dev/null || true
  (sh scripts/run-rust-scheduler.sh > /tmp/stuck-queued-scheduler.log 2>&1 &)
  (RUST_WORKER_QUEUE=idle target/debug/airflow-worker > /tmp/stuck-queued-worker.log 2>&1 &)
else
  $COMPOSE stop airflow-worker >/dev/null
  $COMPOSE run -d --no-deps airflow-worker celery worker -q idle >/dev/null
fi
sleep 20

rm -f logs/task_callback_probe.txt
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"stuck_1","logical_date":"2026-11-22T00:00:00Z"}' \
  "$BASE/api/v2/dags/task_callback_probe/dagRuns"
TI="dag_id = 'task_callback_probe' and run_id = 'stuck_1' and task_id = 'hang'"
state() { psql_q "select coalesce(state, '-') from task_instance where $TI and working_set"; }
events() { psql_q "select count(*) from log where dag_id = 'task_callback_probe' and event = '$1'"; }
# Wait for `$1` requeues and the task queued again, then make that attempt look old.
age() {
  for _ in $(seq 1 150); do
    [ "$(events 'stuck in queued reschedule')" = "$1" ] && [ "$(state)" = "queued" ] && break
    sleep 2
  done
  [ "$(state)" = "queued" ] || { echo "not queued after $1 requeues: $(state)" >&2; exit 1; }
  psql_q "update task_instance set queued_dttm = now() - interval '700 seconds' where $TI and working_set" >/dev/null
}
age 0
age 1
age 2
# The reference checks for stuck tasks every 120 seconds.
for _ in $(seq 1 150); do
  [ "$(state)" = "failed" ] && break
  sleep 2
done

if [ "$MODE" = "--rust" ]; then
  for _ in $(seq 1 30); do
    [ "$(psql_q "select count(*) from callback where type = 'dag_processor'")" = "1" ] && break
    sleep 2
  done
  WORK="$(mktemp -d "$(pwd)/harness/scheduler/.task-callbacks.XXXXXX")"
  ROOTS_MAP="$(sh harness/lib/dagproc-roots.sh "$WORK/roots")"
  (RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
    RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw --entrypoint python3.13 airflow-dag-processor /scripts/dagproc_child.py" \
    RUST_DAGPROC_WORKDIR="$WORK" \
    RUST_DAGPROC_CHILD_WORK=/work \
    target/debug/airflow-dagproc --num-runs 1 > /tmp/task-callback-dagproc.log 2>&1 &)
fi

for _ in $(seq 1 120); do
  [ -f logs/task_callback_probe.txt ] && break
  sleep 2
done

printf '### callback\n'
cat logs/task_callback_probe.txt 2>/dev/null || echo missing
printf '### ti\n'
psql_q "select state, try_number from task_instance where $TI and working_set"
printf '### run\n'
psql_q "select state from dag_run where dag_id = 'task_callback_probe' and run_id = 'stuck_1'"
printf '### events\n'
psql_q "select event, count(*) from log where dag_id = 'task_callback_probe' and event like 'stuck in queued%' group by 1 order by 1"
printf '### revoked by the worker\n'
psql_q "select count(*) from celery_taskmeta where status = 'REVOKED'"
