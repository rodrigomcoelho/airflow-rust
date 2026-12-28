#!/usr/bin/env bash
# The scheduler's task callback: a task whose worker stops heartbeating is failed by the scheduler
# and its `on_failure_callback` runs in the dag-processor.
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
  pkill -f "airflow-triggerer" 2>/dev/null || true
  pkill -f "airflow-execution" 2>/dev/null || true
  (sh scripts/run-rust-execution.sh > /tmp/task-callback-execution.log 2>&1 &)
  for _ in $(seq 1 30); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  (sh scripts/run-rust-scheduler.sh > /tmp/task-callback-scheduler.log 2>&1 &)
  (RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    target/debug/airflow-worker > /tmp/task-callback-worker.log 2>&1 &)
  (sh scripts/run-rust-triggerer.sh > /tmp/task-callback-triggerer.log 2>&1 &)
  sleep 3
fi

rm -f logs/task_callback_probe.txt
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"task_callback_1","logical_date":"2026-11-22T00:00:00Z"}' \
  "$BASE/api/v2/dags/task_callback_probe/dagRuns"
for _ in $(seq 1 60); do
  [ "$(psql_q "select coalesce(state, '-') from task_instance where dag_id = 'task_callback_probe' and run_id = 'task_callback_1' and task_id = 'hang'")" = "running" ] && break
  sleep 2
done
[ "$(psql_q "select coalesce(state, '-') from task_instance where dag_id = 'task_callback_probe' and run_id = 'task_callback_1' and task_id = 'hang'")" = "running" ] || {
  echo "the task did not reach running" >&2
  exit 1
}

if [ "$MODE" = "--rust" ]; then
  # The worker must vanish: a warm shutdown waits for the task and reports its exit itself.
  pkill -KILL -f "airflow-worker" 2>/dev/null || true
  docker ps -q --filter "name=airflow-original-airflow-worker-run" | xargs -r docker stop >/dev/null 2>&1 || true
else
  $COMPOSE stop airflow-worker >/dev/null
fi
JOB=$(psql_q "select max(id) from job where job_type = 'SchedulerJob' and state = 'running'")
[ -n "$JOB" ] || { echo "no running scheduler job" >&2; exit 1; }
psql_q "update task_instance
           set last_heartbeat_at = now() - interval '400 seconds', queued_by_job_id = $JOB
         where dag_id = 'task_callback_probe' and run_id = 'task_callback_1' and task_id = 'hang'" >/dev/null

for _ in $(seq 1 90); do
  [ "$(psql_q "select coalesce(state, '-') from task_instance where dag_id = 'task_callback_probe' and run_id = 'task_callback_1' and task_id = 'hang'")" = "failed" ] && break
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

# The scheduler finishes the run in a later loop than the one that fails the task, so the callback
# can run first.
run_state() { psql_q "select state from dag_run where dag_id = 'task_callback_probe' and run_id = 'task_callback_1'"; }
for _ in $(seq 1 60); do
  case "$(run_state)" in success|failed) break ;; esac
  sleep 1
done
case "$(run_state)" in
  success|failed) ;;
  *) echo "the run did not finish: state [$(run_state)]" >&2; exit 1 ;;
esac

printf '### callback\n'
cat logs/task_callback_probe.txt 2>/dev/null || echo missing
printf '### ti\n'
psql_q "select state from task_instance where dag_id = 'task_callback_probe' and run_id = 'task_callback_1' and task_id = 'hang'"
printf '### run\n'
run_state
printf '### rows\n'
psql_q "select count(*) from callback where type = 'dag_processor'"
