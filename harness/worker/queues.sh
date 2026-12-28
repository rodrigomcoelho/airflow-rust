#!/usr/bin/env bash
# Task queue routing A/B (PR1): the scheduler publishes each task to its own queue, the frame
# routing_key follows it, and the native worker consumes a comma-delimited queue list via
# `airflow celery worker -q a,b`, `[operators] default_queue`, and RUST_WORKER_QUEUE.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
WORKER_PIDS=()

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

cleanup() {
  # macOS bash 3.2 errors on "${arr[@]}" when the array is empty under `set -u`.
  for pid in ${WORKER_PIDS[@]+"${WORKER_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow celery worker"
  kill_own "target/debug/airflow-scheduler"
  kill_own "target/debug/airflow-execution"
  rm -f dags/worker_queues.py
  $COMPOSE start airflow-scheduler airflow-worker airflow-dag-processor >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT

cp harness/worker/fixtures/queues.py dags/worker_queues.py
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id in ('worker_queues', 'worker_queue_config')")" = "2" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id in ('worker_queues', 'worker_queue_config')")" = "2" ] || {
  echo "the dag-processor did not pick up the queue fixtures" >&2
  exit 1
}
psql_q "update dag set is_paused = false where dag_id in ('worker_queues', 'worker_queue_config')" >/dev/null

$COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
kill_own "target/debug/airflow-scheduler"
kill_own "target/debug/airflow-execution"
kill_own "target/debug/airflow-worker"
(sh scripts/run-rust-execution.sh > /tmp/worker-queues-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || { echo "the native Execution API did not start" >&2; exit 1; }
(sh scripts/run-rust-scheduler.sh > /tmp/worker-queues-scheduler.log 2>&1 &)
sleep 2

redis_cli DEL sc1_queue_a sc1_queue_b sc1_queue_cfg default >/dev/null

submit() {
  local dag="$1" run="$2" logical="$3"
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
}

wait_state() {
  local dag="$1" run="$2" expected="$3" state=""
  for _ in $(seq 1 180); do
    state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = '$dag' and run_id = '$run'")
    [ "$state" = "$expected" ] && return 0
    sleep 1
  done
  echo "$dag/$run did not reach $expected (state=${state:-missing})" >&2
  return 1
}

# Run with `&` only: exec makes $! the process started, not a subshell that leaves it orphaned.
worker_env() {
  AIRFLOW_HOME="$HOME_DIR" \
  AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
  AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
  AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:18093/execution/" \
  RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
  RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
  RUST_WORKER_CONCURRENCY=2 \
  exec env -u RUST_WORKER_QUEUE "$@"
}

# 1. Native scheduler routes each TI to its own queue; the frame routing_key follows it.
submit worker_queues queue_run_1 2026-11-19T00:00:00Z
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='worker_queues' and run_id='queue_run_1' and state='queued'")" = "2" ] && break
  sleep 1
done
[ "$(psql_q "select count(*) from task_instance where dag_id='worker_queues' and run_id='queue_run_1' and state='queued'")" = "2" ] || {
  echo "scheduler did not queue both queue tasks" >&2
  tail -30 /tmp/worker-queues-scheduler.log >&2
  exit 1
}
[ "$(redis_cli LLEN sc1_queue_a)" = "1" ] || { echo "sc1_queue_a was not published" >&2; exit 1; }
[ "$(redis_cli LLEN sc1_queue_b)" = "1" ] || { echo "sc1_queue_b was not published" >&2; exit 1; }
[ "$(redis_cli LLEN default)" = "0" ] || { echo "a custom-queue task was published to default" >&2; exit 1; }
redis_cli LINDEX sc1_queue_a 0 > /tmp/worker-queues-a.json
redis_cli LINDEX sc1_queue_b 0 > /tmp/worker-queues-b.json
.venv/bin/python - /tmp/worker-queues-a.json /tmp/worker-queues-b.json <<'PY'
import base64, json, sys

expected = [
    ("sc1_queue_a", "on_a", sys.argv[1]),
    ("sc1_queue_b", "on_b", sys.argv[2]),
]
for queue, task_id, path in expected:
    frame = json.load(open(path, encoding="utf-8"))
    routing = frame["properties"]["delivery_info"]["routing_key"]
    assert routing == queue, f"frame routing_key {routing!r} != {queue!r}"
    body = json.loads(base64.b64decode(frame["body"]))
    workload = json.loads(body[0][0])
    assert workload["ti"]["queue"] == queue, workload["ti"]["queue"]
    assert workload["ti"]["task_id"] == task_id, workload["ti"]["task_id"]
print("frames route by task queue")
PY

# 2. `airflow celery worker -q a,b` serves both queues with one worker.
worker_env env AIRFLOW_WORKER_BIN="$PWD/target/debug/airflow-worker" \
  target/debug/airflow celery worker -q sc1_queue_a,sc1_queue_b \
  > /tmp/worker-queues-shim.log 2>&1 &
WORKER_PIDS+=("$!")
wait_state worker_queues queue_run_1 success
[ "$(psql_q "select string_agg(state || ':' || queue, ',' order by task_id) from task_instance where dag_id='worker_queues' and run_id='queue_run_1'")" = "success:sc1_queue_a,success:sc1_queue_b" ] || {
  echo "queued tasks did not finish on the multi-queue worker" >&2
  cat /tmp/worker-queues-shim.log >&2
  exit 1
}
grep -q "consuming sc1_queue_a,sc1_queue_b" /tmp/worker-queues-shim.log || {
  echo "the shim did not pass the full queue list to the native worker" >&2
  exit 1
}
kill ${WORKER_PIDS[@]+"${WORKER_PIDS[@]}"} 2>/dev/null || true
kill_own "target/debug/airflow-worker"
sleep 1

# 3. With no flag/env, the worker serves `[operators] default_queue`.
submit worker_queue_config queue_run_cfg 2026-11-19T00:00:00Z
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='worker_queue_config' and run_id='queue_run_cfg' and state='queued'")" = "1" ] && break
  sleep 1
done
worker_env env AIRFLOW__OPERATORS__DEFAULT_QUEUE=sc1_queue_cfg target/debug/airflow-worker \
  > /tmp/worker-queues-config.log 2>&1 &
WORKER_PIDS+=("$!")
wait_state worker_queue_config queue_run_cfg success
grep -q "slot(s) on sc1_queue_cfg" /tmp/worker-queues-config.log || {
  echo "the worker did not follow [operators] default_queue" >&2
  cat /tmp/worker-queues-config.log >&2
  exit 1
}
kill ${WORKER_PIDS[@]+"${WORKER_PIDS[@]}"} 2>/dev/null || true
kill_own "target/debug/airflow-worker"
sleep 1

# 4. The legacy RUST_WORKER_QUEUE override still works (alone and as a single queue).
submit worker_queue_config queue_run_env 2026-11-20T00:00:00Z
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='worker_queue_config' and run_id='queue_run_env' and state='queued'")" = "1" ] && break
  sleep 1
done
worker_env env RUST_WORKER_QUEUE=sc1_queue_cfg target/debug/airflow-worker \
  > /tmp/worker-queues-env.log 2>&1 &
WORKER_PIDS+=("$!")
wait_state worker_queue_config queue_run_env success
grep -q "slot(s) on sc1_queue_cfg" /tmp/worker-queues-env.log || {
  echo "RUST_WORKER_QUEUE was not followed" >&2
  cat /tmp/worker-queues-env.log >&2
  exit 1
}

# 5. The published workload carries the run's bundle version and manifest, never the Dag row's:
#    a pinned run ships its created version's version_data, an unpinned one ships null.
kill_own "target/debug/airflow-scheduler"
# The dag processor keeps parsing in the reference stack: write_dag refreshes the bundle
# metadata of an unchanged Dag in place, which would undo the pin below. Cleanup starts it.
$COMPOSE stop airflow-dag-processor >/dev/null 2>&1 || true
sleep 1
VERSION_ID=$(psql_q "select v.id from dag_version v where v.dag_id = 'worker_queues' order by v.version_number desc limit 1")
psql_q "update dag_version set bundle_version = 'pinned-v', version_data = '{\"files\": [\"queues.py\"]}'::json where id = '$VERSION_ID'::uuid" >/dev/null
submit worker_queues bundle_pinned 2026-11-21T00:00:00Z
submit worker_queues bundle_unpinned 2026-11-22T00:00:00Z
psql_q "update dag_run set bundle_version = 'pinned-v' where dag_id = 'worker_queues' and run_id = 'bundle_pinned'" >/dev/null
psql_q "update dag_run set bundle_version = null where dag_id = 'worker_queues' and run_id = 'bundle_unpinned'" >/dev/null
# A rewritten version row would make the failure below say why, not only that a value is None.
PINNED_VERSION=$(psql_q "select created_dag_version_id from dag_run where dag_id = 'worker_queues' and run_id = 'bundle_pinned'")
[ "$PINNED_VERSION" = "$VERSION_ID" ] || {
  echo "bundle_pinned was created on version '$PINNED_VERSION', not the pinned '$VERSION_ID'" >&2
  exit 1
}
# write_dag refreshes the row in place, so the id alone would not show it: read the row back.
PINNED_ROW=$(psql_q "select coalesce(bundle_version, 'null') || '|' || (version_data is not null) from dag_version where id = '$VERSION_ID'::uuid")
[ "$PINNED_ROW" = "pinned-v|true" ] || {
  echo "the pinned version row was rewritten: '$PINNED_ROW'" >&2
  exit 1
}
redis_cli DEL sc1_queue_a >/dev/null
(sh scripts/run-rust-scheduler.sh > /tmp/worker-queues-bundle.log 2>&1 &)
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='worker_queues' and run_id in ('bundle_pinned','bundle_unpinned') and state='queued'")" = "4" ] && break
  sleep 1
done
[ "$(psql_q "select count(*) from task_instance where dag_id='worker_queues' and run_id in ('bundle_pinned','bundle_unpinned') and state='queued'")" = "4" ] || {
  echo "the scheduler did not queue the bundle runs" >&2
  tail -30 /tmp/worker-queues-bundle.log >&2
  exit 1
}
redis_cli LRANGE sc1_queue_a 0 -1 > /tmp/worker-queues-bundle-a.txt
.venv/bin/python - /tmp/worker-queues-bundle-a.txt <<'PY'
import base64, json, sys

seen = {}
for line in open(sys.argv[1], encoding="utf-8"):
    if not line.strip():
        continue
    frame = json.loads(line)
    body = json.loads(base64.b64decode(frame["body"]))
    workload = json.loads(body[0][0])
    seen[workload["ti"]["run_id"]] = workload["bundle_info"]
assert seen["bundle_pinned"]["version"] == "pinned-v", seen
assert seen["bundle_pinned"]["version_data"] == {"files": ["queues.py"]}, seen
assert seen["bundle_unpinned"]["version"] is None, seen
assert seen["bundle_unpinned"]["version_data"] is None, seen
print("the workload carries the run bundle")
PY

echo "QUEUE ROUTING MATCHES"
