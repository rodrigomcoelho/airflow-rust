#!/usr/bin/env bash
# Row TC: task-instance effective settings on run creation (plain, decorated, stub and mapped
# tasks; API and scheduled runs; with and without `client_defaults`; pickled executor_config;
# scheduler readiness/retry deadlines from effective fields; unsupported executor_config proxy;
# mapped retry proof). Same driver for the reference api-server/scheduler/worker and the Rust ones.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/task-instance-settings-fallback.log"
RUST_SCHED_PID=""
RUST_EXEC_PID=""
RUST_WORKER_PID=""
HOME_DIR=""
REST="$(cat .dev-token)"
PROBE="task_instance_settings_probe"
SCHED="task_instance_settings_scheduler"
RETRY="task_instance_settings_retry"
UNSUPPORTED="task_instance_settings_unsupported"

if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" \
    RUST_ORIGINAL_COMMAND=".venv/bin/python scripts/port-forward.py {port} 127.0.0.1 8080" \
    sh scripts/run-rust-server.sh > /tmp/task-instance-settings-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi

cleanup() {
  kill_own target/debug/run-original-stack
  kill_own target/debug/airflow-scheduler
  kill_own target/debug/airflow-execution
  kill_own target/debug/airflow-worker
  for pid in "$RUST_SCHED_PID" "$RUST_EXEC_PID" "$RUST_WORKER_PID"; do
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  [ -n "$HOME_DIR" ] && rm -rf "$HOME_DIR"
  rm -f dags/task_instance_settings_probe.py dags/task_instance_settings_retry.py \
    dags/task_instance_settings_scheduler.py dags/task_instance_settings_unsupported.py
  $COMPOSE start airflow-scheduler airflow-worker airflow-dag-processor airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT

NORMALIZE_PY='
import datetime, json, sys
from airflow.models.taskinstance import ExecutorConfigType
from sqlalchemy.dialects import postgresql

processor = ExecutorConfigType().result_processor(postgresql.dialect(), None)

def norm(value):
    if value is None:
        return ["None"]
    if isinstance(value, bool):
        return ["bool", value]
    if isinstance(value, int):
        return ["int", value]
    if isinstance(value, float):
        return ["float", repr(value)]
    if isinstance(value, str):
        return ["str", value]
    if isinstance(value, bytes):
        return ["bytes", value.hex()]
    if isinstance(value, datetime.datetime):
        return [type(value).__module__ + "." + type(value).__name__, value.isoformat()]
    if isinstance(value, datetime.timedelta):
        return ["datetime.timedelta", value.days, value.seconds, value.microseconds]
    if isinstance(value, tuple):
        return ["tuple", [norm(item) for item in value]]
    if isinstance(value, list):
        return ["list", [norm(item) for item in value]]
    if isinstance(value, (set, frozenset)):
        return [type(value).__name__, sorted(json.dumps(norm(item), sort_keys=True) for item in value)]
    if isinstance(value, dict):
        pairs = sorted(
            ([json.dumps(norm(k), sort_keys=True), norm(k), norm(v)] for k, v in value.items()),
            key=lambda item: item[0],
        )
        return ["dict", [[item[1], item[2]] for item in pairs]]
    if hasattr(value, "to_dict"):
        return [type(value).__module__ + "." + type(value).__name__, norm(value.to_dict())]
    return [type(value).__module__ + "." + type(value).__name__, str(value)]

for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue
    parts = line.split("|")
    hexed = parts[-1]
    if hexed:
        value = processor(bytes.fromhex(hexed))
        rendered = json.dumps(norm(value), sort_keys=True, separators=(",", ":"))
    else:
        rendered = "null"
    print("|".join(parts[:-1] + [rendered]))
'

dump_run() {
  local label="$1" dag_id="$2" run_id="$3"
  printf '### %s\n' "$label"
  # One line per distinct settings row: a mapped task has one placeholder row per task in the
  # native run creation and N region rows in the reference, so region_index is not compared
  # (SC2 owns mapped expansion).
  psql_q "select distinct task_id || '|' || max_tries || '|' || pool || '|' || pool_slots || '|' || queue || '|' || priority_weight || '|' || coalesce(executor, 'null') || '|' || operator || '|' || coalesce(custom_operator_name, 'null') || '|' || is_stub || '|' || coalesce(task_display_name, 'null') || '|' || encode(executor_config, 'hex')
            from task_instance
           where dag_id = '$dag_id' and run_id = '$run_id' and working_set
           order by 1" |
    $COMPOSE exec -T airflow-apiserver python3.13 -c "$NORMALIZE_PY"
}

trigger_run() {
  local dag_id="$1" run_id="$2" logical="${3:-2026-11-19T00:00:00Z}"
  local status
  status=$(curl -sS -o /tmp/task-instance-settings-trigger.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run_id\",\"logical_date\":\"$logical\"}" \
    "$BASE/api/v2/dags/$dag_id/dagRuns")
  [ "$status" = "200" ] || {
    echo "trigger $dag_id/$run_id failed with $status: $(cat /tmp/task-instance-settings-trigger.json)" >&2
    exit 1
  }
}

start_scheduler() {
  if [ "$MODE" = "--rust" ]; then
    sh scripts/run-rust-scheduler.sh > /tmp/task-instance-settings-scheduler.log 2>&1 &
    RUST_SCHED_PID=$!
  else
    $COMPOSE start airflow-scheduler >/dev/null
  fi
}

stop_scheduler() {
  if [ "$MODE" = "--rust" ]; then
    if [ -n "$RUST_SCHED_PID" ]; then
      kill "$RUST_SCHED_PID" 2>/dev/null || true
      wait "$RUST_SCHED_PID" 2>/dev/null || true
      RUST_SCHED_PID=""
    fi
  else
    $COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
  fi
}

show_scheduler_log() {
  if [ "$MODE" = "--rust" ]; then
    cat /tmp/task-instance-settings-scheduler.log 2>/dev/null | tail -60 >&2 || true
  else
    $COMPOSE logs --tail 80 airflow-scheduler >&2 2>/dev/null || true
  fi
}

make_due() {
  local dag_id="$1" logical="$2"
  psql_q "update dag
             set is_paused = false,
                 next_dagrun = '$logical'::timestamptz,
                 next_dagrun_data_interval_start = '$logical'::timestamptz,
                 next_dagrun_data_interval_end = '$logical'::timestamptz,
                 next_dagrun_create_after = '$logical'::timestamptz
           where dag_id = '$dag_id'" >/dev/null
}

create_scheduled_run() {
  local label="$1" logical="$2"
  make_due "$PROBE" "$logical"
  local before after run_id="" tis=0
  before=$(psql_q "select count(*) from dag_run where dag_id = '$PROBE' and run_type = 'scheduled'")
  after="$before"
  start_scheduler
  for _ in $(seq 1 180); do
    after=$(psql_q "select count(*) from dag_run where dag_id = '$PROBE' and run_type = 'scheduled'")
    if [ "$after" -gt "$before" ]; then
      run_id=$(psql_q "select run_id from dag_run where dag_id = '$PROBE' and run_type = 'scheduled' order by id desc limit 1")
      tis=$(psql_q "select count(*) from task_instance where dag_id = '$PROBE' and run_id = '$run_id' and working_set")
      [ "$tis" -gt 0 ] && break
    fi
    sleep 1
  done
  stop_scheduler
  if [ -z "$run_id" ] || [ "$after" -le "$before" ] || [ "$tis" -eq 0 ]; then
    echo "the scheduler did not create the scheduled run (after=$after before=$before tis=$tis)" >&2
    show_scheduler_log
    psql_q "select dag_id || '|' || is_paused || '|' || is_stale || '|' || coalesce(next_dagrun::text,'null') || '|' || coalesce(next_dagrun_create_after::text,'null') from dag where dag_id = '$PROBE'" >&2 || true
    exit 1
  fi
  psql_q "update dag set is_paused = true where dag_id = '$PROBE'" >/dev/null
  dump_run "$label" "$PROBE" "$run_id"
}

ADD_VERSION_PY='
import importlib.util, json, sys
from airflow.sdk.bases.operator import OPERATOR_DEFAULTS
OPERATOR_DEFAULTS["retry_exponential_backoff"] = 1.5
from airflow.serialization.serialized_objects import DagSerialization
path, dag_id = sys.argv[1], sys.argv[2]
spec = importlib.util.spec_from_file_location("tc_client_defaults_version", path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
dag = next(v for v in vars(module).values() if getattr(v, "dag_id", None) == dag_id)
print("TC_JSON:" + json.dumps(DagSerialization.to_dict(dag)))
'

add_client_defaults_version() {
  local dag_id="$1" file="$2" version_id="$3" serialized_id="$4" version_number="$5" hash_char="$6"
  local data bundle
  data=$($COMPOSE exec -T \
    -e AIRFLOW__CORE__DEFAULT_TASK_RETRIES=3 \
    -e AIRFLOW__OPERATORS__DEFAULT_QUEUE=cfg_queue \
    -e AIRFLOW__CORE__DEFAULT_TASK_WEIGHT_RULE=upstream \
    -e AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY=77 \
    -e AIRFLOW__CORE__DEFAULT_TASK_EXECUTION_TIMEOUT=99 \
    airflow-apiserver python3.13 -c "$ADD_VERSION_PY" "/opt/airflow/dags/$file" "$dag_id" |
    sed -n 's/^TC_JSON://p')
  [ -n "$data" ] || { echo "failed to serialize the client_defaults version for $dag_id" >&2; exit 1; }
  bundle=$(psql_q "select bundle_name from dag where dag_id = '$dag_id'")
  {
    echo "insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, created_at, last_updated) values ('$version_id', $version_number, '$dag_id', '$bundle', null, now(), now());"
    printf "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id) values ('$serialized_id', '$dag_id', \$tcjson\$%s\$tcjson\$::jsonb, now(), now(), repeat('%s', 32), '$version_id');\n" "$data" "$hash_char"
  } > /tmp/task-instance-settings-v2.sql
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 < /tmp/task-instance-settings-v2.sql
  [ "$(psql_q "select data ? 'client_defaults' from serialized_dag where dag_id = '$dag_id' and dag_version_id = '$version_id'")" = "t" ] || {
    echo "the serialized client_defaults version was not stored for $dag_id" >&2
    exit 1
  }
}

setup_scheduler_states() {
  local run_a="$1" run_b="$2"
  psql_q "update task_instance
             set state = 'failed', end_date = '2026-11-19 00:20:00+00'
           where dag_id = '$SCHED' and run_id = '$run_a'
             and task_id in ('all_done_upstream', 'mapped_depends');
          update task_instance
             set state = 'success', end_date = '2026-11-19 00:20:00+00'
           where dag_id = '$SCHED' and run_id = '$run_a' and task_id = 'depends_upstream';
          update task_instance
             set state = 'up_for_retry', try_number = 3, retry_at = null,
                 end_date = '2030-01-01 00:00:00+00'
           where dag_id = '$SCHED' and run_id = '$run_a'
             and task_id in ('retry_outer', 'mapped_retry', 'retry_default');
          update task_instance
             set state = 'success', end_date = '2026-11-20 00:20:00+00'
           where dag_id = '$SCHED' and run_id = '$run_b' and task_id = 'depends_upstream';" >/dev/null
}

run_scheduler_states() {
  local version="$1" run_a="$2" run_b="$3"
  start_scheduler
  local ready="no"
  for _ in $(seq 1 90); do
    ready=$(psql_q "select case when
      (select count(*) from task_instance where dag_id = '$SCHED' and run_id = '$run_a'
         and task_id = 'mapped_all_done' and state in ('scheduled', 'queued')) = 1
      and (select count(*) from task_instance where dag_id = '$SCHED' and run_id = '$run_a'
         and task_id in ('retry_outer', 'mapped_retry', 'retry_default') and retry_at is not null) = 3
      and (select count(*) from task_instance where dag_id = '$SCHED' and run_id = '$run_b'
         and task_id = 'ready_canary' and state in ('scheduled', 'queued')) = 1
      then 'yes' else 'no' end")
    [ "$ready" = "yes" ] && break
    sleep 1
  done
  sleep 5
  stop_scheduler
  if [ "$ready" != "yes" ]; then
    echo "the scheduler did not reach the expected readiness state for $version" >&2
    show_scheduler_log
    exit 1
  fi
  printf '### scheduler-%s\n' "$version"
  psql_q "select run_id || '|' || task_id || '|' ||
                 case when state in ('scheduled', 'queued') then 'runnable'
                      when state is null then 'null' else state end || '|' ||
                 coalesce((extract(epoch from (retry_at - end_date)))::bigint::text, 'null')
            from task_instance
           where dag_id = '$SCHED'
             and ((run_id = '$run_a' and task_id in ('mapped_all_done', 'retry_outer', 'mapped_retry', 'retry_default'))
               or (run_id = '$run_b' and task_id in ('mapped_depends', 'ready_canary')))
           order by run_id, task_id"
}

sh scripts/db-reset.sh >/dev/null
rm -f dags/task_instance_settings_probe.py dags/task_instance_settings_retry.py \
  dags/task_instance_settings_scheduler.py dags/task_instance_settings_unsupported.py
cp harness/api/fixtures/task_instance_settings_probe.py dags/task_instance_settings_probe.py
cp harness/api/fixtures/task_instance_settings_retry.py dags/task_instance_settings_retry.py
cp harness/api/fixtures/task_instance_settings_scheduler.py dags/task_instance_settings_scheduler.py
cp harness/api/fixtures/task_instance_settings_unsupported.py dags/task_instance_settings_unsupported.py
for _ in $(seq 1 60); do
  $COMPOSE exec -T airflow-dag-processor airflow dags reserialize >/dev/null 2>&1 || true
  [ "$(psql_q "select count(*) from dag where dag_id in ('$PROBE', '$RETRY', '$SCHED', '$UNSUPPORTED')")" = "4" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id in ('$PROBE', '$RETRY', '$SCHED', '$UNSUPPORTED')")" = "4" ] || {
  echo "the task instance settings fixtures were not parsed" >&2
  psql_q "select dag_id || '|' || coalesce(stacktrace, '') from import_error" >&2 || true
  exit 1
}
$COMPOSE stop airflow-scheduler airflow-worker airflow-dag-processor >/dev/null 2>&1 || true
psql_q "update dag set is_paused = false where dag_id in ('$PROBE', '$RETRY', '$SCHED')" >/dev/null

trigger_run "$PROBE" settings_default_1 2026-11-19T00:00:00Z
dump_run api-default "$PROBE" settings_default_1
printf '### task-instance-read\n'
for task in plain_json plain_set; do
  code=$(curl -sS -o /tmp/task-instance-settings-read.json -w '%{http_code}' \
    -H "Authorization: Bearer $REST" \
    "$BASE/api/v2/dags/$PROBE/dagRuns/settings_default_1/taskInstances/$task")
  rendered=$(.venv/bin/python -c 'import json,sys; print(json.load(sys.stdin).get("executor_config"))' \
    < /tmp/task-instance-settings-read.json)
  if [ "$task" = "plain_json" ]; then
    echo "$task=$code|$rendered"
  else
    echo "$task=$code"
    if [ "$MODE" = "--rust" ] && [ "$rendered" != "{}" ]; then
      echo "object executor_config must keep the {} reader fallback, got: $rendered" >&2
      exit 1
    fi
  fi
done
create_scheduled_run schedule-default '2026-11-20 00:00:00+00'

trigger_run "$SCHED" sched_v1_a 2026-11-19T00:00:00Z
trigger_run "$SCHED" sched_v1_b 2026-11-20T00:00:00Z
setup_scheduler_states sched_v1_a sched_v1_b
run_scheduler_states v1 sched_v1_a sched_v1_b

add_client_defaults_version "$PROBE" task_instance_settings_probe.py \
  10000000-0000-4000-8000-0000000000c2 20000000-0000-4000-8000-0000000000c2 2 c
add_client_defaults_version "$SCHED" task_instance_settings_scheduler.py \
  10000000-0000-4000-8000-0000000000c3 20000000-0000-4000-8000-0000000000c3 2 d

trigger_run "$PROBE" settings_cfg_1 2026-11-21T00:00:00Z
dump_run api-config-defaults "$PROBE" settings_cfg_1
create_scheduled_run schedule-config-defaults '2026-11-22 00:00:00+00'

trigger_run "$SCHED" sched_v2_a 2026-11-21T00:00:00Z
trigger_run "$SCHED" sched_v2_b 2026-11-22T00:00:00Z
setup_scheduler_states sched_v2_a sched_v2_b
run_scheduler_states v2 sched_v2_a sched_v2_b

printf '### unsupported-executor-config\n'
status=$(curl -sS -o /tmp/task-instance-settings-unsupported.json -w '%{http_code}' -X POST \
  -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"unsupported_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/$UNSUPPORTED/dagRuns")
echo "status=$status"
[ "$status" = "200" ] || {
  echo "the unsupported executor_config trigger failed with $status: $(cat /tmp/task-instance-settings-unsupported.json)" >&2
  exit 1
}
dump_run unsupported-executor-config "$UNSUPPORTED" unsupported_1
if [ "$MODE" = "--rust" ]; then
  grep -Eq '^POST /api/v2/dags/task_instance_settings_unsupported/dagRuns([?]|$)' "$FALLBACK_LOG" || {
    echo "the unsupported executor_config trigger did not proxy before writing:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  }
fi

trigger_run "$RETRY" retry_1 2026-11-19T00:00:00Z
psql_q "update dag_run set state = 'success', end_date = now()
          where dag_id in ('$PROBE', '$SCHED', '$UNSUPPORTED')
            and state not in ('success', 'failed');
        update dag set is_paused = true where dag_id in ('$PROBE', '$SCHED');" >/dev/null
$COMPOSE exec -T redis redis-cli FLUSHDB >/dev/null

if [ "$MODE" = "--rust" ]; then
  make_due "$UNSUPPORTED" '2026-11-20 00:00:00+00'
  HOME_DIR="$(mktemp -d)"
  sh scripts/run-rust-execution.sh > /tmp/task-instance-settings-execution.log 2>&1 &
  RUST_EXEC_PID=$!
  for _ in $(seq 1 30); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the native execution API did not become healthy" >&2; exit 1; }
  sh scripts/run-rust-scheduler.sh > /tmp/task-instance-settings-scheduler.log 2>&1 &
  RUST_SCHED_PID=$!
  AIRFLOW_HOME="$HOME_DIR" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    target/debug/airflow-worker > /tmp/task-instance-settings-worker.log 2>&1 &
  RUST_WORKER_PID=$!
else
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null
fi

state=""
for _ in $(seq 1 240); do
  state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = '$RETRY' and run_id = 'retry_1'")
  if [ "$MODE" = "--rust" ] && [ "$state" = "success" ] &&
     grep -q 'task_instance_settings_unsupported' /tmp/task-instance-settings-scheduler.log 2>/dev/null; then
    break
  fi
  if [ "$MODE" != "--rust" ] && { [ "$state" = "success" ] || [ "$state" = "failed" ]; }; then
    break
  fi
  sleep 1
done
if [ "$MODE" = "--rust" ]; then
  stop_scheduler
  for pid in "$RUST_WORKER_PID" "$RUST_EXEC_PID"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  RUST_WORKER_PID=""
  RUST_EXEC_PID=""
else
  $COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
fi
echo "### retry"
psql_q "select task_id || '|' || try_number || '|' || coalesce(state, 'null') || '|' || max_tries || '|' || pool || '|' || queue || '|' || operator || '|' || coalesce(custom_operator_name, 'null')
          from task_instance
         where dag_id = '$RETRY' and run_id = 'retry_1' and working_set
         order by task_id, region_index"
[ "$state" = "success" ] || {
  echo "the retry run ended in '$state'" >&2
  if [ "$MODE" = "--rust" ]; then
    tail -80 /tmp/task-instance-settings-scheduler.log >&2 2>/dev/null || true
    tail -80 /tmp/task-instance-settings-worker.log >&2 2>/dev/null || true
    tail -80 /tmp/task-instance-settings-execution.log >&2 2>/dev/null || true
  else
    $COMPOSE logs --tail 80 airflow-scheduler airflow-worker >&2 2>/dev/null || true
  fi
  exit 1
}

if [ "$MODE" = "--rust" ]; then
  grep -q 'task_instance_settings_unsupported' /tmp/task-instance-settings-scheduler.log &&
    grep -q 'task unsupported' /tmp/task-instance-settings-scheduler.log &&
    grep -q 'relativedelta' /tmp/task-instance-settings-scheduler.log || {
      echo "the scheduler did not log the unsupported executor_config error" >&2
      tail -80 /tmp/task-instance-settings-scheduler.log >&2 2>/dev/null || true
      exit 1
    }
  [ "$(psql_q "select count(*) from dag_run where dag_id = '$UNSUPPORTED' and run_type = 'scheduled'")" = "0" ] || {
    echo "the scheduler created a run for the unsupported executor_config dag" >&2
    exit 1
  }
  if grep -q 'POST /api/v2/dags/task_instance_settings_probe/dagRuns' "$FALLBACK_LOG"; then
    echo "the task instance settings trigger fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi
