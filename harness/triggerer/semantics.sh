#!/usr/bin/env bash
# Triggerer semantics A/B on the shared reference stack: multi-event, timeout, user cancel and
# SIGTERM. Assumes harness/triggerer/run.sh already started the triggerer for this mode.
set -euo pipefail
trap 'echo "$0: line $LINENO failed: $BASH_COMMAND" >&2' ERR
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
TRIGGERER_PID="${2:-}"
BASE="${BASE:-http://localhost:8080}"
# The base log folder of the triggerer under test: the reference stack's mounted ./logs, or
# the native triggerer's isolated folder (run.sh exports both).
LOG_BASE="${TRIGGERER_LOG_BASE:-$PWD/logs}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
TOKEN="$(cat .dev-token)"
MARKERS="$PWD/logs/trigger_fixture/markers.log"
mkdir -p "$PWD/logs/trigger_fixture"

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
api() { curl -fsS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' "$@"; }
has() { [ -f "$MARKERS" ] && grep -qx "$1" "$MARKERS"; }
count() { [ -f "$MARKERS" ] && grep -c "^$1" "$MARKERS" || true; }
yes_no() { if "$@" >/dev/null 2>&1; then echo yes; else echo no; fi; }
# 3.4.1 never runs a success callback requested by a triggerer: the dag processor logs one
# "not a failure callback" warning per request instead.
dag_warning() {
  $COMPOSE logs airflow-dag-processor 2>/dev/null \
    | grep "Task callback requested but is not a failure callback" | grep -c "$1" || true
}
# The trigger log file of a task: <rendered task log path>.trigger.<job id>.log of the
# triggerer under test (the shared folder keeps files of other runs).
log_file() {
  local job_id
  job_id=$(psql_q "select id from job where job_type = 'TriggererJob' and state = 'running' order by id desc limit 1")
  find "$LOG_BASE" -type f -name "*.trigger.$job_id.log" -path "*task_id=$1*" 2>/dev/null | head -1
}
# The structured lines of that file whose event starts with a prefix, normalized to the fields
# that must match the reference (the timestamp and ids are per run).
log_lines() {
  [ -n "$1" ] && .venv/bin/python - "$1" "$2" <<'PY'
import json, sys
path, prefix = sys.argv[1], sys.argv[2]
for line in open(path, errors="replace"):
    try:
        event = json.loads(line)
    except ValueError:
        continue
    name = str(event.get("event", ""))
    if name.startswith(prefix):
        print("log-line:", name, "level=" + str(event.get("level")))
PY
}

for _ in $(seq 1 90); do
  [ "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "$BASE/api/v2/dags/trigger_semantics")" = "200" ] && break
  sleep 1
done
code=$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "$BASE/api/v2/dags/trigger_semantics")
[ "$code" = "200" ] || { echo "trigger_semantics DAG not available (HTTP $code)" >&2; exit 1; }
api -X PATCH -d '{"is_paused": false}' "$BASE/api/v2/dags/trigger_semantics" > /dev/null

trigger_run() {
  rm -f "$MARKERS"
  local logical_date
  logical_date=$(.venv/bin/python -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat())')
  api -X POST -d "{\"logical_date\":\"$logical_date\",\"conf\":{\"scenario\":\"$1\"}}" "$BASE/api/v2/dags/trigger_semantics/dagRuns" > /dev/null
}
wait_marker() {
  local name="$1" timeout="${2:-90}"
  for _ in $(seq 1 "$timeout"); do
    if has "$name"; then return 0; fi
    sleep 1
  done
  echo "timed out waiting for marker $name (have: $(tr '\n' ' ' < "$MARKERS" 2>/dev/null))" >&2
  return 1
}
ti_state() {
  psql_q "select state from task_instance where dag_id = 'trigger_semantics' and task_id = '$1' order by id desc limit 1"
}
wait_ti_state() {
  local task="$1" want="$2" timeout="${3:-120}"
  for _ in $(seq 1 "$timeout"); do
    [ "$(ti_state "$task")" = "$want" ] && return 0
    sleep 1
  done
  echo "timed out waiting for $task=$want (have $(ti_state "$task"))" >&2
  return 1
}
# Same for a second DAG (trigger_start).
ti_state_in() {
  psql_q "select state from task_instance where dag_id = '$1' and task_id = '$2' order by id desc limit 1"
}
wait_ti_state_in() {
  local dag="$1" task="$2" want="$3" timeout="${4:-120}"
  for _ in $(seq 1 "$timeout"); do
    [ "$(ti_state_in "$dag" "$task")" = "$want" ] && return 0
    sleep 1
  done
  echo "timed out waiting for $dag.$task=$want (have $(ti_state_in "$dag" "$task"))" >&2
  return 1
}
trigger_run_start() {
  rm -f "$MARKERS"
  local logical_date
  logical_date=$(.venv/bin/python -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat())')
  api -X POST -d "{\"logical_date\":\"$logical_date\"}" "$BASE/api/v2/dags/trigger_start/dagRuns" > /dev/null
}

# Multi-event: the runner stays alive after the first event and still runs cleanup.
trigger_run multi
wait_marker multi-event-0 60
wait_marker multi-cleanup 90
printf 'multi: events=%s cleanup=%s\n' "$(count multi-event-)" "$(yes_no has multi-cleanup)"
[ "$(count multi-event-)" -ge 2 ]

# Trigger timeout: cancelled without on_kill once trigger_timeout expires.
trigger_run timeout
wait_marker timeout-start 60
wait_marker timeout-cleanup 120
printf 'timeout: cleanup=%s on-kill=%s\n' "$(yes_no has timeout-cleanup)" "$(yes_no has timeout-on-kill)"

# User cancel: the task is failed directly, the trigger row disappears and on_kill runs.
trigger_run user
wait_marker user-start 60
psql_q "update task_instance set state = 'failed'
         where dag_id = 'trigger_semantics' and task_id = 'user' and state = 'deferred'" > /dev/null
wait_marker user-on-kill 90
wait_marker user-cleanup 90
printf 'user: on-kill=%s cleanup=%s\n' "$(yes_no has user-on-kill)" "$(yes_no has user-cleanup)"

# User stdout must not corrupt the protocol record: the task still completes.
trigger_run printing
wait_ti_state printing success 120
printf 'printing: task=success marker=%s\n' "$(yes_no has printing-event)"

# A trigger that ends without an event fails its task instead of being re-created forever.
trigger_run no-event
wait_ti_state no_event failed 120
printf 'no-event: task=failed\n'

# A module that exits on import fails only its trigger; the healthy one still runs.
trigger_run bad-import
wait_ti_state bad_import failed 120
wait_ti_state healthy_import success 180
printf 'bad-import: task=failed healthy=success\n'

# A blocking trigger delays the loop, but both tasks still complete.
trigger_run blocking
rm -f "$PWD/logs/trigger_fixture/blocked-once"
wait_ti_state blocking success 180
wait_ti_state healthy_blocking success 180
printf 'blocking: task=success healthy=success\n'

# SDK calls from trigger code: Variable and Connection, sync and async, answered by the parent.
psql_q "insert into variable (key, val, is_encrypted, team_name) values ('tr2_var', 'hello', false, null)
         on conflict (key) do update set val = excluded.val" > /dev/null
psql_q "insert into connection (conn_id, conn_type, host, is_encrypted, is_extra_encrypted)
         values ('tr2_conn', 'http', 'db.example.com', false, false)
         on conflict (conn_id) do update set host = excluded.host" > /dev/null
trigger_run sdk
wait_marker sdk-variable-hello 90
wait_marker sdk-variable-async-hello 90
wait_marker sdk-connection-db.example.com 90
# 3.4.1 fails an SDK call made in the trigger constructor; the native triggerer answers it
# (its trigger id is bound for the whole creation). Documented divergence, so not fatal here.
if [ "$MODE" = "--rust" ]; then
  wait_marker init-sdk-init-hello 90
  wait_ti_state init_sdk success 120
fi
wait_marker thread-sdk-thread-hello 90
wait_ti_state sdk success 120
wait_ti_state thread_sdk success 120
printf 'sdk: variable=%s async=%s connection=%s init=%s thread=%s\n' \
  "$(yes_no has sdk-variable-hello)" \
  "$(yes_no has sdk-variable-async-hello)" \
  "$(yes_no has sdk-connection-db.example.com)" \
  "$(yes_no has init-sdk-init-hello)" \
  "$(yes_no has thread-sdk-thread-hello)"

# start_from_trigger: the triggerer renders the trigger's template from the runtime task built
# from the LATEST Dag version, even though the run was created on the older one. The DAG is
# paused so the scheduler cannot create the trigger before the edit is stored; the flag stays
# on in both versions (the scheduler may still hold the old Dag), so only the rendered tag
# can differ.
version_before=$(psql_q "select coalesce(max(version_number), 0) from dag_version where dag_id = 'trigger_start'")
api -X PATCH -d '{"is_paused": true}' "$BASE/api/v2/dags/trigger_start" > /dev/null
trigger_run_start
# A stopped script must not leave the tracked Dag file flipped (a no-op flip then skips the
# version bump and the task runs in the worker). Restore it on any exit, and before the next
# run of this worktree.
trap 'if [ -f .trigger_start.py.bak ]; then mv -f .trigger_start.py.bak dags/trigger_start.py; fi' EXIT
# Atomic flip: a worker parsing the file while it is briefly missing reschedules the
# resumed task and loses its next_method, so it then runs execute() instead of
# execute_complete.
sed 's/VERSION_TAG = "A"/VERSION_TAG = "B"/' dags/trigger_start.py > .trigger_start.py.new
cp dags/trigger_start.py .trigger_start.py.bak
mv .trigger_start.py.new dags/trigger_start.py
for _ in $(seq 1 90); do
  version_now=$(psql_q "select coalesce(max(version_number), 0) from dag_version where dag_id = 'trigger_start'")
  [ "$version_now" -gt "$version_before" ] && break
  sleep 1
done
[ "$version_now" -gt "$version_before" ] || { echo "no new Dag version after the flip" >&2; exit 1; }
api -X PATCH -d '{"is_paused": false}' "$BASE/api/v2/dags/trigger_start" > /dev/null
# The run was created on tag A and the latest version has tag B: the triggerer read the LATEST
# version if the marker says B, and the run's pinned version if it says A.
for _ in $(seq 1 120); do
  has template-value-tpl-B && break
  has template-value-tpl-A && break
  sleep 1
done
printf 'start-from-trigger: latest=%s run=%s\n' \
  "$(yes_no has template-value-tpl-B)" \
  "$(yes_no has template-value-tpl-A)"
[ "$(yes_no has template-value-tpl-B)" = "yes" ]
[ "$(yes_no has template-value-tpl-A)" = "no" ]
trap - EXIT
mv .trigger_start.py.bak dags/trigger_start.py
wait_ti_state_in trigger_start template success 120

# JSON-null next_kwargs: the event is merged into an empty mapping, not failed as NoneType.
rm -f "$PWD/logs/trigger_fixture/gate-gate"
trigger_run gate
wait_marker gate-start 60
psql_q "update task_instance set next_kwargs = 'null'::jsonb
         where dag_id = 'trigger_semantics' and task_id = 'gate' and state = 'deferred'" > /dev/null
touch "$PWD/logs/trigger_fixture/gate-gate"
wait_ti_state gate success 120
printf 'json-null-next-kwargs: task=success\n'

# TaskFailedEvent with retries left: the attempt is archived and its successor retried, then the
# second trigger run succeeds and pushes only the success XCom.
rm -f "$PWD/logs/trigger_fixture/retry-attempts"
trigger_run retry
wait_marker retry-run-2 150
wait_ti_state retry success 180
retry_xcoms=$(psql_q "select count(*) from xcom_v2 x join task_instance ti on ti.id = x.task_instance_id
                       where ti.dag_id = 'trigger_semantics' and ti.task_id = 'retry' and x.key = 'retry_xcom'")
retry_final=$(psql_q "select x.value from xcom_v2 x join task_instance ti on ti.id = x.task_instance_id
                       where ti.dag_id = 'trigger_semantics' and ti.task_id = 'retry' and x.key = 'retry_xcom' limit 1")
printf 'retry: runs=%s task=success xcoms=%s final=%s\n' "$(count retry-run-)" "$retry_xcoms" "$retry_final"

# TaskFailedEvent without retries left: the task fails terminally.
rm -f "$PWD/logs/trigger_fixture/no-retry-attempts"
trigger_run no-retry
wait_marker no-retry-run-1 90
wait_ti_state no_retry failed 150
printf 'no-retry: runs=%s task=failed\n' "$(count no-retry-run-)"

# Success callback: 3.4.1 writes a callback request for a task with a success callback, then
# refuses to run it ("not a failure callback"). The dag processor is stopped so the request
# rows stay readable; starting it again proves the refusal and that the user callback never runs.
$COMPOSE stop airflow-dag-processor > /dev/null
trap '$COMPOSE start airflow-dag-processor > /dev/null 2>&1 || true' EXIT
trigger_run callback
wait_ti_state cb_yes success 120
wait_ti_state cb_no success 120
yes_request=$(psql_q "select count(*) from callback where data::text like '%cb_yes%'")
no_request=$(psql_q "select count(*) from callback where data::text like '%cb_no%'")
$COMPOSE start airflow-dag-processor > /dev/null
trap - EXIT
for _ in $(seq 1 90); do [ "$(dag_warning cb_yes)" -ge 1 ] && break; sleep 1; done
printf 'callback: yes-request=%s no-request=%s warning=%s marker=%s\n' \
  "$yes_request" "$no_request" "$(dag_warning cb_yes)" "$(count callback-cb-yes)"
[ "$yes_request" = "1" ]
[ "$no_request" = "0" ]
# The warning is informational: the dag processor may not reach the row within the window.
[ "$(count callback-cb-yes)" = "0" ]

# Real callbacks: a failure event with no retries left runs on_failure_callback; a failure with
# a retry left runs on_retry_callback once and the task succeeds on the second attempt.
rm -f "$PWD/logs/trigger_fixture/fail-cb-attempts" "$PWD/logs/trigger_fixture/retry-cb-attempts"
trigger_run callbacks
wait_ti_state fail_cb failed 150
wait_ti_state retry_cb success 180
for _ in $(seq 1 60); do has callback-fail-cb && has callback-retry-cb && break; sleep 1; done
printf 'callbacks: failure=%s retry=%s\n' "$(count callback-fail-cb)" "$(count callback-retry-cb)"
[ "$(count callback-fail-cb)" = "1" ]
[ "$(count callback-retry-cb)" = "1" ]

# Trigger logs: every line lands in the file of its own trigger, in the reference format, with
# secrets masked and prints kept out; the API log page of the deferred try serves the same lines;
# a flood from one trigger still lets another event through.
rm -f "$PWD/logs/trigger_fixture/logging-gate"
trigger_run logging
for _ in $(seq 1 120); do
  logging_file=$(log_file logging)
  [ -n "$logging_file" ] && grep -q logging-trigger-line-one "$logging_file" && break
  sleep 1
done
run_id=$(psql_q "select run_id from dag_run where dag_id = 'trigger_semantics' order by id desc limit 1")
try_number=$(psql_q "select try_number from task_instance where dag_id = 'trigger_semantics' and task_id = 'logging' and run_id = '$run_id' order by id desc limit 1")
# Poll the API log page until all three trigger lines appear (the page is read while deferred).
page_tmp=$(mktemp)
for _ in $(seq 1 60); do
  curl -sS -H "Authorization: Bearer $TOKEN" -H 'Accept: application/json' \
    "$BASE/api/v2/dags/trigger_semantics/dagRuns/$run_id/taskInstances/logging/logs/$try_number" > "$page_tmp" || true
  got=$(.venv/bin/python -c '
import json, sys
try:
    body = json.load(open(sys.argv[1]))
except Exception:
    sys.exit(0)
n = 0
for item in body.get("content") or []:
    event = item.get("event") if isinstance(item, dict) else item
    if isinstance(event, str) and "logging-trigger" in event:
        n += 1
print(n)
' "$page_tmp" 2>/dev/null || echo 0)
  [ "${got:-0}" -ge 3 ] && break
  sleep 1
done
.venv/bin/python -c '
import json, sys
try:
    body = json.load(open(sys.argv[1]))
except Exception as e:
    print("page-error:", e)
    sys.exit(0)
for item in body.get("content") or []:
    event = item.get("event") if isinstance(item, dict) else item
    if isinstance(event, str) and "logging-trigger" in event:
        print("page-line:", event)
' "$page_tmp"
rm -f "$page_tmp"
touch "$PWD/logs/trigger_fixture/logging-gate"
wait_ti_state logging success 120
wait_ti_state timely success 120
wait_ti_state flood success 240
printf 'flood-timely: %s\n' "$(yes_no has timely-event)"
flood_file=$(log_file flood)
printf 'log-path: %s\n' "$(printf '%s' "${logging_file#"$LOG_BASE"/}" | sed -E 's|run_id=[^/]+|run_id=<run>|; s|trigger\.[0-9]+\.log|trigger.<job>.log|')"
log_lines "$logging_file" logging-trigger
# The runner's own lines of the same file; the run and trigger ids are per run.
for prefix in "trigger " "Trigger fired event"; do
  log_lines "$logging_file" "$prefix" | sed -E 's|/[^/ ]+__[^/]+/|/<run>/|; s|\(ID [0-9]+\)|(ID <id>)|'
done
printf 'print-in-file: %s\n' "$(grep -c logging-trigger-print "$logging_file" || true)"
# 3.4.1 closes a trigger's file when the trigger finishes, and lines still in the log socket go to
# the triggerer's own output instead: count those too. The native triggerer must have all in the file.
flood_lines() {
  {
    cat "$flood_file"
    if [ "$MODE" != "--rust" ]; then
      $COMPOSE logs airflow-triggerer 2>/dev/null | grep -F "run_id=$run_id " | grep -F 'task_id=flood '
    fi
  } | grep -c 'flood-line ' || true
}
for _ in $(seq 1 30); do
  [ "$(flood_lines)" -ge 5000 ] && break
  sleep 1
done
printf 'flood-lines: %s\n' "$(flood_lines)"
printf 'flood-dropped: %s\n' "$(grep -c 'were dropped' "$flood_file" || true)" 

# Two triggerers at once: each trigger runs in exactly one of them.
if [ "$MODE" = "--rust" ]; then
  second_home=$(mktemp -d)
  mkdir -p "$second_home/logs"
  AIRFLOW_HOME="$second_home" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$second_home/logs" \
    RUST_TRIGGERER_PYTHON="$PWD/.venv/bin/python" \
    TRIGGER_FIXTURE_DIR="$PWD/logs/trigger_fixture" \
    PYTHONPATH="$PWD/dags" \
    sh scripts/run-rust-triggerer.sh --capacity 2 --skip-serve-logs > /tmp/triggerer-native-2.log 2>&1 &
  second_pid=$!
  sleep 3
  trigger_run two
  wait_ti_state two_a success 150
  wait_ti_state two_b success 150
  printf 'two-triggerers: a-runs=%s b-runs=%s\n' "$(count two-a-start)" "$(count two-b-start)"
  kill -TERM "$second_pid" 2>/dev/null || true
  for _ in $(seq 1 60); do kill -0 "$second_pid" 2>/dev/null || break; sleep 1; done
  rm -rf "$second_home"
else
  echo "two-triggerers: skipped (one compose triggerer)"
fi

# SIGTERM: graceful stop cancels with cleanup and without on_kill.
trigger_run sigterm
wait_marker sigterm-start 60
if [ "$MODE" = "--rust" ]; then
  kill -TERM "$TRIGGERER_PID"
  for _ in $(seq 1 90); do kill -0 "$TRIGGERER_PID" 2>/dev/null || break; sleep 1; done
else
  $COMPOSE stop -t 30 airflow-triggerer > /dev/null
fi
wait_marker sigterm-cleanup 60
printf 'sigterm: cleanup=%s on-kill=%s state=%s\n' "$(yes_no has sigterm-cleanup)" "$(yes_no has sigterm-on-kill)" "$(ti_state sigterm)"
