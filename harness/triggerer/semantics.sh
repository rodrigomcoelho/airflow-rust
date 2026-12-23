#!/usr/bin/env bash
# Triggerer semantics A/B on the shared reference stack: multi-event, timeout, user cancel and
# SIGTERM. Assumes harness/triggerer/run.sh already started the triggerer for this mode.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
TRIGGERER_PID="${2:-}"
BASE="${BASE:-http://localhost:8080}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
TOKEN="$(cat .dev-token)"
MARKERS="$PWD/logs/trigger_fixture/markers.log"
mkdir -p "$PWD/logs/trigger_fixture"

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
api() { curl -fsS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' "$@"; }
has() { [ -f "$MARKERS" ] && grep -qx "$1" "$MARKERS"; }
count() { [ -f "$MARKERS" ] && grep -c "^$1" "$MARKERS" || true; }
yes_no() { if "$@" >/dev/null 2>&1; then echo yes; else echo no; fi; }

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
# paused so the scheduler cannot create the trigger before the edit is stored.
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
sed 's/START_FROM_TRIGGER = False/START_FROM_TRIGGER = True/' dags/trigger_start.py > .trigger_start.py.new
cp dags/trigger_start.py .trigger_start.py.bak
mv .trigger_start.py.new dags/trigger_start.py
for _ in $(seq 1 90); do
  version_now=$(psql_q "select coalesce(max(version_number), 0) from dag_version where dag_id = 'trigger_start'")
  [ "$version_now" -gt "$version_before" ] && break
  sleep 1
done
[ "$version_now" -gt "$version_before" ] || { echo "no new Dag version after the flip" >&2; exit 1; }
api -X PATCH -d '{"is_paused": false}' "$BASE/api/v2/dags/trigger_start" > /dev/null
# The run was created on the version without start_from_trigger and the latest one has it, so
# a deferred task with a rendered template means the triggerer read the LATEST version; the raw
# template would mean it read the run's pinned one.
for _ in $(seq 1 120); do
  has template-value-tpl-template && break
  has 'template-value-tpl-{{ ti.task_id }}' && break
  sleep 1
done
printf 'start-from-trigger: rendered=%s raw=%s\n' \
  "$(yes_no has template-value-tpl-template)" \
  "$(yes_no has 'template-value-tpl-{{ ti.task_id }}')"
[ "$(yes_no has template-value-tpl-template)" = "yes" ]
[ "$(yes_no has 'template-value-tpl-{{ ti.task_id }}')" = "no" ]
trap - EXIT
mv .trigger_start.py.bak dags/trigger_start.py
wait_ti_state_in trigger_start template success 120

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
printf 'sigterm: cleanup=%s on-kill=%s\n' "$(yes_no has sigterm-cleanup)" "$(yes_no has sigterm-on-kill)"
