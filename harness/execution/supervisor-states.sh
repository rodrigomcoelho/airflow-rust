#!/usr/bin/env bash
# W2 supervisor /state contract: terminal states, server_terminated acknowledgement and
# timedelta payloads (`trigger_timeout`/`timeout`) compared against Airflow 3.4.1.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="${3:-$(cat .dev-token)}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
mint() {
  local sub="$1" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"execution","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}
probe() {
  local base="$1" token="$2" body="$3"
  curl -sS -X PATCH -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
    -d "$body" -w '\n<<%{http_code}>>\n' "$base/execution/task-instances/$TI/state"
}

sh scripts/db-reset.sh >/dev/null
pkill -f "airflow-execution" 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/supervisor-states-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done
cleanup() {
  pkill -f "airflow-execution" 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"supervisor_states_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='supervisor_states_1' and working_set")" -ge 5 ] && break
  sleep 1
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
TI=$(psql_q "select id from task_instance where dag_id='canary' and run_id='supervisor_states_1' and task_id='bash' and working_set" | tr -d '\r\n')
[ -n "$TI" ] || { echo "fixture task instance not found" >&2; exit 1; }
TOKEN=$(mint "$TI")

FIXTURE_TI="$TI"
fail=0
check() {
  [ "$1" = "$2" ] || { echo "MISMATCH $3: expected [$2], got [$1]" >&2; fail=1; }
}
reset_ti() {
  local state="${1:-running}" host="${2:-harness}" pid="${3:-4242}" working="${4:-true}"
  psql_q "update task_instance
             set state='$state', start_date='2026-11-19T00:00:00Z', end_date=null, duration=null,
                 hostname='$host', unixname='harness', pid=$pid, trigger_id=null, trigger_timeout=null,
                 next_method=null, next_kwargs=null, retry_reason=null, retry_delay_override=null,
                 rendered_map_index=null, working_set=$working, archived_reason=null
           where id='$TI';
          delete from trigger;
          delete from xcom_v2 where task_instance_id='$TI'" >/dev/null
}
snapshot() {
  psql_q "select coalesce(s, 'null') || '|' || coalesce(e::text, 'null') || '|' || coalesce(d::text, 'null') || '|' ||
                 coalesce(nm, 'null') || '|' || coalesce(nk::text, 'null') || '|' ||
                 coalesce(rr, 'null') || '|' || (tid is not null)::text || '|' ||
                 coalesce(rmi, 'null') || '|' || coalesce(ws::text, 'null') || '|' ||
                 (select count(*) from trigger)::text || '|' ||
                 coalesce((select classpath from trigger limit 1), '-') || '|' ||
                 coalesce((select queue from trigger limit 1), '-')
            from (select state s, end_date e, duration d, next_method nm, next_kwargs nk,
                         retry_reason rr, trigger_id tid, rendered_map_index rmi, working_set ws
                    from task_instance where id='$TI') t" | tr -d '\r\n'
}
timeout_delta() {
  psql_q "select coalesce(extract(epoch from (trigger_timeout - now()))::text, 'null')
            from task_instance where id='$TI'" | tr -d '\r\n'
}

compare_state() {
  local label="$1" body="$2" state="${3:-running}" host="${4:-harness}" pid="${5:-4242}" working="${6:-true}"
  reset_ti "$state" "$host" "$pid" "$working"
  local reference; reference=$(probe "$BASE" "$TOKEN" "$body")
  local reference_snap; reference_snap=$(snapshot)
  reset_ti "$state" "$host" "$pid" "$working"
  local native; native=$(probe "$NATIVE" "$TOKEN" "$body")
  local native_snap; native_snap=$(snapshot)
  check "$native" "$reference" "$label response against reference"
  check "$native_snap" "$reference_snap" "$label rows against reference"
}

# A cleared running attempt (state `restarting`) is archived and gets a successor; every
# attempt of the run is compared, not only the acknowledged row. Each probe clones the fixture
# DagRun and its `bash` attempt, so no archived row has to be reset.
new_restart_run() {
  local dag_run="$1" logical_date="$2" new_ti
  new_ti=$(uuidgen | tr 'A-Z' 'a-z')
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c "
    insert into dag_run (dag_id, run_id, run_type, run_after, logical_date, data_interval_start,
                         data_interval_end, state, created_dag_version_id, bundle_version)
    select dag_id, '$dag_run', run_type, run_after, '$logical_date'::timestamptz, data_interval_start,
           data_interval_end, 'running', created_dag_version_id, bundle_version
      from dag_run where dag_id='canary' and run_id='supervisor_states_1';
    insert into task_instance (
        id, task_id, dag_id, run_id, region_index, region_id, state, try_number, max_tries,
        working_set, archived_reason, hostname, unixname, pool, pool_slots, queue,
        priority_weight, operator, custom_operator_name, is_stub, executor, executor_config,
        start_date, end_date, duration, queued_dttm, scheduled_dttm, queued_by_job_id,
        last_heartbeat_at, pid, dag_version_id, context_carrier, task_display_name,
        retry_reason, retry_at, retry_delay_override, external_executor_id, trigger_id,
        trigger_timeout, next_method, next_kwargs, rendered_map_index, updated_at)
    select '$new_ti'::uuid, task_id, dag_id, '$dag_run', region_index, region_id, 'restarting',
           try_number, max_tries, true, null, 'harness', 'harness', pool, pool_slots, queue,
           priority_weight, operator, custom_operator_name, is_stub, executor, executor_config,
           '2026-11-19T00:00:00Z', null, null, queued_dttm, scheduled_dttm, queued_by_job_id,
           null, 4242, dag_version_id, context_carrier, task_display_name,
           null, null, null, null, null,
           null, null, null, rendered_map_index, updated_at
      from task_instance where id='$FIXTURE_TI';
    insert into task_instance_note (ti_id, user_id, content, created_at, updated_at)
    values ('$new_ti', 'harness', 'note', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z');" >/dev/null
  TI="$new_ti"
  TOKEN=$(mint "$TI")
}
attempts_snapshot() {
  local dag_run="$1"
  psql_q "select string_agg(
                 coalesce(state, 'null') || '|' || try_number || '|' ||
                 coalesce(working_set::text, 'null') || '|' || coalesce(archived_reason, 'null') || '|' ||
                 coalesce(hostname, 'null') || '|' || coalesce(unixname, 'null') || '|' ||
                 coalesce(pid::text, 'null') || '|' || max_tries || '|' ||
                 coalesce(dag_version_id::text, 'null') || '|' || coalesce(retry_at::text, 'null') || '|' ||
                 coalesce(next_method, 'null') || '|' || coalesce(next_kwargs::text, 'null') || '|' ||
                 coalesce((select content from task_instance_note n where n.ti_id = ti.id), '-'),
                 E'\n' order by try_number)
            from task_instance ti
           where dag_id='canary' and run_id='$dag_run' and task_id='bash'" | tr -d '\r'
}
restart_probe() {
  local base="$1" dag_run="$2" body="$3" logical_date="$4"
  new_restart_run "$dag_run" "$logical_date"
  probe "$base" "$TOKEN" "$body"
}
compare_restart() {
  local label="$1" body="$2" tag="$3"
  local reference; reference=$(restart_probe "$BASE" "restart_ref_$tag" "$body" 2026-11-20T00:00:00Z)
  local reference_snap; reference_snap=$(attempts_snapshot "restart_ref_$tag")
  local native; native=$(restart_probe "$NATIVE" "restart_native_$tag" "$body" 2026-11-21T00:00:00Z)
  local native_snap; native_snap=$(attempts_snapshot "restart_native_$tag")
  check "$native" "$reference" "$label response against reference"
  check "$native_snap" "$reference_snap" "$label rows against reference"
}
compare_restart "server_terminated restarting" \
  '{"state":"server_terminated","end_date":"2026-11-19T00:00:10Z","hostname":"harness","pid":4242}' first
# A second acknowledgement of the archived attempt is a 204 no-op.
restart_probe "$BASE" restart_repeat \
  '{"state":"server_terminated","end_date":"2026-11-19T00:00:10Z","hostname":"harness","pid":4242}' \
  2026-11-22T00:00:00Z >/dev/null
before=$(attempts_snapshot restart_repeat)
after=$(probe "$NATIVE" "$TOKEN" '{"state":"server_terminated","end_date":"2026-11-19T00:00:10Z","hostname":"harness","pid":4242}')
check "$(printf '%s' "$after" | tr -d '\n')" "<<204>>" "repeated server_terminated response"
check "$(attempts_snapshot restart_repeat)" "$before" "repeated server_terminated rows"
psql_q "delete from dag_run where dag_id='canary' and run_id like 'restart_%'" >/dev/null
TI="$FIXTURE_TI"
TOKEN=$(mint "$TI")

# Terminal states other than success/failed/retry (the supervisor emits skipped/removed).
for state in skipped removed upstream_failed; do
  compare_state "terminal $state" \
    "{\"state\":\"$state\",\"end_date\":\"2026-11-19T00:00:10Z\",\"rendered_map_index\":\"0\",\"retry_reason\":\"ignored\"}"
done
compare_state "terminal missing end_date" '{"state":"skipped"}'
compare_state "terminal invalid end_date" '{"state":"skipped","end_date":"bad"}'
compare_state "terminal extra field" \
  '{"state":"skipped","end_date":"2026-11-19T00:00:10Z","bogus":1}'

# server_terminated acknowledgement checks hostname/pid and accepts terminal/archived attempts.
TERM='{"state":"server_terminated","end_date":"2026-11-19T00:00:10Z","hostname":"harness","pid":4242}'
compare_state "server_terminated running" "$TERM"
compare_state "server_terminated terminal" "$TERM" success harness 4242 true
compare_state "server_terminated wrong pid" \
  '{"state":"server_terminated","end_date":"2026-11-19T00:00:10Z","hostname":"harness","pid":9999}'
compare_state "server_terminated missing hostname" \
  '{"state":"server_terminated","end_date":"2026-11-19T00:00:10Z","pid":4242}'
compare_state "server_terminated archived" "$TERM" running harness 4242 null
compare_state "server_terminated missing end_date" \
  '{"state":"server_terminated","hostname":"harness","pid":4242}'

# Deferred trigger_timeout and awaiting_input timeout accept ISO 8601 durations or seconds.
timeout_case() {
  local label="$1" body="$2"
  reset_ti
  local reference; reference=$(probe "$BASE" "$TOKEN" "$body")
  local reference_snap; reference_snap=$(snapshot)
  local reference_delta; reference_delta=$(timeout_delta)
  reset_ti
  local native; native=$(probe "$NATIVE" "$TOKEN" "$body")
  local native_snap; native_snap=$(snapshot)
  local native_delta; native_delta=$(timeout_delta)
  check "$native" "$reference" "$label response against reference"
  check "$native_snap" "$reference_snap" "$label rows against reference"
  if [ "$reference_delta" = "null" ]; then
    check "$native_delta" "null" "$label trigger_timeout"
  else
    python3 - "$reference_delta" "$native_delta" "$label" <<'PY'
import sys
reference, native = float(sys.argv[1]), float(sys.argv[2])
assert abs(reference - native) < 1.0, (sys.argv[3], reference, native)
PY
  fi
}
timeout_case "deferred ISO timeout" \
  '{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":{},"trigger_timeout":"PT5S"}'
timeout_case "deferred numeric timeout" \
  '{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":{},"trigger_timeout":5}'
timeout_case "deferred null timeout" \
  '{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":{},"trigger_timeout":null}'
timeout_case "deferred invalid timeout" \
  '{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":{},"trigger_timeout":"bogus"}'
timeout_case "awaiting_input ISO timeout" \
  '{"state":"awaiting_input","next_method":"execute_callback","next_kwargs":{},"timeout":"PT2S"}'

[ "$fail" = "0" ] && echo "SUPERVISOR STATE CONTRACT MATCHES"
exit "$fail"
