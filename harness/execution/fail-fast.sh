#!/usr/bin/env bash
# A/B of the fail-fast stop of `PATCH /state` (EX-03) against 3.4.1: the states the other tasks
# end in, the log rows and the retry fields cleared on a skipped retry.
#
# The same request runs once through the reference Execution API and once through the native
# one, on the same database, with the run's attempts seeded by SQL. After each call the run's
# attempts and logs are dumped, then the fixture is reset for the next call.
# `[state_store] clear_on_success` is not compared here: it needs a stack configured with the
# option; crates/airflow-execution/tests/clear_on_success_db.rs covers it.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="${3:-$(cat .dev-token)}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
RUN=harness_fail_fast

if [ -f .env ]; then set -a; . ./.env; set +a; fi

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

sh scripts/db-reset.sh >/dev/null
pkill -f "airflow-execution" 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/fail-fast-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 "$NATIVE/execution/health" && break
  sleep 1
done
cleanup() {
  pkill -f "airflow-execution" 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d "{\"dag_run_id\":\"$RUN\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='$RUN' and working_set")" -ge 5 ] && break
  sleep 1
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
TI=$(psql_q "select id from task_instance where dag_id='canary' and run_id='$RUN' and task_id='bash' and working_set" | tr -d '\r\n')
[ -n "$TI" ] || { echo "fixture task instance not found" >&2; exit 1; }
TOKEN=$(mint "$TI")
psql_q "update dag set fail_fast = true where dag_id = 'canary'" >/dev/null

# One attempt of every kind: the trigger (running), a running task, a queued one, a retrying one
# and a deferred archived attempt outside the working set.
reset_fixture() {
  psql_q "delete from log where dag_id = 'canary' and run_id = '$RUN';
          update task_instance
             set state = 'success', end_date = '2026-11-19T11:00:00Z', duration = 0,
                 working_set = true, start_date = '2026-11-19T00:00:00Z', retry_reason = null,
                 retry_delay_override = null, retry_at = null, next_method = null,
                 next_kwargs = null, hostname = 'harness', unixname = 'harness', pid = 4242
           where dag_id = 'canary' and run_id = '$RUN';
          update task_instance set state = 'running', end_date = null, duration = null
           where dag_id = 'canary' and run_id = '$RUN' and task_id in ('bash', 'produce');
          update task_instance set state = 'queued', end_date = null, duration = null
           where dag_id = 'canary' and run_id = '$RUN' and task_id = 'consume';
          update task_instance set state = 'up_for_retry', end_date = '2026-11-19T10:00:00Z',
                 duration = 60, retry_reason = 'boom', retry_delay_override = 12,
                 retry_at = '2026-11-19T10:01:00Z'
           where dag_id = 'canary' and run_id = '$RUN' and task_id = 'flaky';
          update task_instance set state = 'deferred', working_set = null,
                 end_date = null, duration = null
           where dag_id = 'canary' and run_id = '$RUN' and task_id = 'deferrable';
          update task_instance set state = 'running', end_date = null, duration = null
           where id = '$TI'" >/dev/null
}

dump() {
  psql_q "select 'ti', task_id, state, (end_date is null)::text, (duration is null)::text,
                 coalesce(retry_reason, '-'), coalesce(retry_delay_override::text, '-'),
                 coalesce(retry_at::text, '-'), coalesce(region_index::text, '-')
            from task_instance where dag_id = 'canary' and run_id = '$RUN'
          union all
          select 'log', task_id, event, '', '', '', '', coalesce(map_index::text, '-'),
                 coalesce(extra, '-')
            from log where dag_id = 'canary' and run_id = '$RUN'
          order by 1, 2, 3, 4, 5, 6, 7, 8, 9" | sed 's/|/ | /g'
}

patch() {
  local base="$1" body="$2"
  curl -sS -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "$body" -w '\n<<%{http_code}>>\n' "$base/execution/task-instances/$TI/state"
}

fail=0
scenario() {
  local label="$1" body="$2" reference native reference_rows native_rows
  reset_fixture
  reference=$(patch "$BASE" "$body")
  reference_rows=$(dump)
  reset_fixture
  native=$(patch "$NATIVE" "$body")
  native_rows=$(dump)
  if [ "$reference" != "$native" ]; then
    echo "MISMATCH $label response:" >&2
    echo "  reference $reference" >&2
    echo "  native    $native" >&2
    fail=1
  fi
  if [ "$reference_rows" != "$native_rows" ]; then
    echo "MISMATCH $label rows:" >&2
    diff <(printf '%s\n' "$reference_rows") <(printf '%s\n' "$native_rows") >&2 || true
    fail=1
  fi
}

END='"end_date":"2026-11-19T12:00:00Z"'
scenario "failed stops the run" "{\"state\":\"failed\",$END}"
scenario "failed with retry reason" "{\"state\":\"failed\",$END,\"retry_reason\":\"worker lost\"}"
# A retry is not a terminal failure: nothing else is stopped.
scenario "up_for_retry does not stop" "{\"state\":\"up_for_retry\",$END}"
scenario "success does not stop" "{\"state\":\"success\",$END,\"task_outlets\":[],\"outlet_events\":[]}"

psql_q "update dag set fail_fast = false where dag_id = 'canary'" >/dev/null
scenario "failed without fail_fast" "{\"state\":\"failed\",$END}"
psql_q "update dag set fail_fast = true where dag_id = 'canary'" >/dev/null

[ "$fail" = "0" ] && echo "FAIL FAST MATCHES"
exit "$fail"
