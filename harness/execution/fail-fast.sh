#!/usr/bin/env bash
# A/B of the fail-fast stop of `PATCH /state` (EX-03) against 3.4.1: the states the other tasks
# end in, the dates and `updated_at` written, the log rows and the retry fields cleared on a
# skipped retry.
#
# The same request runs once through the reference Execution API and once through the native
# one, on the same database, with the run's attempts seeded by SQL. After each call the run's
# attempts and fail-fast logs are dumped, then the fixture is reset for the next call.
# The run is pointed at a synthetic Dag version that marks one task as teardown, so the original
# serialized Dag is never modified; the extra version is removed at the end.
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
psql_stdin() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t; }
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
SYNTH_VERSION=""
cleanup() {
  pkill -f "airflow-execution" 2>/dev/null || true
  if [ -n "$SYNTH_VERSION" ]; then
    psql_q "delete from serialized_dag where dag_version_id = '$SYNTH_VERSION'::uuid;
            delete from dag_version where id = '$SYNTH_VERSION'::uuid;
            update dag_run set created_dag_version_id = nullif('${ORIG_VERSION:-}', '')::uuid,
                               bundle_version = nullif('${ORIG_BUNDLE_VERSION:-}', '')
             where dag_id = 'canary' and run_id = '$RUN'" >/dev/null 2>&1 || true
  fi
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

# Point the run at a copy of its Dag version that marks `deferrable` as a teardown task. A new
# version id is a cache miss in the reference DagBag, so no process restart is needed; the copy is
# deleted at the end and the run's own version restored.
ORIG_VERSION=$(psql_q "select coalesce(created_dag_version_id::text, '') from dag_run where dag_id = 'canary' and run_id = '$RUN'" | tr -d '\r\n')
if [ -z "$ORIG_VERSION" ]; then
  ORIG_VERSION=$(psql_q "select id from dag_version where dag_id = 'canary' order by version_number desc limit 1" | tr -d '\r\n')
fi
ORIG_BUNDLE_VERSION=$(psql_q "select coalesce(bundle_version, '') from dag_run where dag_id = 'canary' and run_id = '$RUN'" | tr -d '\r\n')
SYNTH_VERSION=$(uuidgen)
psql_stdin <<SQL
insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, created_at, last_updated)
select '$SYNTH_VERSION'::uuid, max(version_number) + 1, 'canary', 'dags-folder', 'harness', now(), now()
  from dag_version where dag_id = 'canary';
insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
select gen_random_uuid(), sd.dag_id,
       jsonb_set(sd.data::jsonb, '{dag,tasks}',
         (select jsonb_agg(case when t -> '__var' ->> 'task_id' = 'deferrable'
                               then jsonb_set(t, '{__var,is_teardown}', 'true')
                               else t end)
            from jsonb_array_elements(sd.data::jsonb -> 'dag' -> 'tasks') t))::json,
       now(), now(), 'harness', '$SYNTH_VERSION'::uuid
  from serialized_dag sd
 where sd.dag_version_id = '$ORIG_VERSION'::uuid and sd.data is not null;
update dag_run set bundle_version = 'harness', created_dag_version_id = '$SYNTH_VERSION'::uuid
 where dag_id = 'canary' and run_id = '$RUN';
SQL

# Two extra instances of `consume`, one per map index, to compare the log's map_index, and an
# archived one (outside the working set) the reference's joined DagRun filters out.
psql_stdin <<SQL
insert into task_instance
select (jsonb_populate_record(null::task_instance,
          to_jsonb(t) || jsonb_build_object('id', gen_random_uuid(), 'region_index', n,
                                           'state', 'queued',
                                           'working_set', case when n = 2 then null else true end))).*
  from task_instance t cross join (values (0), (1), (2)) as v(n)
 where t.dag_id = 'canary' and t.run_id = '$RUN' and t.task_id = 'consume';
SQL
KEEP_IDS=$(psql_q "select string_agg(id::text, ',') from task_instance where dag_id = 'canary' and run_id = '$RUN'" | tr -d '\r\n')

# One attempt of every kind: the trigger (running), a running task, queued ones including both
# map indices, a retrying one and a teardown one.
reset_fixture() {
  psql_q "delete from log where dag_id = 'canary' and run_id = '$RUN';
          delete from task_instance where dag_id = 'canary' and run_id = '$RUN'
             and id <> all('{$KEEP_IDS}'::uuid[]);
          update task_instance
             set state = 'success', end_date = '2026-11-19T11:00:00Z', duration = 0,
                 working_set = true, start_date = '2026-11-19T00:00:00Z', retry_reason = null,
                 retry_delay_override = null, retry_at = null, next_method = null,
                 next_kwargs = null, hostname = 'harness', unixname = 'harness', pid = 4242,
                 updated_at = null
           where dag_id = 'canary' and run_id = '$RUN';
          update task_instance set state = 'running', end_date = null, duration = null
           where dag_id = 'canary' and run_id = '$RUN'
             and (task_id in ('bash', 'produce')
                  or (task_id = 'consume' and region_index = 1));
          update task_instance set state = 'queued', end_date = null, duration = null
           where dag_id = 'canary' and run_id = '$RUN'
             and task_id = 'consume' and region_index in (-1, 0);
          update task_instance set state = 'up_for_retry', end_date = '2026-11-19T10:00:00Z',
                 duration = 60, retry_reason = 'boom', retry_delay_override = 12,
                 retry_at = '2026-11-19T10:01:00Z'
           where dag_id = 'canary' and run_id = '$RUN' and task_id = 'flaky';
          update task_instance set state = 'queued', end_date = null, duration = null
           where dag_id = 'canary' and run_id = '$RUN' and task_id = 'deferrable';
          update task_instance set working_set = null
           where dag_id = 'canary' and run_id = '$RUN' and task_id = 'consume'
             and region_index = 2" >/dev/null
}

dump() {
  psql_q "select 'ti', task_id, state,
                 (start_date is null)::text, (end_date is null)::text, (duration is null)::text,
                 (updated_at is not null)::text,
                 coalesce(retry_reason, '-'), coalesce(retry_delay_override::text, '-'),
                 coalesce(retry_at::text, '-'), region_index::text, coalesce(working_set::text, '-')
            from task_instance where dag_id = 'canary' and run_id = '$RUN'
          union all
          select 'log', task_id, event, '', '', '', '',
                 coalesce(map_index::text, '-'), coalesce(owner, '-'),
                 coalesce(try_number::text, '-'), coalesce(logical_date::text, '-'),
                 coalesce(extra, '-'), ''
            from log where dag_id = 'canary' and run_id = '$RUN'
           and event in ('fail task', 'skip task')
          order by 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12" | sed 's/|/ | /g'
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
