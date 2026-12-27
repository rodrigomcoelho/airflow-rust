#!/usr/bin/env bash
# E9: `POST /execution/dag-runs/{dag}/{run}` (TriggerDagRunOperator) creates the same run as the
# reference, with the same errors.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="$(cat .dev-token)"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/execution"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}
mint() {
  local sub="$1" scope="$2" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"%s","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$scope" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
pkill -f "airflow-execution" 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/trigger-execution.log 2>&1 &)
cleanup() {
  pkill -f "airflow-execution" 2>/dev/null || true
  $COMPOSE up -d airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done

# Parent task instance: its run's `triggering_user_name` is inherited by the child run.
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"trigger_parent","logical_date":"2026-11-18T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
psql_q "update dag_run set state = 'running', triggering_user_name = 'Parent User' where dag_id = 'canary' and run_id = 'trigger_parent'" >/dev/null
PARENT=$(psql_q "select id from task_instance where dag_id = 'canary' and run_id = 'trigger_parent' and task_id = 'bash'")
TOKEN=$(mint "$PARENT" execution)
WORKLOAD=$(mint "$PARENT" workload)

post() {
  local base="$1" token="$2" dag="$3" run="$4" body="$5"
  curl -sS -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
    -d "$body" -w '\n<<%{http_code}>>\n' "$base/execution/dag-runs/$dag/$run"
}
code() { grep -o '<<[0-9]*>>' | tr -d '<>'; }
body_of() { grep -v '^<<[0-9]*>>$' | tr -d '\n'; }

run_row() {
  local dag="$1" run="$2"
  psql_q "select json_build_object(
      'run_type', run_type, 'triggered_by', triggered_by, 'logical_date', logical_date,
      'run_after', run_after, 'data_interval_start', data_interval_start,
      'data_interval_end', data_interval_end, 'conf', conf, 'state', state,
      'bundle_version', bundle_version, 'partition_key', partition_key,
      'triggering_user_name', triggering_user_name,
      'version_is_null', created_dag_version_id is null,
      'note', (select content from dag_run_note where dag_run_id = dr.id),
      'tasks', (select json_agg(task_id order by task_id) from task_instance
                 where dag_id = dr.dag_id and run_id = dr.run_id)
    )::text from dag_run dr where dag_id = '$dag' and run_id = '$run'"
}

BODY='{"logical_date":"2026-11-19T00:00:00Z","run_after":"2026-11-19T00:00:01Z","conf":{"k":[1,2]},"note":"operator note"}'
# The unique `(dag_id, logical_date)` means the two sides create the same slot one after the other.
duplicate_body=$(post "$BASE" "$TOKEN" example_bash_operator trigger_ref "$BODY")
[ "$(echo "$duplicate_body" | code)" = "204" ] || { echo "$duplicate_body" >&2; exit 1; }
run_row example_bash_operator trigger_ref > "$WORK/trigger-ref.json"
dup_ref=$(post "$BASE" "$TOKEN" example_bash_operator trigger_ref "$BODY" | body_of)
psql_q "delete from dag_run where dag_id = 'example_bash_operator' and run_id = 'trigger_ref'" >/dev/null

native_body=$(post "$NATIVE" "$TOKEN" example_bash_operator trigger_native "$BODY")
[ "$(echo "$native_body" | code)" = "204" ] || { echo "$native_body" >&2; exit 1; }
run_row example_bash_operator trigger_native > "$WORK/trigger-native.json"
dup_native=$(post "$NATIVE" "$TOKEN" example_bash_operator trigger_native "$BODY" | body_of)
echo "trigger: reference=204 native=204"
unknown_ref=$(post "$BASE" "$TOKEN" no_such_dag run_1 '{"logical_date":"2026-11-19T00:00:00Z"}' | body_of)
unknown_native=$(post "$NATIVE" "$TOKEN" no_such_dag run_1 '{"logical_date":"2026-11-19T00:00:00Z"}' | body_of)
badid_ref=$(post "$BASE" "$TOKEN" example_bash_operator 'bad!id' '{"logical_date":"2026-11-19T00:00:00Z"}' | body_of)
badid_native=$(post "$NATIVE" "$TOKEN" example_bash_operator 'bad!id' '{"logical_date":"2026-11-19T00:00:00Z"}' | body_of)
partition_ref=$(post "$BASE" "$TOKEN" example_bash_operator partition_ref '{"partition_key":"2026-11-19"}' | body_of)
partition_native=$(post "$NATIVE" "$TOKEN" example_bash_operator partition_native '{"partition_key":"2026-11-19"}' | body_of)
denied_ref=$(post "$BASE" "$WORKLOAD" example_bash_operator workload_ref '{}' | body_of)
denied_native=$(post "$NATIVE" "$WORKLOAD" example_bash_operator workload_native '{}' | body_of)
echo "errors: dup=$dup_ref/$dup_native unknown=$unknown_ref/$unknown_native badid=$badid_ref/$badid_native partition=$partition_ref/$partition_native workload=$denied_ref/$denied_native"

# A plugin timetable (`example_workday_timetable`): only its Python code can infer the interval.
# `run_after` is a week after `logical_date`, so a wrong choice between the two shows.
plugin_body='{"logical_date":"2026-11-19T00:00:00Z","run_after":"2026-11-26T12:00:00Z"}'
plugin_interval() {
  local base="$1" run="$2" answer
  psql_q "delete from dag_run where dag_id = 'example_workday_timetable'" >/dev/null
  answer=$(post "$base" "$TOKEN" example_workday_timetable "$run" "$plugin_body")
  [ "$(echo "$answer" | code)" = "204" ] || { echo "$answer" >&2; return 1; }
  psql_q "select data_interval_start || '|' || data_interval_end from dag_run
           where dag_id = 'example_workday_timetable' and run_id = '$run'"
}
plugin_ref=$(plugin_interval "$BASE" plugin_ref)
plugin_native=$(plugin_interval "$NATIVE" plugin_native)
echo "plugin timetable: reference=$plugin_ref native=$plugin_native"
[ -n "$plugin_ref" ] && [ "$plugin_ref" != "|" ] && [ "$plugin_ref" = "$plugin_native" ] ||
  { echo "plugin timetable: data interval differs or is empty" >&2; exit 1; }

.venv/bin/python - "$WORK" "$dup_ref" "$dup_native" "$unknown_ref" "$unknown_native" "$badid_ref" "$badid_native" "$partition_ref" "$partition_native" "$denied_ref" "$denied_native" <<'PY'
import json
import pathlib
import sys

work = pathlib.Path(sys.argv[1])
arguments = sys.argv[2:]
pairs = dict(zip(
    ["dup", "unknown", "badid", "partition", "workload"],
    [(arguments[i], arguments[i + 1]) for i in range(0, 10, 2)],
))
failures = 0
for name, (reference, native) in pairs.items():
    # The duplicate body names its own run id; each side used a different one.
    reference = reference.replace("trigger_ref", "<run>")
    native = native.replace("trigger_native", "<run>")
    if reference != native:
        print(f"{name}: reference {reference} != native {native}")
        failures += 1

reference = json.loads((work / "trigger-ref.json").read_text())
native = json.loads((work / "trigger-native.json").read_text())
for field in reference:
    if reference[field] != native[field]:
        print(f"{field}: {reference[field]!r} != {native[field]!r}")
        failures += 1
if reference["version_is_null"] is not native["version_is_null"]:
    failures += 1
print(f"trigger: {len(reference['tasks'])} tasks, {failures} difference(s)")
sys.exit(1 if failures else 0)
PY
echo "TRIGGER MATCHES"
