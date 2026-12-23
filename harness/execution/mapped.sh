#!/usr/bin/env bash
# MP1 (EX-17): /run and skip-downstream on mapped/regional/stub task instances, A/B against the
# Airflow 3.4.1 execution API. The reference scheduler expands real example Dags; the two APIs
# then answer the same calls on the same frozen database.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="${3:-$(cat .dev-token)}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
FIXTURE="dags/mapped_probe.py"
WORK="$(mktemp -d)"
NATIVE_PID=""
fail=0

cleanup() {
  if [ -n "$NATIVE_PID" ]; then kill "$NATIVE_PID" 2>/dev/null || true; wait "$NATIVE_PID" 2>/dev/null || true; fi
  pkill -f "target/debug/airflow-execution" 2>/dev/null || true
  rm -f "$FIXTURE"
  $COMPOSE start airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null | tr -d '\r'; }

mint() {
  local sub="$1" now exp header payload sig
  now=$(date +%s); exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"execution","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

api() { curl -sS -m 30 -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' "$@"; }

start_native() {
  pkill -f "target/debug/airflow-execution" 2>/dev/null || true
  sleep 0.3
  (
    export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
    export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
    export AIRFLOW__API_AUTH__JWT_SECRET="$SECRET"
    export AIRFLOW__API_AUTH__JWT_ISSUER="${AIRFLOW__API_AUTH__JWT_ISSUER:-airflow}"
    export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
    export EXECUTION_PORT="${NATIVE##*:}"
    exec target/debug/airflow-execution
  ) > "$WORK/execution.log" 2>&1 &
  NATIVE_PID=$!
  for _ in $(seq 1 30); do
    curl -s -o /dev/null -m 1 "$NATIVE/execution/health" && return 0
    sleep 1
  done
  echo "native Execution API did not start" >&2
  tail -20 "$WORK/execution.log" >&2 || true
  exit 1
}

# hit <base> <token> <method> <path> [body] [api-version] -> "code|body"
hit() {
  local base="$1" token="$2" method="$3" path="$4" body="${5:-}" version="${6:-}"
  local args=(-sS -m 30 -o "$WORK/body" -w '%{http_code}' -X "$method" -H "Authorization: Bearer $token")
  [ -n "$body" ] && args+=(-H 'Content-Type: application/json' -d "$body")
  [ -n "$version" ] && args+=(-H "Airflow-API-Version: $version")
  local code
  code=$(curl "${args[@]}" "$base$path")
  printf '%s|%s' "$code" "$(cat "$WORK/body")"
}

# compare <label> <reference> <native>: same status, and the same JSON body once order is ignored.
compare() {
  local label="$1" reference="$2" native="$3"
  local ref_code="${reference%%|*}" nat_code="${native%%|*}"
  local ref_body="${reference#*|}" nat_body="${native#*|}"
  if [ "$nat_code" != "$ref_code" ]; then
    echo "MISMATCH $label: status reference [$ref_code], native [$nat_code]" >&2
    echo "  reference body: $ref_body" >&2
    echo "  native body:    $nat_body" >&2
    fail=1
    return
  fi
  if [ -z "$ref_body" ] && [ -z "$nat_body" ]; then
    return
  fi
  printf '%s' "$ref_body" > "$WORK/ref.json"
  printf '%s' "$nat_body" > "$WORK/nat.json"
  if ! python3 - "$WORK/ref.json" "$WORK/nat.json" <<'PY'
import json, sys
ref = json.load(open(sys.argv[1]))
nat = json.load(open(sys.argv[2]))
if ref != nat:
    print("reference:", json.dumps(ref, sort_keys=True))
    print("native:   ", json.dumps(nat, sort_keys=True))
    sys.exit(1)
PY
  then
    echo "MISMATCH $label: bodies differ" >&2
    fail=1
  fi
}

restore_ti() {
  psql_q "update task_instance
             set state = 'queued', hostname = null, unixname = null, pid = null,
                 start_date = null, end_date = null, duration = null, last_heartbeat_at = null,
                 next_method = null, next_kwargs = null, trigger_id = null, trigger_timeout = null,
                 retry_delay_override = null, retry_at = null, retry_reason = null
           where id = '$1'" >/dev/null
}

ti_field() { psql_q "select $2 from task_instance where id = '$1'"; }

coordinate() {
  # coordinate <dag_id> <run_id> <task_id> [region-id] [region-index]
  psql_q "select id || '|' || dag_id || '|' || run_id || '|' || task_id || '|' || region_id || '|' ||
                 region_index || '|' || coalesce(dag_version_id::text, 'null') || '|' || coalesce(is_stub::text, 'false')
            from task_instance
           where dag_id = '$1' and run_id = '$2' and task_id = '$3' and working_set
             ${4:+and region_id = '${4:-}'} ${5:+and region_index = ${5:-}}
           order by region_index, try_number limit 1"
}

PAYLOAD='{"state":"running","hostname":"harness","unixname":"harness","pid":4242,"start_date":"2026-12-01T00:00:00Z"}'

# run_case <label> <ti id> [api-version]
run_case() {
  local label="$1" ti="$2" version="${3:-}"
  restore_ti "$ti"
  local reference; reference=$(hit "$BASE" "$(mint "$ti")" PATCH "/execution/task-instances/$ti/run" "$PAYLOAD" "$version")
  restore_ti "$ti"
  local native; native=$(hit "$NATIVE" "$(mint "$ti")" PATCH "/execution/task-instances/$ti/run" "$PAYLOAD" "$version")
  restore_ti "$ti"
  compare "run $label" "$reference" "$native"
}

# skip_case <label> <dag_id> <run_id> <caller ti> <tasks json>
skip_case() {
  local label="$1" dag="$2" run="$3" caller="$4" tasks="$5"
  local reset="update task_instance set state = null, start_date = null, end_date = null
                where dag_id = '$dag' and run_id = '$run' and working_set;"
  local states="select id || ':' || coalesce(state, 'null') from task_instance
                 where dag_id = '$dag' and run_id = '$run' and working_set order by task_id, region_index;"
  psql_q "$reset" >/dev/null
  local reference; reference=$(hit "$BASE" "$(mint "$caller")" PATCH "/execution/task-instances/$caller/skip-downstream" "{\"tasks\":$tasks}")
  local reference_rows; reference_rows=$(psql_q "$states")
  psql_q "$reset" >/dev/null
  local native; native=$(hit "$NATIVE" "$(mint "$caller")" PATCH "/execution/task-instances/$caller/skip-downstream" "{\"tasks\":$tasks}")
  local native_rows; native_rows=$(psql_q "$states")
  compare "skip $label" "$reference" "$native"
  if [ "$native_rows" != "$reference_rows" ]; then
    echo "MISMATCH skip $label rows" >&2
    printf '%s\n' "$reference_rows" > "$WORK/ref.rows"
    printf '%s\n' "$native_rows" > "$WORK/nat.rows"
    diff "$WORK/ref.rows" "$WORK/nat.rows" >&2 || true
    fail=1
  fi
}

mounted=$(docker inspect airflow-original-airflow-apiserver-1 \
  --format '{{range .Mounts}}{{if eq .Destination "/opt/airflow/dags"}}{{.Source}}{{end}}{{end}}' 2>/dev/null || true)
if [ "$mounted" != "$PWD/dags" ]; then
  echo "the reference stack mounts [$mounted], not $PWD/dags; recreate it from this checkout" >&2
  exit 1
fi
sh scripts/db-reset.sh >/dev/null
cp harness/execution/fixtures/mapped_probe.py "$FIXTURE"
# A restart syncs the bundle folder now, instead of waiting for the next periodic scan.
$COMPOSE restart airflow-dag-processor >/dev/null

for _ in $(seq 1 600); do
  [ "$(psql_q "select count(*) from dag where dag_id in \
      ('mapped_probe','example_dynamic_task_mapping','example_task_group_mapping','mapped_task_loop','fixed_task_loop')")" -ge 5 ] && break
  sleep 1
done

for dag in example_dynamic_task_mapping example_task_group_mapping mapped_task_loop fixed_task_loop mapped_probe; do
  api -o /dev/null -X PATCH -d '{"is_paused":false}' "$BASE/api/v2/dags/$dag"
  api -o /dev/null -X POST -d "{\"dag_run_id\":\"mp1_$dag\",\"logical_date\":\"2026-12-01T00:00:00Z\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
done

# Wait for the reference scheduler/worker to expand the mapped tasks and walk the loops.
for _ in $(seq 1 300); do
  expanded=$(psql_q "select count(*) from task_instance where region_id <> '00000000-0000-0000-0000-000000000000' and working_set")
  loop_passes=$(psql_q "select count(*) from dynamic_region where node_id = 'accumulate'")
  second_loop=$(psql_q "select count(*) from dynamic_region where node_id = 'process_batch'")
  probe_loop=$(psql_q "select count(*) from dynamic_region where node_id = 'looping'")
  if [ "$expanded" -ge 4 ] && [ "$loop_passes" -ge 1 ] && [ "$second_loop" -ge 1 ] && [ "$probe_loop" -ge 2 ]; then break; fi
  sleep 2
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null

start_native

# --- /run: mapped task, mapped task group, loop pass, mapped inside a loop, expand_kwargs, stub.
for spec in \
  "example_dynamic_task_mapping|mp1_example_dynamic_task_mapping|add_one" \
  "example_task_group_mapping|mp1_example_task_group_mapping|op.add_1" \
  "fixed_task_loop|mp1_fixed_task_loop|accumulate.increment" \
  "mapped_task_loop|mp1_mapped_task_loop|process_batch.process" \
  "mapped_probe|mp1_mapped_probe|take_x"
do
  dag="${spec%%|*}"
  rest="${spec#*|}"
  run="${rest%%|*}"
  task="${rest#*|}"
  row=$(coordinate "$dag" "$run" "$task")
  if [ -z "$row" ]; then echo "SKIP run $dag.$task: no expanded row" >&2; continue; fi
  run_case "$dag.$task" "${row%%|*}"
done

# A row in the second loop pass must report that pass, not the first.
pass2=$(psql_q "select ti.id from task_instance ti join dynamic_region r on r.id = ti.region_id
                 where ti.dag_id = 'fixed_task_loop' and ti.task_id = 'accumulate.increment'
                   and r.node_id = 'accumulate' and ti.region_index = 2 and ti.working_set limit 1")
[ -n "$pass2" ] && run_case "fixed_task_loop pass 2" "$pass2" || echo "SKIP loop pass 2: not expanded" >&2

# The stub task: bindings only from 2026-10-30 on, absent for an older client.
stub=$(psql_q "select id from task_instance where dag_id = 'mapped_probe' and task_id = 'foreign' and working_set limit 1")
if [ -n "$stub" ]; then
  run_case "stub head" "$stub" 2026-12-01
  run_case "stub before arg bindings" "$stub" 2026-06-30
  # A serialized spec the union rejects is a 500 with the reference's reason pair.
  version=$(ti_field "$stub" "dag_version_id")
  saved=$(psql_q "select data from serialized_dag where dag_version_id = '$version'")
  psql_q "update serialized_dag
             set data = jsonb_set(data, '{dag,tasks}',
               (select jsonb_agg(case when t->'__var'->>'task_id' = 'foreign'
                                      then jsonb_set(t, '{__var,_arg_bindings}', '[{\"name\":\"x\",\"kind\":\"bogus\"}]'::jsonb)
                                      else t end order by ord)
                  from jsonb_array_elements(data->'dag'->'tasks') with ordinality as x(t, ord)))
           where dag_version_id = '$version'" >/dev/null
  run_case "stub invalid bindings" "$stub" 2026-12-01
  psql_q "update serialized_dag set data = '$saved'::jsonb where dag_version_id = '$version'" >/dev/null
else
  echo "SKIP stub: no stub task instance" >&2
fi

# --- skip-downstream: mapped target from a mapped caller, slot, plain, loop from outside/inside.
mapped_caller=$(psql_q "select id from task_instance where dag_id = 'example_dynamic_task_mapping'
                         and task_id = 'sum_it' and working_set order by try_number limit 1")
if [ -n "$mapped_caller" ]; then
  skip_case "mapped bare" example_dynamic_task_mapping mp1_example_dynamic_task_mapping "$mapped_caller" '["add_one"]'
  skip_case "mapped slot" example_dynamic_task_mapping mp1_example_dynamic_task_mapping "$mapped_caller" '[["add_one",1]]'
fi
group_caller=$(psql_q "select id from task_instance where dag_id = 'example_task_group_mapping'
                        and task_id = 'op.mul_2' and working_set order by try_number limit 1")
if [ -n "$group_caller" ]; then
  skip_case "mapped group" example_task_group_mapping mp1_example_task_group_mapping "$group_caller" '["op.add_1"]'
fi
loop_outside=$(psql_q "select id from task_instance where dag_id = 'mapped_probe'
                        and task_id = 'outside' and working_set order by try_number limit 1")
if [ -n "$loop_outside" ]; then
  skip_case "loop from outside" mapped_probe mp1_mapped_probe "$loop_outside" '["looping.inside"]'
fi
loop_inside=$(psql_q "select ti.id from task_instance ti join dynamic_region r on r.id = ti.region_id
                       where ti.dag_id = 'mapped_probe' and ti.task_id = 'looping.inside'
                         and r.node_id = 'looping' and ti.region_index = 2 and ti.working_set limit 1")
if [ -n "$loop_inside" ]; then
  skip_case "loop from inside" mapped_probe mp1_mapped_probe "$loop_inside" '["looping.inside"]'
fi
probe_caller=$(psql_q "select id from task_instance where dag_id = 'mapped_probe' and task_id = 'take_x' and working_set limit 1")
if [ -n "$probe_caller" ]; then
  skip_case "zero length" mapped_probe mp1_mapped_probe "$probe_caller" '["take_empty"]'
  skip_case "expand_kwargs" mapped_probe mp1_mapped_probe "$probe_caller" '[["take_x",0]]'
fi

if [ "$fail" != 0 ]; then echo "mapped: FAILED" >&2; exit 1; fi
echo "mapped: OK"
