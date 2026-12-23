#!/usr/bin/env bash
# MP1 (EX-09): task-group and loop/region aware TI reads (count, states, breadcrumbs, previous),
# A/B against the Airflow 3.4.1 execution API on the same frozen database.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="${3:-$(cat .dev-token)}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d)"
NATIVE_PID=""
fail=0

cleanup() {
  if [ -n "$NATIVE_PID" ]; then kill "$NATIVE_PID" 2>/dev/null || true; wait "$NATIVE_PID" 2>/dev/null || true; fi
  pkill -f "target/debug/airflow-execution" 2>/dev/null || true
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
    exec "${EXECUTION_BIN:-target/debug/airflow-execution}"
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

# hit <base> <token> <path> -> "code|body"
hit() {
  local base="$1" token="$2" path="$3"
  local code
  code=$(curl -sS -m 30 -o "$WORK/body" -w '%{http_code}' -H "Authorization: Bearer $token" "$base$path")
  printf '%s|%s' "$code" "$(cat "$WORK/body")"
}

compare() {
  local label="$1" reference="$2" native="$3"
  local ref_code="${reference%%|*}" nat_code="${native%%|*}"
  local ref_body="${reference#*|}" nat_body="${native#*|}"
  if [ "$nat_code" != "$ref_code" ]; then
    echo "MISMATCH $label: status reference [$ref_code], native [$nat_code]" >&2
    echo "  reference: $ref_body" >&2
    echo "  native:    $nat_body" >&2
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

# read_case <label> <token sub or -> <path>
read_case() {
  local label="$1" sub="$2" path="$3" token
  if [ "$sub" = "-" ]; then token=$(mint "$(psql_q "select id from task_instance where working_set limit 1")"); else token=$(mint "$sub"); fi
  compare "$label" "$(hit "$BASE" "$token" "$path")" "$(hit "$NATIVE" "$token" "$path")"
}

mounted=$(docker inspect airflow-original-airflow-apiserver-1 \
  --format '{{range .Mounts}}{{if eq .Destination "/opt/airflow/dags"}}{{.Source}}{{end}}{{end}}' 2>/dev/null || true)
if [ "$mounted" != "$PWD/dags" ]; then
  echo "the reference stack mounts [$mounted], not $PWD/dags; recreate it from this checkout" >&2
  exit 1
fi

sh scripts/db-reset.sh >/dev/null

for dag in example_task_group_mapping mapped_task_loop canary; do
  api -o /dev/null -X PATCH -d '{"is_paused":false}' "$BASE/api/v2/dags/$dag"
  api -o /dev/null -X POST -d "{\"dag_run_id\":\"mp1read_$dag\",\"logical_date\":\"2026-12-01T00:00:00Z\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
done

for _ in $(seq 1 300); do
  group_rows=$(psql_q "select count(*) from task_instance where dag_id = 'example_task_group_mapping' and region_id <> '00000000-0000-0000-0000-000000000000'")
  loop_rows=$(psql_q "select count(*) from dynamic_region where node_id = 'process_batch'")
  pass2_rows=$(psql_q "select count(*) from task_instance ti join dynamic_region r on r.id = ti.region_id
                        where ti.dag_id = 'mapped_task_loop' and ti.task_id = 'process_batch.process' and r.parent_region_index = 2")
  canary_rows=$(psql_q "select count(*) from task_instance where dag_id = 'canary' and run_id = 'mp1read_canary' and working_set")
  archived_rows=$(psql_q "select count(*) from task_instance where dag_id = 'canary' and run_id = 'mp1read_canary' and working_set is null")
  if [ "$group_rows" -ge 2 ] && [ "$loop_rows" -ge 1 ] && [ "$pass2_rows" -ge 1 ] && [ "$canary_rows" -ge 1 ] && [ "$archived_rows" -ge 1 ]; then break; fi
  sleep 2
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null

# A cleared task leaves its old attempt archived next to the new one: count and states must hide it.
api -o /dev/null -X POST -d '{"dry_run":false,"only_failed":false,"only_running":false,"task_ids":["bash"],"dag_run_id":"mp1read_canary"}' \
  "$BASE/api/v2/dags/canary/clearTaskInstances" || true
api -o /dev/null -X POST -d '{"dry_run":false,"only_failed":false,"only_running":false,"task_ids":["op.add_1"],"dag_run_id":"mp1read_example_task_group_mapping"}' \
  "$BASE/api/v2/dags/example_task_group_mapping/clearTaskInstances" || true

start_native

group_run="mp1read_example_task_group_mapping"
loop_run="mp1read_mapped_task_loop"
canary_run="mp1read_canary"
group_ti=$(psql_q "select id from task_instance where dag_id='example_task_group_mapping' and run_id='$group_run' and working_set order by task_id limit 1")
canary_ti=$(psql_q "select id from task_instance where dag_id='canary' and run_id='$canary_run' and working_set order by task_id limit 1")
pass2_process=$(psql_q "select ti.id from task_instance ti join dynamic_region r on r.id = ti.region_id
                          where ti.dag_id='mapped_task_loop' and ti.run_id='$loop_run' and ti.task_id='process_batch.process'
                            and r.node_id='process_batch.process' and r.parent_region_index = 2 and ti.working_set
                          order by ti.region_index limit 1")
loop_gate=$(psql_q "select id from task_instance where dag_id='mapped_task_loop' and run_id='$loop_run' and task_id='process_batch.batch_ready' and working_set order by try_number limit 1")

# --- count / states: task groups resolve through the serialized Dag tree.
read_case "count group" "$canary_ti" "/execution/task-instances/count?dag_id=example_task_group_mapping&run_ids=$group_run&task_group_id=op"
read_case "count group map index" "$canary_ti" "/execution/task-instances/count?dag_id=example_task_group_mapping&run_ids=$group_run&task_group_id=op&map_index=0"
read_case "count unknown group" "$canary_ti" "/execution/task-instances/count?dag_id=example_task_group_mapping&run_ids=$group_run&task_group_id=no_such_group"
read_case "count group of unknown dag" "$canary_ti" "/execution/task-instances/count?dag_id=no_such_dag&task_group_id=op"
read_case "count group states" "$canary_ti" "/execution/task-instances/count?dag_id=example_task_group_mapping&run_ids=$group_run&task_group_id=op&states=success"
read_case "states group" "$canary_ti" "/execution/task-instances/states?dag_id=example_task_group_mapping&run_ids=$group_run&task_group_id=op"
read_case "states group and task ids" "$canary_ti" "/execution/task-instances/states?dag_id=example_task_group_mapping&run_ids=$group_run&task_group_id=op&task_ids=op.add_1"
read_case "states unknown group" "$canary_ti" "/execution/task-instances/states?dag_id=example_task_group_mapping&run_ids=$group_run&task_group_id=no_such_group"
read_case "states group of unknown dag" "$canary_ti" "/execution/task-instances/states?dag_id=no_such_dag&task_group_id=op"
read_case "count canary run" "$canary_ti" "/execution/task-instances/count?dag_id=canary&run_ids=$canary_run"
read_case "count canary cleared task" "$canary_ti" "/execution/task-instances/count?dag_id=canary&run_ids=$canary_run&task_ids=bash"
read_case "states canary run" "$canary_ti" "/execution/task-instances/states?dag_id=canary&run_ids=$canary_run"
read_case "count superseded loop passes" "$canary_ti" "/execution/task-instances/count?dag_id=mapped_task_loop&run_ids=$loop_run&task_ids=process_batch.process"
read_case "states superseded loop passes" "$canary_ti" "/execution/task-instances/states?dag_id=mapped_task_loop&run_ids=$loop_run&task_ids=process_batch.process"
read_case "count mapped public index" "$canary_ti" "/execution/task-instances/count?dag_id=mapped_task_loop&run_ids=$loop_run&task_ids=process_batch.process&map_index=0"

# A cyclic region ancestry makes the loop pass unresolvable: both APIs answer 409.
cyclic=$(psql_q "select id from dynamic_region where node_id = 'process_batch.process' and parent_region_index = 2 limit 1")
if [ -n "$cyclic" ]; then
  saved_parent=$(psql_q "select parent_region_id from dynamic_region where id = '$cyclic'")
  psql_q "update dynamic_region set parent_region_id = '$cyclic' where id = '$cyclic'" >/dev/null
  read_case "count cyclic region" "$canary_ti" "/execution/task-instances/count?dag_id=mapped_task_loop&run_ids=$loop_run&task_ids=process_batch.process"
  psql_q "update dynamic_region set parent_region_id = '$saved_parent' where id = '$cyclic'" >/dev/null
fi

# --- breadcrumbs: region fields for a regional row, none for a plain one.
read_case "breadcrumbs regional" "$canary_ti" "/execution/task-instances/breadcrumbs?dag_id=mapped_task_loop&run_id=$loop_run"
read_case "breadcrumbs plain" "$canary_ti" "/execution/task-instances/breadcrumbs?dag_id=canary&run_id=$canary_run"

# --- previous: requester inside a loop pass, from outside the loop, and a mapped slot.
if [ -n "$pass2_process" ]; then
  read_case "previous inside loop" "$pass2_process" "/execution/task-instances/previous/mapped_task_loop/process_batch.process?map_index=0&logical_date=2026-12-02T00:00:00Z"
fi
if [ -n "$loop_gate" ]; then
  read_case "previous outside loop" "$loop_gate" "/execution/task-instances/previous/mapped_task_loop/process_batch.process?map_index=0&logical_date=2026-12-02T00:00:00Z"
fi
read_case "previous plain task" "$canary_ti" "/execution/task-instances/previous/canary/bash?map_index=-1&logical_date=2026-12-02T00:00:00Z"
read_case "previous no match" "$canary_ti" "/execution/task-instances/previous/canary/no_such?map_index=-1&logical_date=2026-12-02T00:00:00Z"

if [ "$fail" != 0 ]; then echo "task-groups: FAILED" >&2; exit 1; fi
echo "task-groups: OK"
