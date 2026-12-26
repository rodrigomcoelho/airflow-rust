#!/usr/bin/env bash
# EX-05, EX-22, EX-24: partition_key validation and partition_date on a triggered run, the HITL
# request body and its locks, and the val/value alias of the variable body. Same calls against
# 3.4.1 and the native Execution API, comparing status and body.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="$(cat .dev-token)"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/execution"
LIVE_TI="00000000-0000-4000-8000-0000000000f1"
RUN="small_diff_run"
FAILURES=0

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
mint() { # sub scope [aud] [exp_offset] [iat_offset]
  local sub="$1" scope="$2" aud="${3:-urn:airflow.apache.org:task}" exp_offset="${4:-3600}" iat_offset="${5:-0}"
  local now exp iat header payload sig claims
  now=$(date +%s)
  exp=$((now + exp_offset))
  iat=$((now + iat_offset))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  claims="{\"sub\":\"$sub\",\"aud\":\"$aud\",\"jti\":\"$(uuidgen | tr -d -)\",\"iss\":\"airflow\",\"nbf\":$iat,\"exp\":$exp,\"iat\":$iat"
  [ -n "$scope" ] && claims="$claims,\"scope\":\"$scope\""
  claims="$claims}"
  payload=$(printf '%s' "$claims" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

call() { # base method path token body
  curl -sS -X "$2" -H "Authorization: Bearer $4" -H 'Content-Type: application/json' \
    -d "$5" -w '\n<<%{http_code}>>' "$1$3"
}

compare() { # label method path body
  local label="$1" method="$2" path="$3" body="$4" reference native
  reference=$(call "$BASE" "$method" "$path" "$TOKEN" "$body")
  native=$(call "$NATIVE" "$method" "$path" "$TOKEN" "$body")
  if [ "$reference" != "$native" ]; then
    echo "$label: reference [$reference] != native [$native]" >&2
    FAILURES=$((FAILURES + 1))
  else
    echo "$label: $(echo "$reference" | tr '\n' ' ')"
  fi
}

row() { # dag run
  psql_q "select json_build_object(
            'run_type', run_type, 'triggered_by', triggered_by,
            'partition_key', partition_key, 'partition_date', partition_date,
            'conf', conf, 'state', state, 'logical_date', logical_date,
            'note', (select content from dag_run_note where dag_run_id = dr.id)
          )::text from dag_run dr where dag_id = '$1' and run_id = '$2'"
}

compare_values() { # label reference native
  if [ -z "$2" ] || [ "$2" != "$3" ]; then
    echo "$1: reference [$2] != native [$3]" >&2
    FAILURES=$((FAILURES + 1))
  else
    echo "$1: $2"
  fi
}

cp harness/execution/fixtures/partitioned.py dags/
cleanup() {
  kill_own target/debug/airflow-execution
  rm -f dags/partitioned.py
  $COMPOSE up -d airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
(sh scripts/run-rust-execution.sh > /tmp/small-differences-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done
for dag in partitioned partitioned_at_runtime partitioned_asset; do
  for _ in $(seq 1 90); do
    [ "$(psql_q "select count(*) from dag where dag_id = '$dag'")" = "1" ] && break
    sleep 2
  done
  [ "$(psql_q "select count(*) from dag where dag_id = '$dag'")" = "1" ] || {
    echo "the dag-processor did not pick up $dag" >&2; exit 1; }
done

# The caller attempt (liveness of the trigger and the HITL upsert locks).
psql_q "
insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
values (nextval('dag_run_id_seq'), 'partitioned', '$RUN', 'manual', now(), 'running',
        '2026-11-19T00:00:00Z', '{}'::jsonb);
insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                           pool_slots, state, working_set, hostname, pid, start_date)
values ('$LIVE_TI'::uuid, 'bash', 'partitioned', '$RUN', 1, 0, 'default_pool', 1,
        'running', true, 'test', 42, now());
" >/dev/null
TOKEN=$(mint "$LIVE_TI" execution)

# EX-05: a partitioned Dag takes the key and stores the decoded partition date.
trigger() { # base dag run body
  local response
  response=$(call "$1" POST "/execution/dag-runs/$2/$3" "$TOKEN" "$4")
  if [ "$(echo "$response" | grep -o '<<[0-9]*>>')" != "<<204>>" ]; then
    echo "trigger $2/$3 failed: $response" >&2
    FAILURES=$((FAILURES + 1))
  fi
}
# The DagRun is unique on (dag_id, logical_date) too, so each side runs alone and is read
# before the next one starts.
trigger "$BASE" partitioned trigger_ref '{"logical_date":"2026-11-20T00:00:00Z","partition_key":"2026-11-02"}'
partition_ref=$(row partitioned trigger_ref)
psql_q "delete from dag_run where dag_id = 'partitioned' and run_id = 'trigger_ref'" >/dev/null
trigger "$NATIVE" partitioned trigger_native '{"logical_date":"2026-11-20T00:00:00Z","partition_key":"2026-11-02"}'
partition_native=$(row partitioned trigger_native)
psql_q "delete from dag_run where dag_id = 'partitioned' and run_id = 'trigger_native'" >/dev/null
compare_values "partition-date" "$partition_ref" "$partition_native"
# at runtime: the key is accepted and no date is derived.
trigger "$BASE" partitioned_at_runtime runtime_ref '{"partition_key":"2026-11-02"}'
runtime_ref_row=$(row partitioned_at_runtime runtime_ref)
psql_q "delete from dag_run where dag_id = 'partitioned_at_runtime' and run_id = 'runtime_ref'" >/dev/null
trigger "$NATIVE" partitioned_at_runtime runtime_native '{"partition_key":"2026-11-02"}'
runtime_native_row=$(row partitioned_at_runtime runtime_native)
psql_q "delete from dag_run where dag_id = 'partitioned_at_runtime' and run_id = 'runtime_native'" >/dev/null
compare_values "partition-at-runtime" "$runtime_ref_row" "$runtime_native_row"
# Errors: not partitioned, bad key format, reserved conf keys (422 before the route).
# partitioned asset Dag: the mappers give the date for a good key and reject a bad one.
trigger "$BASE" partitioned_asset asset_ref '{"logical_date":"2026-11-20T00:00:00Z","partition_key":"2026-11-02"}'
asset_ref_row=$(row partitioned_asset asset_ref)
psql_q "delete from dag_run where dag_id = 'partitioned_asset' and run_id = 'asset_ref'" >/dev/null
trigger "$NATIVE" partitioned_asset asset_native '{"logical_date":"2026-11-20T00:00:00Z","partition_key":"2026-11-02"}'
asset_native_row=$(row partitioned_asset asset_native)
psql_q "delete from dag_run where dag_id = 'partitioned_asset' and run_id = 'asset_native'" >/dev/null
compare_values "partition-asset-date" "$asset_ref_row" "$asset_native_row"
compare "partition-asset-bad-key" POST "/execution/dag-runs/partitioned_asset/asset_bad" '{"partition_key":"nope"}'
compare "not-partitioned" POST "/execution/dag-runs/canary/error_1" '{"partition_key":"2026-11-02"}'
compare "invalid-partition-key" POST "/execution/dag-runs/partitioned/error_2" '{"partition_key":"nope"}'
compare "reserved-conf" POST "/execution/dag-runs/canary/error_3" '{"conf":{"__var":1}}'
compare "reserved-conf-nested" POST "/execution/dag-runs/canary/error_4" '{"conf":{"a":[{"__type":1}]}}'

# EX-22: the HITL request body is validated and the upsert answers the row.
compare "hitl-invalid" POST "/execution/hitlDetails/$LIVE_TI" \
  '{"ti_id":"not-a-uuid","options":[],"subject":1,"params":[],"assigned_users":[{"id":1}]}'
compare "hitl-valid" POST "/execution/hitlDetails/$LIVE_TI" \
  "{\"ti_id\":\"$LIVE_TI\",\"options\":[\"approve\"],\"subject\":\"Review\",\"params\":{\"limit\":2},\"assigned_users\":[{\"id\":\"u1\",\"name\":\"User One\"}]}"

# EX-24: both the alias and the field name are accepted.
compare "variable-val" PUT "/execution/variables/small_diff_val" '{"val":"one"}'
compare "variable-value" PUT "/execution/variables/small_diff_value" '{"value":"two"}'

if [ "$FAILURES" -ne 0 ]; then
  echo "small differences: $FAILURES difference(s)" >&2
  exit 1
fi
echo "SMALL DIFFERENCES MATCH"
