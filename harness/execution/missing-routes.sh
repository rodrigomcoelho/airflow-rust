#!/usr/bin/env bash
# EX-19/EX-20: routes ported in this PR. Original vs native.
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
  local scope="$1" sub="$2" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"%s","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$scope" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

hit_once() {
  local out="$1" base="$2" token="$3" method="$4" path="$5" body="${6:-}" ver="${7:-}"
  local args=(-sS -D "$out.headers" -o "$out.body" -w '%{http_code}' -X "$method" -H "Authorization: Bearer $token")
  [ -n "$ver" ] && args+=(-H "Airflow-API-Version: $ver")
  if [ -n "$body" ]; then args+=(-H 'Content-Type: application/json' -d "$body"); fi
  curl "${args[@]}" "$base$path" > "$out.status"
}

normalize_json() {
  python3 -c 'import json,sys
s=sys.stdin.read()
try:
  obj=json.loads(s)
except Exception:
  print(s,end="")
  raise SystemExit
# normalize ISO datetimes so +00:00 and Z compare equal
def walk(v):
  if isinstance(v, dict): return {k: walk(x) for k,x in v.items()}
  if isinstance(v, list): return [walk(x) for x in v]
  if isinstance(v, str) and v.endswith("+00:00"):
    return v[:-6]+"Z"
  return v
print(json.dumps(walk(obj), separators=(",",":"), sort_keys=True), end="")'
}

compare_case() {
  local name="$1" method="$2" path="$3" token="$4" body="${5:-}" ver="${6:-}"
  local t
  t=$(mktemp -d)
  hit_once "$t/ref" "$BASE" "$token" "$method" "$path" "$body" "$ver"
  hit_once "$t/nat" "$NATIVE" "$token" "$method" "$path" "$body" "$ver"
  local rs ns rb nb rbn nbn
  rs=$(cat "$t/ref.status"); ns=$(cat "$t/nat.status")
  rb=$(cat "$t/ref.body"); nb=$(cat "$t/nat.body")
  rbn=$(printf '%s' "$rb" | normalize_json || true)
  nbn=$(printf '%s' "$nb" | normalize_json || true)
  printf 'CASE %s status ref=%s native=%s\n' "$name" "$rs" "$ns"
  if [ "$rs" != "$ns" ] || [ "$rbn" != "$nbn" ]; then
    echo "MISMATCH $name" >&2
    echo " ref body: $rb" >&2
    echo " nat body: $nb" >&2
    rm -rf "$t"
    return 1
  fi
  rm -rf "$t"
}

sh scripts/db-reset.sh >/dev/null
pkill -f airflow-execution 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/missing-routes-execution.log 2>&1 &)
ready=0
for _ in $(seq 1 60); do
  if curl -s -o /dev/null -m 1 "$NATIVE/execution/health"; then ready=1; break; fi
  sleep 1
done
if [ "$ready" != "1" ]; then
  echo "native execution API did not become ready" >&2
  tail -80 /tmp/missing-routes-execution.log >&2 || true
  exit 1
fi
cleanup() {
  pkill -f airflow-execution 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

# create runs with different logical dates
code1=$(curl -sS -o /tmp/clear1.json -w '%{http_code}' -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"clear_orig","logical_date":"2026-11-18T00:00:00Z"}' "$BASE/api/v2/dags/canary/dagRuns")
code2=$(curl -sS -o /tmp/clear2.json -w '%{http_code}' -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"clear_native","logical_date":"2026-11-19T00:00:00Z"}' "$BASE/api/v2/dags/canary/dagRuns")
echo "create clear_orig=$code1 clear_native=$code2"
[ "$code1" = "200" ] && [ "$code2" = "200" ]

$COMPOSE stop airflow-scheduler airflow-worker >/dev/null

MISSING="00000000-0000-0000-0000-0000000000ff"
CB_ORIG="0199c1f0-0000-7000-8000-000000000091"
CB_NATIVE="0199c1f0-0000-7000-8000-000000000092"
CT_ORIG="0199c1f0-0000-7000-8000-000000000093"
CT_NATIVE="0199c1f0-0000-7000-8000-000000000094"
CT_COMMIT_ORIG="0199c1f0-0000-7000-8000-000000000095"
CT_COMMIT_NATIVE="0199c1f0-0000-7000-8000-000000000096"

$COMPOSE exec -T airflow-apiserver python3 - <<PY
from uuid import UUID
from airflow.models.callback import Callback
from airflow.utils.session import create_session
from airflow.utils.state import CallbackState
ids = ["$CB_ORIG", "$CB_NATIVE"]
with create_session() as s:
    for i in ids:
        c = Callback()
        c.id = UUID(i)
        c.type = "executor"
        c.fetch_method = "import_path"
        c.data = {"path": "x.y", "kwargs": {}}
        c.state = CallbackState.QUEUED
        c.priority_weight = 1
        s.add(c)
PY
psql_q "insert into connection_test_request (id, token, connection_id, state, conn_type, created_at, updated_at, commit_on_success, commit_allows_update, is_encrypted, is_extra_encrypted) values
  ('$CT_ORIG','tok-orig','conn_x','pending','generic',now(),now(),false,false,false,false),
  ('$CT_NATIVE','tok-native','conn_x','pending','generic',now(),now(),false,false,false,false),
  ('$CT_COMMIT_ORIG','tok-commit-orig','conn_commit','pending','generic',now(),now(),true,true,false,false),
  ('$CT_COMMIT_NATIVE','tok-commit-native','conn_commit','pending','generic',now(),now(),true,true,false,false)" >/dev/null

fail=0

# callback exchange: one request per side
t=$(mktemp -d)
hit_once "$t/ref" "$BASE" "$(mint callback "$CB_ORIG")" PATCH "/execution/callbacks/$CB_ORIG/run" ""
hit_once "$t/nat" "$NATIVE" "$(mint callback "$CB_NATIVE")" PATCH "/execution/callbacks/$CB_NATIVE/run" ""
rs=$(cat "$t/ref.status"); ns=$(cat "$t/nat.status")
echo "CASE callback-exchange status ref=$rs native=$ns"
grep -qi 'Refreshed-API-Token:' "$t/ref.headers" && echo "ref has refresh header"
grep -qi 'Refreshed-API-Token:' "$t/nat.headers" && echo "native has refresh header"
if [ "$rs" != "$ns" ] || [ "$(cat "$t/ref.body")" != "$(cat "$t/nat.body")" ]; then
  echo "MISMATCH callback-exchange" >&2
  echo " ref body: $(cat "$t/ref.body")" >&2
  echo " nat body: $(cat "$t/nat.body")" >&2
  $COMPOSE logs --tail 60 airflow-apiserver >&2 || true
  fail=1
fi
if ! grep -qi 'Refreshed-API-Token:' "$t/ref.headers" || ! grep -qi 'Refreshed-API-Token:' "$t/nat.headers"; then
  echo "MISMATCH callback-exchange missing header" >&2
  fail=1
fi
rm -rf "$t"
psql_q "select id,state from callback where id in ('$CB_ORIG','$CB_NATIVE') order by id"

# connection test get
t=$(mktemp -d)
hit_once "$t/ref" "$BASE" "$(mint workload "$CT_ORIG")" GET "/execution/connection-tests/$CT_ORIG/connection" ""
hit_once "$t/nat" "$NATIVE" "$(mint workload "$CT_NATIVE")" GET "/execution/connection-tests/$CT_NATIVE/connection" ""
echo "CASE ct-get status ref=$(cat "$t/ref.status") native=$(cat "$t/nat.status")"
rbn=$(cat "$t/ref.body" | normalize_json || true); nbn=$(cat "$t/nat.body" | normalize_json || true)
if [ "$(cat "$t/ref.status")" != "$(cat "$t/nat.status")" ] || [ "$rbn" != "$nbn" ]; then echo "MISMATCH ct-get" >&2; echo " ref: $(cat "$t/ref.body")" >&2; echo " nat: $(cat "$t/nat.body")" >&2; fail=1; fi
rm -rf "$t"
psql_q "select id,state from connection_test_request where id in ('$CT_ORIG','$CT_NATIVE') order by id"

# connection test patch
t=$(mktemp -d)
hit_once "$t/ref" "$BASE" "$(mint workload "$CT_ORIG")" PATCH "/execution/connection-tests/$CT_ORIG" '{"state":"failed","result_message":"nope"}' ""
hit_once "$t/nat" "$NATIVE" "$(mint workload "$CT_NATIVE")" PATCH "/execution/connection-tests/$CT_NATIVE" '{"state":"failed","result_message":"nope"}' ""
echo "CASE ct-patch status ref=$(cat "$t/ref.status") native=$(cat "$t/nat.status")"
rbn=$(cat "$t/ref.body" | normalize_json || true); nbn=$(cat "$t/nat.body" | normalize_json || true)
if [ "$(cat "$t/ref.status")" != "$(cat "$t/nat.status")" ] || [ "$rbn" != "$nbn" ]; then echo "MISMATCH ct-patch" >&2; fail=1; fi
rm -rf "$t"
psql_q "select id,state,result_message from connection_test_request where id in ('$CT_ORIG','$CT_NATIVE') order by id"

# commit_on_success writes connection
t=$(mktemp -d)
hit_once "$t/refg" "$BASE" "$(mint workload "$CT_COMMIT_ORIG")" GET "/execution/connection-tests/$CT_COMMIT_ORIG/connection" ""
hit_once "$t/natg" "$NATIVE" "$(mint workload "$CT_COMMIT_NATIVE")" GET "/execution/connection-tests/$CT_COMMIT_NATIVE/connection" ""
hit_once "$t/ref" "$BASE" "$(mint workload "$CT_COMMIT_ORIG")" PATCH "/execution/connection-tests/$CT_COMMIT_ORIG" '{"state":"success","result_message":"ok"}' ""
hit_once "$t/nat" "$NATIVE" "$(mint workload "$CT_COMMIT_NATIVE")" PATCH "/execution/connection-tests/$CT_COMMIT_NATIVE" '{"state":"success","result_message":"ok"}' ""
echo "CASE ct-commit status ref=$(cat "$t/ref.status") native=$(cat "$t/nat.status")"
rbn=$(cat "$t/ref.body" | normalize_json || true); nbn=$(cat "$t/nat.body" | normalize_json || true)
if [ "$(cat "$t/ref.status")" != "$(cat "$t/nat.status")" ] || [ "$rbn" != "$nbn" ]; then echo "MISMATCH ct-commit" >&2; fail=1; fi
rm -rf "$t"
psql_q "select conn_id, conn_type, host, login, schema, port, extra, is_encrypted, is_extra_encrypted from connection where conn_id='conn_commit'"

# clear
psql_q "update dag set is_stale=false, has_import_errors=false where dag_id='canary'" >/dev/null
EXEC_TOKEN=$(mint execution "$(uuidgen | tr 'A-Z' 'a-z')")
t=$(mktemp -d)
hit_once "$t/ref" "$BASE" "$EXEC_TOKEN" POST "/execution/dag-runs/canary/clear_orig/clear" ""
hit_once "$t/nat" "$NATIVE" "$EXEC_TOKEN" POST "/execution/dag-runs/canary/clear_native/clear" ""
echo "CASE clear status ref=$(cat "$t/ref.status") native=$(cat "$t/nat.status")"
echo "  ref body: $(cat "$t/ref.body")"
echo "  nat body: $(cat "$t/nat.body")"
rbn=$(cat "$t/ref.body" | normalize_json || true); nbn=$(cat "$t/nat.body" | normalize_json || true)
if [ "$(cat "$t/ref.status")" != "$(cat "$t/nat.status")" ] || [ "$rbn" != "$nbn" ]; then echo "MISMATCH clear" >&2; fail=1; fi
rm -rf "$t"
psql_q "select run_id,state,clear_number from dag_run where run_id in ('clear_orig','clear_native') order by run_id"
psql_q "select run_id,task_id,state,try_number,max_tries from task_instance where dag_id='canary' and run_id in ('clear_orig','clear_native') and working_set order by run_id,task_id"

# errors
compare_case "clear-unknown-run" POST "/execution/dag-runs/canary/nope/clear" "$EXEC_TOKEN" "" "" || fail=1
compare_case "clear-unknown-dag" POST "/execution/dag-runs/nope/clear_orig/clear" "$EXEC_TOKEN" "" "" || fail=1
psql_q "update dag set has_import_errors=true where dag_id='canary'" >/dev/null
compare_case "clear-import-errors" POST "/execution/dag-runs/canary/clear_orig/clear" "$EXEC_TOKEN" "" "" || fail=1
psql_q "update dag set has_import_errors=false where dag_id='canary'" >/dev/null
compare_case "callback-unknown" PATCH "/execution/callbacks/$MISSING/run" "$(mint callback "$MISSING")" "" "" || fail=1
compare_case "callback-wrong-subject" PATCH "/execution/callbacks/$CB_ORIG/run" "$(mint callback "$MISSING")" "" "" || fail=1
compare_case "ct-wrong-subject" GET "/execution/connection-tests/$CT_ORIG/connection" "$(mint workload "$MISSING")" "" "" || fail=1

# second test for the same connection after a terminal one (active_connection_id must be released)
CT2_ORIG="0199c1f0-0000-7000-8000-000000000097"
CT2_NATIVE="0199c1f0-0000-7000-8000-000000000098"
psql_q "insert into connection_test_request (id, token, connection_id, state, conn_type, created_at, updated_at, commit_on_success, commit_allows_update, is_encrypted, is_extra_encrypted, active_connection_id) values
  ('$CT2_ORIG','tok2-orig','conn_x','pending','generic',now(),now(),false,false,false,false,'conn_x')" >/dev/null
t=$(mktemp -d)
hit_once "$t/ref" "$BASE" "$(mint workload "$CT2_ORIG")" GET "/execution/connection-tests/$CT2_ORIG/connection" ""
# release the slot on the shared DB before inserting the native-side row
hit_once "$t/refdone" "$BASE" "$(mint workload "$CT2_ORIG")" PATCH "/execution/connection-tests/$CT2_ORIG" '{"state":"failed","result_message":"done"}' "" >/dev/null
psql_q "insert into connection_test_request (id, token, connection_id, state, conn_type, created_at, updated_at, commit_on_success, commit_allows_update, is_encrypted, is_extra_encrypted, active_connection_id) values
  ('$CT2_NATIVE','tok2-native','conn_x','pending','generic',now(),now(),false,false,false,false,'conn_x')" >/dev/null
hit_once "$t/nat" "$NATIVE" "$(mint workload "$CT2_NATIVE")" GET "/execution/connection-tests/$CT2_NATIVE/connection" ""
echo "CASE ct-second-get status ref=$(cat "$t/ref.status") native=$(cat "$t/nat.status")"
rbn=$(cat "$t/ref.body" | normalize_json || true); nbn=$(cat "$t/nat.body" | normalize_json || true)
if [ "$(cat "$t/ref.status")" != "$(cat "$t/nat.status")" ] || [ "$rbn" != "$nbn" ]; then echo "MISMATCH ct-second-get" >&2; fail=1; fi
rm -rf "$t"

# commit_on_success updating an existing connection must not change team_name
psql_q "insert into connection (conn_id, conn_type, team_name, is_encrypted, is_extra_encrypted) values ('conn_team','generic','team_a',false,false) on conflict (conn_id) do update set team_name='team_a', conn_type='generic'" >/dev/null
CT_TEAM_ORIG="0199c1f0-0000-7000-8000-000000000099"
CT_TEAM_NATIVE="0199c1f0-0000-7000-8000-00000000009a"
psql_q "insert into connection_test_request (id, token, connection_id, state, conn_type, created_at, updated_at, commit_on_success, commit_allows_update, is_encrypted, is_extra_encrypted, team_name) values
  ('$CT_TEAM_ORIG','tok-team-orig','conn_team','pending','generic',now(),now(),true,true,false,false,'team_b'),
  ('$CT_TEAM_NATIVE','tok-team-native','conn_team','pending','generic',now(),now(),true,true,false,false,'team_b')" >/dev/null
t=$(mktemp -d)
hit_once "$t/refg" "$BASE" "$(mint workload "$CT_TEAM_ORIG")" GET "/execution/connection-tests/$CT_TEAM_ORIG/connection" ""
hit_once "$t/natg" "$NATIVE" "$(mint workload "$CT_TEAM_NATIVE")" GET "/execution/connection-tests/$CT_TEAM_NATIVE/connection" ""
hit_once "$t/ref" "$BASE" "$(mint workload "$CT_TEAM_ORIG")" PATCH "/execution/connection-tests/$CT_TEAM_ORIG" '{"state":"success","result_message":"ok"}' ""
hit_once "$t/nat" "$NATIVE" "$(mint workload "$CT_TEAM_NATIVE")" PATCH "/execution/connection-tests/$CT_TEAM_NATIVE" '{"state":"success","result_message":"ok"}' ""
echo "CASE ct-team-commit status ref=$(cat "$t/ref.status") native=$(cat "$t/nat.status")"
rbn=$(cat "$t/ref.body" | normalize_json || true); nbn=$(cat "$t/nat.body" | normalize_json || true)
if [ "$(cat "$t/ref.status")" != "$(cat "$t/nat.status")" ] || [ "$rbn" != "$nbn" ]; then echo "MISMATCH ct-team-commit" >&2; fail=1; fi
rm -rf "$t"
psql_q "select conn_id, conn_type, team_name from connection where conn_id='conn_team'"

# old previous in version window
OLDV="2025-09-01"
compare_case "prev-oldversion" GET "/execution/dag-runs/canary/previous?logical_date=2026-11-19T00:00:00Z" "$EXEC_TOKEN" "" "$OLDV" || fail=1
# previous validation errors (point 5)
compare_case "prev-missing-logical-date" GET "/execution/dag-runs/canary/previous" "$EXEC_TOKEN" "" "$OLDV" || fail=1
compare_case "prev-invalid-logical-date" GET "/execution/dag-runs/canary/previous?logical_date=not-a-date" "$EXEC_TOKEN" "" "$OLDV" || fail=1
compare_case "prev-invalid-state" GET "/execution/dag-runs/canary/previous?logical_date=2026-11-19T00:00:00Z&state=bogus" "$EXEC_TOKEN" "" "$OLDV" || fail=1

# connection test PATCH validation errors (point 6)
compare_case "ct-patch-nonterminal" PATCH "/execution/connection-tests/$CT2_ORIG" "$(mint workload "$CT2_ORIG")" '{"state":"pending"}' "" || fail=1
compare_case "ct-patch-missing-state" PATCH "/execution/connection-tests/$CT2_ORIG" "$(mint workload "$CT2_ORIG")" '{"result_message":"x"}' "" || fail=1
compare_case "ct-patch-extra-field" PATCH "/execution/connection-tests/$CT2_ORIG" "$(mint workload "$CT2_ORIG")" '{"state":"success","x":1}' "" || fail=1

echo "fail=$fail"
exit "$fail"
