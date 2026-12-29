#!/usr/bin/env bash
# A/B of the params check on run creation: the REST trigger, asset materialization and the
# execution API trigger refuse a missing or invalid param with the same status and body, and
# create nothing.
#
#   sh harness/api/trigger-params.sh            # reference
#   sh harness/api/trigger-params.sh --rust     # native
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/reference.sh
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
P() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null | tr -d '\r'; }
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
PROBE=trigger_params_probe
WORK="/tmp/trigger-params-$([ "$MODE" = "--rust" ] && echo rust || echo original)"
rm -rf "$WORK" && mkdir -p "$WORK"

FRONT=""
DAGS_DIR=""
cleanup() {
  [ -z "$FRONT" ] || kill "$FRONT" 2>/dev/null || true
  kill_own target/debug/run-original-stack
  pkill -f "airflow-execution" 2>/dev/null || true
  [ -z "$DAGS_DIR" ] || rm -f "$DAGS_DIR/$PROBE.py"
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
TOKEN="$(cat .dev-token)"
API_CTR=$($COMPOSE ps -q airflow-apiserver)
DAGS_DIR=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/opt/airflow/dags"}}{{.Source}}{{end}}{{end}}' "$API_CTR")
[ -n "$DAGS_DIR" ] || { echo "cannot find the stack's dags mount" >&2; exit 1; }
cp "harness/api/fixtures/$PROBE.py" "$DAGS_DIR/"
$COMPOSE restart airflow-dag-processor >/dev/null
for _ in $(seq 1 120); do
  ASSET=$(P "select asset_id from task_outlet_asset_reference where dag_id = '$PROBE'")
  [ -n "$ASSET" ] && break
  sleep 2
done
if [ -z "$ASSET" ]; then
  echo "the params probe Dag was not parsed" >&2
  P "select filename || '|' || coalesce(stacktrace, '') from import_error" >&2 || true
  exit 1
fi

BASE=http://localhost:8080
EXECUTION=http://localhost:8080
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  PORT=18080 sh scripts/run-rust-server.sh > "$WORK/front.log" 2>&1 &
  FRONT=$!
  pkill -f "airflow-execution" 2>/dev/null || true
  (sh scripts/run-rust-execution.sh > "$WORK/execution.log" 2>&1 &)
  BASE=http://localhost:18080
  EXECUTION=http://localhost:18093
  for url in "$BASE/api/v2/version" "$EXECUTION/execution/health"; do
    code=""
    for _ in $(seq 1 150); do
      code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' "$url" || true)
      [ "$code" = "200" ] && break
      sleep 2
    done
    [ "$code" = "200" ] || { echo "$url did not become healthy" >&2; tail -30 "$WORK"/*.log >&2; exit 1; }
  done
fi

# Refused bodies print whole; a created run has ids and times, so only its status prints.
call() {
  local label="$1" token="$2" url="$3" body="$4" status
  status=$(curl -sS -o "$WORK/body" -w '%{http_code}' -X POST -H "Authorization: Bearer $token" \
    -H 'Content-Type: application/json' -d "$body" "$url")
  printf '### %s status=%s\n' "$label" "$status"
  case "$status" in 2*) ;; *) cat "$WORK/body"; echo ;; esac
}
rest() { call "rest $1" "$TOKEN" "$BASE/api/v2/dags/$PROBE/dagRuns" "{\"dag_run_id\":\"rest_$1\",\"logical_date\":null$2}"; }
operator() { call "operator $1" "$TASK_TOKEN" "$EXECUTION/execution/dag-runs/$PROBE/operator_$1" "{$2}"; }

rest no-conf ''
rest missing ',"conf":{"size":2}'
rest wrong-type ',"conf":{"n":"abc"}'
rest null ',"conf":{"n":null}'
rest below-minimum ',"conf":{"n":1,"size":0}'
rest valid ',"conf":{"n":1,"undeclared":"x"}'
call materialize "$TOKEN" "$BASE/api/v2/assets/$ASSET/materialize" '{"dag_run_id":"mat_bad","logical_date":null}'
# The execution API wants the calling task instance to exist: the run the valid REST call made.
now=$(date +%s)
b64() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | b64)
payload=$(printf '{"sub":"%s","scope":"execution","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
  "$(P "select id from task_instance where dag_id = '$PROBE' and run_id = 'rest_valid'")" "$(uuidgen | tr -d '-')" "$now" "$((now + 3600))" "$now" | b64)
TASK_TOKEN="$header.$payload.$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | b64)"

operator no-conf ''
operator wrong-type '"conf":{"n":"abc"}'
operator valid '"conf":{"n":2}'
printf '### runs\n'
P "select run_id || '|' || run_type || '|' || conf::text from dag_run where dag_id = '$PROBE' order by run_id"
[ "$(P "select count(*) from dag_run where dag_id = '$PROBE'")" = "2" ] || { echo "expected only the two valid runs" >&2; exit 1; }
if [ "$MODE" = "--rust" ]; then assert_native; fi
