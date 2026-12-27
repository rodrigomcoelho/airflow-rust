#!/usr/bin/env bash
# `PUT /parseDagFile/{file_token}`: a registered file queues one priority request and writes one
# audit row, a bad token is 404, a file with no Dag needs REPARSE_ALL plus an import error, and a
# Viewer cannot reparse.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/reference.sh
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/parse-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() {
  kill_own target/debug/run-original-stack
  $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from dag where dag_id='canary'")" = "1" ] && break
  sleep 2
done
TOKEN=$(curl -sS -H "Authorization: Bearer $REST" "$BASE/api/v2/dags?limit=100&order_by=dag_id" \
  | .venv/bin/python -c 'import json,sys; print(next(d["file_token"] for d in json.load(sys.stdin)["dags"] if d["dag_id"] == "canary"))')
[ -n "$TOKEN" ] || { echo "no file_token for canary" >&2; exit 1; }
MISSING=$($COMPOSE exec -T airflow-apiserver python -c \
  'from itsdangerous import URLSafeSerializer; from airflow.configuration import conf; print(URLSafeSerializer(conf.get("api", "secret_key")).dumps({"bundle_name": "dags-folder", "relative_fileloc": "does-not-exist.py"}))')

sh scripts/run-original-cli.sh users create --username parse_viewer --firstname Parse \
  --lastname Viewer --email parse@example.com --role Viewer --password parsepw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"parse_viewer","password":"parsepw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

# Keep the queued request in the table and out of the dag-processor.
$COMPOSE stop airflow-dag-processor >/dev/null

call() {
  local who="$1" jwt="$2" file_token="$3" label="$4"
  printf '### PUT %s %s\n' "$label" "$who"
  curl -sS -o /tmp/parse-body.json -w 'status=%{http_code}\n' -X PUT \
    -H "Authorization: Bearer $jwt" "$BASE/api/v2/parseDagFile/$file_token"
  cat /tmp/parse-body.json
  echo
}

{
  call admin "$REST" "$TOKEN" canary
  printf '### requests\n'
  psql_q "select id || '|' || bundle_name || '|' || relative_fileloc
            from dag_priority_parsing_request order by id"
  printf '### audit\n'
  psql_q "select event || '|' || coalesce(dag_id, '-') || '|' || coalesce(task_id, '-') || '|' ||
                 coalesce(run_id, '-') || '|' || coalesce(owner, '-') || '|' || extra
            from log where event = 'reparse_dag_file' order by id"
  call admin "$REST" 'abc.def' bad-token
  call admin "$REST" "$MISSING" no-dag-no-error
  call viewer "$VIEWER" "$TOKEN" canary
  call viewer "$VIEWER" "$MISSING" no-dag-no-error
  printf '### requests-after\n'
  psql_q "select count(*) from dag_priority_parsing_request"
  printf '### audit-after\n'
  psql_q "select count(*) from log where event = 'reparse_dag_file'"
} > /tmp/parse-out.txt
cat /tmp/parse-out.txt
assert_native
