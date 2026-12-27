#!/usr/bin/env bash
# `GET …/dagRuns/{run}/wait` (experimental NDJSON): pydantic `interval` errors, the XCom-specific
# 403, the 404, a queued run's repeated lines and the finished run's results.
# `unixname` is the process user (host user for Rust, `default` in the original container), so both
# sides mask it, like harness/worker/local.sh.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/wait-front.log 2>&1 &)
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
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
# A seed made on a clean stack has every Dag paused, and a paused Dag's run never starts.
psql_q "update dag set is_paused = false where dag_id = 'canary'" >/dev/null
$COMPOSE stop airflow-scheduler >/dev/null
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"wait_queued","logical_date":"2026-11-23T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
sh scripts/run-original-cli.sh users create --username wait_viewer --firstname Wait \
  --lastname Viewer --email wait@example.com --role Viewer --password waitpw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"wait_viewer","password":"waitpw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
# The FAB auth manager caches a user's permissions for 30s from its first request
# (`fab_auth_manager.py:184,310`); a user's first token request is the fresh read.
token() {
  curl -sS -X POST -H 'Content-Type: application/json' -d "{\"username\":\"$1\",\"password\":\"$2\"}" \
    "$BASE/auth/token" | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])'
}

call() {
  local label="$1" path="$2" token="${3:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -m 10 -w '\nstatus=%{http_code} type=%{content_type}\n' \
    -H "Authorization: Bearer $token" "$BASE$path"
}
stream() {
  local label="$1" path="$2" max_time="$3" token="${4:-$REST}"
  printf '### %s\n' "$label"
  set +e
  curl -sS --max-time "$max_time" -o /tmp/wait-line.txt \
    -w 'status=%{http_code} type=%{content_type}\n' \
    -H "Authorization: Bearer $token" "$BASE$path"
  echo "curl=$?"
  set -e
  cat /tmp/wait-line.txt
  printf 'lines=%s\n' "$(grep -c '' /tmp/wait-line.txt)"
}

{
  stream queued "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=1" 2.5
  stream queued-viewer "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=1" 2.5 "$VIEWER"
  call missing-interval "/api/v2/dags/canary/dagRuns/wait_queued/wait"
  call bad-interval "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=on"
  call zero-interval "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=0"
  call negative-interval "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=-1"
  call nan-interval "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=nan"
  call missing-run "/api/v2/dags/canary/dagRuns/nope/wait?interval=1"
  call missing-dag "/api/v2/dags/nodag/dagRuns/nope/wait?interval=1"
  call missing-run-result "/api/v2/dags/canary/dagRuns/nope/wait?interval=1&result=produce"

  # A role with the Dag Run read but not the XCom read gets the XCom-specific 403, before the 404.
  sh scripts/run-original-cli.sh roles create wait_no_xcom >/dev/null 2>&1
  sh scripts/run-original-cli.sh roles add-perms wait_no_xcom -a can_read -r "DAGs" "DAG Runs" >/dev/null 2>&1
  sh scripts/run-original-cli.sh roles add-perms wait_no_xcom -a menu_access -r "DAG Runs" >/dev/null 2>&1
  sh scripts/run-original-cli.sh users create --username wait_noxcom --firstname Wait \
    --lastname NoXcom --email noxcom@example.com --role Viewer --password nxpw >/dev/null 2>&1
  # A user's permissions are cached for 30s from its first request (`fab_auth_manager.py:184,310`),
  # so the role swap has to happen before the token request.
  psql_q "update ab_user_role ur set role_id = (select id from ab_role where name='wait_no_xcom')
          from ab_user u where u.id = ur.user_id and u.username = 'wait_noxcom'"
  NOXCOM=$(token wait_noxcom nxpw)
  call no-xcom-perm "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=1&result=produce" "$NOXCOM"
  call no-xcom-perm-missing "/api/v2/dags/canary/dagRuns/nope/wait?interval=1&result=produce" "$NOXCOM"
  stream no-xcom-perm-state "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=1" 2.5 "$NOXCOM"

  $COMPOSE start airflow-scheduler >/dev/null
  for _ in $(seq 1 60); do
    [ "$(psql_q "select state from dag_run where dag_id='canary' and run_id='wait_queued'")" = "success" ] && break
    sleep 1
  done
  printf '### finished-state\n'
  psql_q "select state from dag_run where dag_id='canary' and run_id='wait_queued'"
  [ "$(psql_q "select state from dag_run where dag_id='canary' and run_id='wait_queued'")" = "success" ] || {
    echo "the queued run did not finish" >&2
    exit 1
  }

  stream finished "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=0.5" 5
  stream result "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=0.5&result=produce" 5
  stream result-two "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=0.5&result=produce&result=consume" 5
  stream result-order "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=0.5&result=produce&result=bash" 5
  stream result-unknown "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=0.5&result=nope" 5
  stream result-empty "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=0.5&result=" 5
  stream finished-viewer "/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=0.5&result=produce" 5 "$VIEWER"

  printf '### headers\n'
  curl -sS -m 10 -D - -o /dev/null -H "Authorization: Bearer $REST" \
    "$BASE/api/v2/dags/canary/dagRuns/wait_queued/wait?interval=0.5" |
    grep -iE '^(content-type|vary):' | tr -d '\r'
  printf '### audit\n'
  psql_q "select count(*) from log where event like '%wait%'"
} > /tmp/wait-out.txt
cat /tmp/wait-out.txt
assert_native
