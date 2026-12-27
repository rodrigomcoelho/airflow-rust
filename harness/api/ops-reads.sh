#!/usr/bin/env bash
# Single import error and event log reads, including the per-file import-error authorization.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/ops-reads-front.log 2>&1 &)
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
# The dag-processor drops an import error once its file parses again; keep the seeded rows.
$COMPOSE stop airflow-dag-processor >/dev/null
REST="$(cat .dev-token)"
psql_q "insert into import_error (id, \"timestamp\", filename, source_reference, bundle_name, stacktrace)
        values (9001, '2026-11-19T00:00:00Z', 'no_dag.py', null, 'dags-folder', 'Traceback: boom'),
               (9002, '2026-11-19T00:00:01Z', 'canary.py', null, 'dags-folder', 'Traceback: canary')" >/dev/null
psql_q "insert into log (id, dttm, dag_id, task_id, run_id, map_index, try_number, event, logical_date,
                        owner, owner_display_name, extra, task_instance_id, team_name)
        values (9001, '2026-11-19T00:00:00Z', 'canary', 'bash', 'canary_manual_1', -1, 1,
                'test_event', '2026-11-19T00:00:00Z', 'airflow', 'Airflow Admin',
                '{\"k\": \"v\"}', null, null)" >/dev/null

sh scripts/run-original-cli.sh users create --username ops_viewer --firstname Ops \
  --lastname Viewer --email ops@example.com --role Viewer --password opspw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"ops_viewer","password":"opspw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

hit() {
  local who="$1" path="$2" token="${3:-$REST}"
  printf '### %s %s\n' "$who" "$path"
  curl -sS -o /tmp/ops-reads-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $token" "$BASE$path"
  cat /tmp/ops-reads-body.json
  echo
}

{
  hit admin /api/v2/eventLogs/9001
  hit admin /api/v2/eventLogs/999999
  hit admin /api/v2/eventLogs/x
  hit admin /api/v2/importErrors/9001
  hit viewer /api/v2/importErrors/9001 "$VIEWER"
  hit admin /api/v2/importErrors/9002
  hit viewer /api/v2/importErrors/9002 "$VIEWER"
  hit admin /api/v2/importErrors/999999
  hit admin /api/v2/importErrors/x
  hit admin /api/v2/importErrors
  hit admin '/api/v2/importErrors?filename_pattern=can'
  hit admin '/api/v2/importErrors?filename_pattern=~&order_by=-import_error_id'
  hit admin '/api/v2/importErrors?filename_prefix_pattern=no_dag&bundle_name=dags-folder&filename=no_dag.py'
  hit admin '/api/v2/importErrors?filename_pattern=canary%7Cmissing&bundle_name=missing'
  hit admin '/api/v2/importErrors?limit=-1'
  hit admin '/api/v2/importErrors?offset=-1'
  hit viewer /api/v2/importErrors "$VIEWER"
  hit viewer '/api/v2/importErrors?filename_pattern=can' "$VIEWER"
} > /tmp/ops-reads-out.txt
cat /tmp/ops-reads-out.txt
assert_native
