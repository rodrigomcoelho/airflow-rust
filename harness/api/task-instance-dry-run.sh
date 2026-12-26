#!/usr/bin/env bash
# `PATCH .../taskInstances/{task}/dry_run` (and the `/{map_index}/dry_run` variant): the would-be
# TaskInstance response without a write, the downstream selection, the audit (none), the 404/403.
# `unixname` is the process user (host user for Rust, `default` in the original container), so both
# sides mask it, like harness/worker/local.sh.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/dry-run-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/dry-run-front.log 2>&1 &)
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
$COMPOSE stop airflow-scheduler >/dev/null
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"dry_1","logical_date":"2026-11-22T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='dry_1'")" = "5" ] && break
  sleep 1
done
sh scripts/run-original-cli.sh users create --username dry_viewer --firstname Dry \
  --lastname Viewer --email dry@example.com --role Viewer --password drypw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"dry_viewer","password":"drypw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

call() {
  local label="$1" path="$2" body="$3" token="${4:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/dry-run-body.json -w 'status=%{http_code}\n' -X PATCH \
    -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "$body" "$BASE$path"
  if [ "$label" = "dry-downstream" ]; then
    # The reference returns a Python set of altered TIs; sort the set for a stable comparison.
    .venv/bin/python -c 'import json; d=json.load(open("/tmp/dry-run-body.json")); d["task_instances"].sort(key=lambda ti: ti["task_id"]); print(json.dumps(d, indent=4))' 2>/dev/null ||
      cat /tmp/dry-run-body.json
  else
    .venv/bin/python -m json.tool /tmp/dry-run-body.json 2>/dev/null || cat /tmp/dry-run-body.json
  fi | sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g; s/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<ts>/g; s/"unixname": "[^"]*"/"unixname": "<user>"/g'
  echo
}
ti() { psql_q "select ti.task_id || '|' || coalesce(ti.state, '-') || '|' || coalesce(n.content, '-')
                from task_instance ti left join task_instance_note n on n.ti_id = ti.id
                where ti.dag_id='canary' and ti.run_id='dry_1' and ti.working_set
                order by ti.task_id"; }

BASE_PATH="/api/v2/dags/canary/dagRuns/dry_1/taskInstances"
{
  call dry-state "$BASE_PATH/bash/dry_run" '{"new_state":"success"}'
  printf '### state-after-dry\n'; ti
  call normal-state "$BASE_PATH/bash" '{"new_state":"success"}'
  printf '### state-after-normal\n'; ti
  call dry-downstream "$BASE_PATH/produce/dry_run" '{"new_state":"failed","include_downstream":true}'
  printf '### state-after-dry2\n'; ti
  call normal-downstream "$BASE_PATH/produce" '{"new_state":"failed","include_downstream":true}'
  printf '### state-after-normal2\n'; ti
  call dry-map-path "$BASE_PATH/consume/0/dry_run" '{"new_state":"success"}'
  call mapped-missing "$BASE_PATH/consume/0" '{"note":"mapped"}'
  call dry-empty "$BASE_PATH/consume/dry_run" '{}'
  call dry-missing "$BASE_PATH/nope/dry_run" '{"new_state":"success"}'
  call dry-viewer "$BASE_PATH/consume/dry_run" '{"new_state":"success"}' "$VIEWER"
  call dry-invalid "$BASE_PATH/consume/dry_run" '{"new_state":"running"}'
  printf '### audit\n'
  psql_q "select task_id || '|' || extra from log where event='patch_task_instance' order by id"
} > /tmp/dry-run-out.txt
if [ "$MODE" = "--rust" ] && grep -Eq '^PATCH /api/v2/dags/[^ ]+/dagRuns/[^ ]+/taskInstances/[^/]+/[0-9]+$' "$FALLBACK_LOG"; then
  echo "mapped task-instance patch fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/dry-run-out.txt
