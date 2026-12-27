#!/usr/bin/env bash
# `PATCH …/taskGroupInstances/{group}` and its `dry_run`: the group's nested tasks, the note, the
# 404s, the already-in-state 409, include_upstream/include_downstream, the update mask and the audit.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/group-front.log 2>&1 &)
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
  rm -f dags/task_group_probe.py
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
rm -f dags/task_group_probe.py
cp harness/api/fixtures/task_group_probe.py dags/task_group_probe.py
for _ in $(seq 1 60); do
  $COMPOSE exec -T airflow-dag-processor airflow dags reserialize >/dev/null 2>&1 || true
  [ "$(psql_q "select count(*) from dag where dag_id = 'task_group_probe'")" = "1" ] && break
  sleep 5
done
[ "$(psql_q "select count(*) from dag where dag_id = 'task_group_probe'")" = "1" ] || {
  echo "task_group_probe was not parsed" >&2
  exit 1
}

$COMPOSE stop airflow-scheduler >/dev/null
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"group_1","logical_date":"2026-11-23T00:00:00Z"}' \
  "$BASE/api/v2/dags/task_group_probe/dagRuns"
$COMPOSE start airflow-scheduler >/dev/null
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance
               where dag_id='task_group_probe' and run_id='group_1' and working_set")" = "7" ] && break
  sleep 1
done
$COMPOSE stop airflow-scheduler >/dev/null
# The scheduler may have started tasks before it stopped; reset the columns the runner writes so both
# sides patch the same pending rows.
psql_q "update task_instance
           set state = null, start_date = null, end_date = null, duration = null, try_number = 0,
               hostname = '', pid = null, executor = null, queued_dttm = null, scheduled_dttm = null,
               queued_by_job_id = null, last_heartbeat_at = null, external_executor_id = null,
               trigger_id = null, updated_at = now()
         where dag_id = 'task_group_probe' and run_id = 'group_1' and working_set" >/dev/null

sh scripts/run-original-cli.sh users create --username group_viewer --firstname Group \
  --lastname Viewer --email group@example.com --role Viewer --password grouppw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"group_viewer","password":"grouppw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

mask() { sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g; s/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<ts>/g; s/"unixname": "[^"]*"/"unixname": "<user>"/g'; }
render() {
  .venv/bin/python - <<'PY' 2>/dev/null || cat /tmp/group-body.json
import json
data = json.load(open("/tmp/group-body.json"))
if isinstance(data, dict) and isinstance(data.get("task_instances"), list):
    data["task_instances"].sort(key=lambda ti: (ti["task_id"], ti["map_index"]))
print(json.dumps(data, indent=2))
PY
}
call() {
  local label="$1" path="$2" body="$3" token="${4:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -m 20 -o /tmp/group-body.json -w 'status=%{http_code}\n' -X PATCH \
    -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "$body" "$BASE$path"
  render | mask
  echo
}
states() {
  psql_q "select ti.task_id || '|' || coalesce(ti.state, '-') || '|' || coalesce(n.content, '-')
          from task_instance ti left join task_instance_note n on n.ti_id = ti.id
          where ti.dag_id = 'task_group_probe' and ti.run_id = 'group_1' and ti.working_set
          order by ti.task_id"
}

BASE_PATH="/api/v2/dags/task_group_probe/dagRuns/group_1/taskGroupInstances"
{
  call no-group "$BASE_PATH/nothere" '{"new_state":"failed"}'
  call no-tis "/api/v2/dags/task_group_probe/dagRuns/nope/taskGroupInstances/outer" '{"new_state":"failed"}'
  call outer-failed "$BASE_PATH/outer" '{"new_state":"failed"}'
  printf '### states-after-failed\n'; states
  call outer-again "$BASE_PATH/outer" '{"new_state":"failed"}'
  call inner-note "$BASE_PATH/outer.inner" '{"note":"group note"}'
  printf '### states-after-note\n'; states
  call outer-dry "$BASE_PATH/outer/dry_run" '{"new_state":"success"}'
  printf '### states-after-dry\n'; states
  call outer-success-downstream "$BASE_PATH/outer" '{"new_state":"success","include_downstream":true}'
  printf '### states-after-success\n'; states
  call inner-failed-upstream "$BASE_PATH/outer.inner" '{"new_state":"failed","include_upstream":true}'
  printf '### states-after-upstream\n'; states
  call mask-note "$BASE_PATH/outer?update_mask=note" '{"new_state":"success","note":"masked"}'
  printf '### states-after-mask\n'; states
  call empty-body "$BASE_PATH/outer" '{}'
  call bad-state "$BASE_PATH/outer" '{"new_state":"running"}'
  call viewer-dry "$BASE_PATH/outer/dry_run" '{"new_state":"failed"}' "$VIEWER"
  printf '### audit\n'
  psql_q "select event || '|' || coalesce(dag_id, '-') || '|' || coalesce(task_id, '-') || '|' ||
                 coalesce(run_id, '-') || '|' || extra
          from log where event = 'patch_task_group_instances' order by id"
} > /tmp/group-out.txt
cat /tmp/group-out.txt
assert_native
