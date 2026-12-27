#!/usr/bin/env bash
# Task and Dag detail reads: `client_defaults.tasks` defaults, the v3 `_task_display_name` and the
# latest serialized Dag version (the details fields must come from version 2, not an arbitrary row).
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/tasks-front.log 2>&1 &)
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
$COMPOSE stop airflow-dag-processor >/dev/null

V1="(select id from dag_version where dag_id = 'canary' and version_number = 1)"
BASH_INDEX=$(psql_q "select ord - 1
  from jsonb_array_elements(
    (select data->'dag'->'tasks' from serialized_dag where dag_version_id = $V1)
  ) with ordinality as t(elem, ord)
  where elem->'__var'->>'task_id' = 'bash'")
DEFAULTS='{"tasks":{"owner":"sdk-owner","queue":"sdk-queue","pool":"sdk-pool","trigger_rule":"all_done","retries":5,"pool_slots":3,"priority_weight":7,"execution_timeout":45.0,"retry_exponential_backoff":2.0}}'
psql_q "insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, created_at, last_updated)
        values ('10000000-0000-4000-8000-000000000002', 2, 'canary', 'dags-folder', null, now(), now())" >/dev/null
psql_q "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
        select '20000000-0000-4000-8000-000000000002', s.dag_id,
               jsonb_set(
                 jsonb_set(
                   jsonb_set(s.data, '{dag,doc_md}', '\"latest version docs\"'),
                   '{client_defaults}', '$DEFAULTS'::jsonb),
                 array['dag','tasks','$BASH_INDEX','__var','_task_display_name'],
                 '\"Pretty bash\"'),
               now(), now(), repeat('a', 32), '10000000-0000-4000-8000-000000000002'
        from serialized_dag s where s.dag_version_id = $V1" >/dev/null

REST="$(cat .dev-token)"
TASK_KEYS='["task_id","task_display_name","owner","retries","queue","pool","pool_slots","trigger_rule","priority_weight","execution_timeout","retry_delay","retry_exponential_backoff","depends_on_past","wait_for_downstream","weight_rule","ui_color","ui_fgcolor","is_mapped"]'
show() {
  local label="$1" path="$2" mode="$3"
  printf '### %s\n' "$label"
  curl -sS -m 20 -H "Authorization: Bearer $REST" "$BASE$path" > /tmp/tasks-body.json
  .venv/bin/python - "$mode" "$TASK_KEYS" <<'PY'
import json, sys
data = json.load(open("/tmp/tasks-body.json"))
mode, task_keys = sys.argv[1], json.loads(sys.argv[2])
if mode == "tasks":
    print(json.dumps([{k: task.get(k) for k in task_keys} for task in data["tasks"]], sort_keys=True))
elif mode == "task":
    print(json.dumps({k: data.get(k) for k in task_keys}, sort_keys=True))
else:
    keys = ["doc_md", "catchup", "params", "render_template_as_native_obj", "start_date",
            "end_date", "is_paused_upon_creation", "template_search_path"]
    out = {k: data.get(k) for k in keys}
    out["latest_version"] = data["latest_dag_version"]["version_number"]
    print(json.dumps(out, sort_keys=True))
PY
  echo
}

{
  show tasks '/api/v2/dags/canary/tasks' tasks
  show task-bash '/api/v2/dags/canary/tasks/bash' task
  show task-flaky '/api/v2/dags/canary/tasks/flaky' task
  show details '/api/v2/dags/canary/details' details
} > /tmp/tasks-out.txt
cat /tmp/tasks-out.txt
assert_native
