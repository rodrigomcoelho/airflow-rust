#!/usr/bin/env bash
# Layer B: run the canary against a stack and print a normalised report on stdout.
#
#   harness/canary/run.sh                  # against the reference stack on 8080
#   harness/canary/run.sh http://host:port --token <jwt>
#
# The report is the golden: `diff <(harness/canary/run.sh) harness/canary/expected.txt`.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
TOKEN="${2:-$(cat rust/.dev-token)}"
COMPOSE="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml"

api() { curl -sS -m 30 -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' "$@"; }

if [ "${CANARY_SKIP_RESET:-0}" != "1" ]; then sh scripts/db-reset.sh >/dev/null; fi

for _ in $(seq 1 60); do
  code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "$BASE/api/v2/version" || true)
  [ "$code" = "200" ] && break
  sleep 1
done

unpaused=$(api -X PATCH -d '{"is_paused": false}' "$BASE/api/v2/dags/canary")
created=$(api -X POST -d '{"dag_run_id": "canary_manual_1", "logical_date": "2026-11-19T00:00:00Z", "conf": {}, "note": "canary note"}' \
  "$BASE/api/v2/dags/canary/dagRuns")

state=""
for _ in $(seq 1 120); do
  state=$(api "$BASE/api/v2/dags/canary/dagRuns/canary_manual_1" | sed -n 's/.*"state":"\([a-z_]*\)".*/\1/p')
  case "$state" in success|failed) break ;; esac
  sleep 1
done

norm() {
  .venv/bin/python -c '
import json, sys
TIME = {"hostname", "logical_date", "queued_at", "start_date", "end_date", "run_after",
        "last_scheduling_decision", "data_interval_start", "data_interval_end",
        "created_at", "partition_date", "duration", "timestamp", "id", "last_parse_duration", "last_parsed", "last_parsed_time", "queued_when", "scheduled_when", "pid"}
def walk(o):
    if isinstance(o, dict):
        return {k: ("<v>" if k in TIME else walk(v)) for k, v in o.items()}
    if isinstance(o, list):
        return [walk(x) for x in o]
    return o
print(json.dumps(walk(json.load(sys.stdin)), sort_keys=True, separators=(",", ":")))'
}

echo "# canary report"
echo "run_state=$state"
echo "unpaused=$(echo "$unpaused" | norm)"
echo "created=$(echo "$created" | norm)"
echo "tasks=$(api "$BASE/api/v2/dags/canary/tasks" | norm)"
echo "details=$(api "$BASE/api/v2/dags/canary/details" | norm)"
echo "variables=$(api "$BASE/api/v2/variables" | norm)"
echo "dagstats=$(api "$BASE/api/v2/dagStats" | norm)"
echo "dagruns=$(api "$BASE/api/v2/dags/canary/dagRuns?limit=1" | norm)"
echo "dagrun=$(api "$BASE/api/v2/dags/canary/dagRuns/canary_manual_1" | norm)"
echo "taskinstances=$(api "$BASE/api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances" | norm)"
echo "taskinstance=$(api "$BASE/api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances/flaky" | norm)"
echo "tries=$(api "$BASE/api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances/flaky/tries" | norm)"
echo "try1=$(api "$BASE/api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances/flaky/tries/1" | norm)"
echo "xcom=$(api "$BASE/api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances/produce/xcomEntries" | norm)"
$COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c \
  "select 'task ' || task_id || ' try=' || try_number || ' ' || state from task_instance where dag_id='canary' order by task_id, try_number"
$COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c \
  "select 'xcom ' || key || '=' || value::text from xcom_v2 x join task_instance t on t.id = x.task_instance_id where t.dag_id='canary' order by key, value::text"

# Clear last: it mutates the run, so every line above reads the untouched state.
clear_dry=$(api -X POST -d '{"dag_run_id": "canary_manual_1", "task_ids": ["produce"], "only_failed": false, "dry_run": true}' \
  "$BASE/api/v2/dags/canary/clearTaskInstances")
clear=$(api -X POST -d '{"dag_run_id": "canary_manual_1", "task_ids": ["flaky"], "only_failed": false, "dry_run": false, "reset_dag_runs": false, "note": "canary clear"}' \
  "$BASE/api/v2/dags/canary/clearTaskInstances")
clear_again=$(api -X POST -d '{"dag_run_id": "canary_manual_1", "task_ids": ["flaky"], "only_failed": false, "dry_run": false, "reset_dag_runs": false, "note": ""}' \
  "$BASE/api/v2/dags/canary/clearTaskInstances")
echo "cleardry=$(echo "$clear_dry" | norm)"
echo "cleared=$(echo "$clear" | norm)"
echo "clearedagain=$(echo "$clear_again" | norm)"
$COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c \
  "select 'after clear ' || task_id || ' try=' || try_number || ' ' || coalesce(state, 'null') || ' live=' || coalesce(working_set::text, 'null') from task_instance where dag_id='canary' order by id"

patched_run=$(api -X PATCH -d '{"note": "patched by the harness"}' \
  "$BASE/api/v2/dags/canary/dagRuns/canary_manual_1")
patched_ti=$(api -X PATCH -d '{"note": "ti note"}' \
  "$BASE/api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances/bash")
echo "patchedrun=$(echo "$patched_run" | norm)"
echo "patchedti=$(echo "$patched_ti" | norm)"
