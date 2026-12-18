#!/usr/bin/env bash
# `POST .../dagRuns/{run}/clear`: the native full clear (archived attempts, successors, queued run,
# note), the dry-run/only_* proxies, the missing-run 404, the body 422 and the audit row.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/clear-run-front.log 2>&1 &)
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
REST="$(cat .dev-token)"
create() {
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$1\",\"logical_date\":\"$2\"}" \
    'http://localhost:8080/api/v2/dags/canary/dagRuns'
}
create clear_1 2026-11-19T00:00:00Z
create clear_2 2026-11-20T00:00:00Z
create clear_3 2026-11-21T00:00:00Z
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where run_id like 'clear_%' and task_id in ('bash','consume') and state='success'")" = "6" ] && break
  sleep 2
done
$COMPOSE stop airflow-scheduler >/dev/null
psql_q "update dag_run set state='success', run_after='2026-11-19T00:00:00.000001Z'
         where run_id in ('clear_1','clear_3')" >/dev/null
psql_q "update dag_run set state='failed', run_after='2026-11-20T00:00:00.000001Z' where run_id='clear_2'" >/dev/null
psql_q "delete from task_instance where run_id like 'clear_%' and task_id='flaky' and working_set is not true" >/dev/null
psql_q "update task_instance set state='success', try_number=1, retry_reason=null, retry_at=null
         where run_id like 'clear_%' and working_set and task_id in ('bash','consume','produce','flaky')" >/dev/null
psql_q "update task_instance set state=null, try_number=0
         where run_id like 'clear_%' and working_set and task_id='deferrable'" >/dev/null
psql_q "delete from rtif_v2 where task_instance_id in (
           select id from task_instance where run_id like 'clear_%' and task_id='flaky' and working_set)" >/dev/null
psql_q "update task_instance set start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z',
               duration=1.0, queued_dttm='2026-11-19T00:00:00.5Z',
               scheduled_dttm='2026-11-19T00:00:00.4Z', pid=123, hostname='worker-host',
               unixname='default'
         where run_id like 'clear_%'" >/dev/null
psql_q "update dag_version set created_at='2026-11-19T00:00:00Z' where dag_id='canary'" >/dev/null

call() {
  local label="$1" run="$2" body="$3"
  printf '### %s %s\n' "$run" "$label"
  curl -sS -o /tmp/clear-run-body.json -w 'status=%{http_code}\n' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' -d "$body" \
    "$BASE/api/v2/dags/canary/dagRuns/$run/clear"
  # The dry-run query has no ORDER BY (`services/public/dag_run.py:128-145`): sort its rows so the
  # comparison does not depend on the plan.
  .venv/bin/python - <<'PY'
import json
p = "/tmp/clear-run-body.json"
data = json.load(open(p))
items = data.get("task_instances") if isinstance(data, dict) else None
if isinstance(items, list):
    items.sort(key=lambda ti: (ti["task_id"], ti["map_index"]))
    open(p, "w").write(json.dumps(data, ensure_ascii=False, separators=(",", ":")))
PY
  sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g;
          s/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<t>/g' /tmp/clear-run-body.json
  echo
}

{
  call dry-run clear_1 '{"dry_run":true}'
  call full clear_1 '{"dry_run":false,"note":"resumed"}'
  printf '### runs\n'
  psql_q "select dr.run_id || '|' || dr.state || '|' || dr.clear_number || '|' ||
                 coalesce(n.content, '-')
            from dag_run dr left join dag_run_note n on n.dag_run_id = dr.id
           where dr.run_id like 'clear_%' order by dr.run_id"
  printf '### tis\n'
  psql_q "select run_id || '|' || task_id || '|' || try_number || '|' || coalesce(state, '-') || '|' || working_set
            from task_instance where run_id like 'clear_%' order by run_id, task_id, try_number"
  call only-failed clear_2 '{"dry_run":false,"only_failed":true}'
  call only-new clear_1 '{"dry_run":false,"only_new":true}'
  call missing nope '{"dry_run":false}'
  call invalid clear_3 '{"dry_run":false,"only_new":true,"only_failed":true}'
  call no-note clear_3 '{"dry_run":false}'
  printf '### runs-after\n'
  psql_q "select dr.run_id || '|' || dr.state || '|' || dr.clear_number || '|' ||
                 coalesce(n.content, '-')
            from dag_run dr left join dag_run_note n on n.dag_run_id = dr.id
           where dr.run_id like 'clear_%' order by dr.run_id"
  printf '### audit\n'
  psql_q "select event || '|' || coalesce(dag_id, '-') || '|' || coalesce(run_id, '-') || '|' ||
                 coalesce(owner, '-') || '|' || extra
            from log where event = 'clear_dag_run' order by id"
} > /tmp/clear-run-out.txt
cat /tmp/clear-run-out.txt
