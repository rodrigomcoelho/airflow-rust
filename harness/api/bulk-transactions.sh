#!/usr/bin/env bash
# Bulk writes are one transaction per request: a database failure on the second entity leaves the
# first one unwritten and shows no database text, while a per-entity HTTP error keeps what was
# already written. A trigger injects the failure, the same way on both sides.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/bulk-transactions-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/bulk-transactions-front.log 2>&1 &)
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
  psql_q 'drop function if exists boom() cascade' >/dev/null 2>&1 || true
  $COMPOSE start airflow-scheduler airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
# Nothing else may write the rows under test.
$COMPOSE stop airflow-scheduler airflow-dag-processor >/dev/null
for run in a_ok:19 boom:20 ti_upd:21 ti_del:22 ti_conflict:23; do
  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"${run%:*}\",\"logical_date\":\"2026-11-${run#*:}T00:00:00Z\"}" \
    http://localhost:8080/api/v2/dags/canary/dagRuns
done
psql_q "create function boom() returns trigger language plpgsql as
        \$\$ begin raise exception 'boom-secret'; end \$\$" >/dev/null
# $1: name, $2: event and table, $3: condition
arm() { psql_q "create trigger $1 before $2 for each row when ($3) execute function boom()" >/dev/null; }

call() {
  local label="$1" path="$2" body="$3" status
  printf '### %s\n' "$label"
  status=$(curl -sS -o /tmp/bulk-transactions-body -w '%{http_code}' -X PATCH \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' -d "$body" "$BASE$path")
  printf 'status=%s\n' "$status"
  # A 500 body differs by design; it only must not carry the database's text.
  if [ "$status" = 500 ]; then
    grep -q boom-secret /tmp/bulk-transactions-body && echo 'database text in the body' || echo 'no database text'
  else
    cat /tmp/bulk-transactions-body
    echo
  fi
}
rows() { psql_q "$1"; }
RUNS="select run_id, state, coalesce(n.content, '-') from dag_run r
        left join dag_run_note n on n.dag_run_id = r.id order by run_id"
tis() {
  rows "select t.task_id, coalesce(t.state, '-'), coalesce(n.content, '-') from task_instance t
          left join task_instance_note n on n.ti_id = t.id
         where t.run_id = '$1' and t.task_id in ('bash','produce') and t.working_set order by 1"
}

# Both start paused, so that the request changes both rows (no change, no UPDATE in the reference).
psql_q "update dag set is_paused=true where dag_id in ('canary','example_task_state_store_mapped')" >/dev/null
arm boom_dag 'update on dag' "new.dag_id = 'example_task_state_store_mapped'"
call dags /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[
  {"dag_id":"canary","is_paused":false},{"dag_id":"example_task_state_store_mapped","is_paused":false}]}]}'
rows "select dag_id, is_paused from dag
       where dag_id in ('canary','example_task_state_store_mapped') order by 1"

arm boom_note 'insert on dag_run_note' "new.content = 'boom'"
call dag-run-update /api/v2/dags/canary/dagRuns '{"actions":[{"action":"update","entities":[
  {"dag_run_id":"a_ok","state":"failed","note":"first"},{"dag_run_id":"boom","note":"boom"}]}]}'
rows "$RUNS"

arm boom_run 'delete on dag_run' "old.run_id = 'boom'"
call dag-run-delete /api/v2/dags/canary/dagRuns \
  '{"actions":[{"action":"delete","entities":["a_ok","boom"]}]}'
rows "$RUNS"

arm boom_ti_note 'insert on task_instance_note' "new.content = 'boom'"
call ti-update /api/v2/dags/canary/dagRuns/ti_upd/taskInstances '{"actions":[{"action":"update","entities":[
  {"task_id":"bash","new_state":"success","note":"first"},{"task_id":"produce","note":"boom"}]}]}'
tis ti_upd

arm boom_ti 'delete on task_instance' "old.run_id = 'ti_del' and old.task_id = 'produce'"
call ti-delete /api/v2/dags/canary/dagRuns/ti_del/taskInstances \
  '{"actions":[{"action":"delete","entities":["bash","produce"]}]}'
tis ti_del

# A per-entity HTTP error is not a failure of the request: what came before it stays. One entity per
# action: the reference walks the entities of one action as a set, in no fixed order.
call ti-first /api/v2/dags/canary/dagRuns/ti_conflict/taskInstances \
  '{"actions":[{"action":"update","entities":[{"task_id":"produce","new_state":"success"}]}]}'
call ti-conflict /api/v2/dags/canary/dagRuns/ti_conflict/taskInstances '{"actions":[{"action":"update","entities":[
  {"task_id":"bash","note":"before"}]},{"action":"update","entities":[
  {"task_id":"produce","new_state":"success","note":"refused"}]}]}'
tis ti_conflict

arm boom_var 'insert on variable' "new.key = 'bulk_tx_boom'"
call variables /api/v2/variables '{"actions":[{"action":"create","entities":[
  {"key":"bulk_tx_a","value":"1"},{"key":"bulk_tx_boom","value":"2"}]}]}'
rows "select key from variable where key like 'bulk\_tx\_%' order by 1"

if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  echo "bulk writes fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
