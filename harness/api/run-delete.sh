#!/usr/bin/env bash
# `DELETE /dags/{dag_id}/dagRuns/{run}`: 204 for queued/success/failed (TIs cascade), 409 for a
# running run, 404 for an unknown one.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/run-delete-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 1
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
  # Distinct logical dates: `dag_run` has a unique (dag_id, logical_date) index.
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$1\",\"logical_date\":\"$2\"}" \
    "$BASE/api/v2/dags/canary/dagRuns"
}
delete() {
  printf 'delete %s -> ' "$1"
  curl -sS -o /tmp/run-delete-body.json -w '%{http_code}\n' -X DELETE \
    -H "Authorization: Bearer $REST" "$BASE/api/v2/dags/$2/dagRuns/$1"
  [ -s /tmp/run-delete-body.json ] && { cat /tmp/run-delete-body.json; echo; }
  true
}

{
  create delete_queued 2026-11-19T00:00:00Z
  create delete_success 2026-11-20T00:00:00Z
  create delete_running 2026-11-21T00:00:00Z
  for _ in $(seq 1 60); do
    [ "$(psql_q "select count(*) from task_instance where run_id like 'delete_%'")" -ge 5 ] && break
    sleep 1
  done
  curl -sS -o /dev/null -X PATCH -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d '{"state":"success"}' "$BASE/api/v2/dags/canary/dagRuns/delete_success"
  # The scheduler would promote `delete_queued` to running between the setup and the DELETE, so it
  # has to stay out of the way; the state is reset while it is stopped.
  $COMPOSE stop airflow-scheduler >/dev/null
  psql_q "update dag_run set state='queued', start_date=null, end_date=null where run_id='delete_queued'" >/dev/null
  psql_q "update dag_run set state='running' where run_id='delete_running'" >/dev/null
  printf 'rows-before=%s|%s\n' \
    "$(psql_q "select count(*) from dag_run where run_id like 'delete_%'")" \
    "$(psql_q "select count(*) from task_instance where run_id like 'delete_%'")"
  delete delete_queued canary
  delete delete_success canary
  delete delete_running canary
  delete no_such_run canary
  delete no_such_run no_such_dag
  printf 'rows-after=%s|%s\n' \
    "$(psql_q "select count(*) from dag_run where run_id like 'delete_%'")" \
    "$(psql_q "select count(*) from task_instance where run_id like 'delete_%'")"
} > /tmp/run-delete-out.txt
cat /tmp/run-delete-out.txt
assert_native
