#!/usr/bin/env bash
# A manual run's data interval comes from the Dag's timetable (a cron run covers the last complete
# period, not the point). Compared live between the reference api-server and the native front door.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/reference.sh
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
NATIVE="http://localhost:18092"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}
api() {
  curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' -d "$2" "$1/api/v2/dags/$3/dagRuns"
}

sh scripts/db-reset.sh >/dev/null
kill_own target/debug/run-original-stack
(PORT=18092 sh scripts/run-rust-server.sh > /tmp/manual-interval-server.log 2>&1 &)
cleanup() {
  kill_own target/debug/run-original-stack
}
trap cleanup EXIT
for _ in $(seq 1 60); do
  [ "$(curl -s -o /dev/null -m 1 -w '%{http_code}' "$NATIVE/api/v2/version")" = "200" ] && break
  sleep 1
done

check() {
  local dag="$1" logical="$2"
  # The unique `(dag_id, logical_date)` means the two sides cannot coexist: read one, delete, read
  # the other with the same logical date.
  psql_q "delete from dag_run where dag_id = '$dag'" >/dev/null
  local ref native
  ref=$(api "$BASE" "{\"dag_run_id\":\"interval_ref\",\"logical_date\":\"$logical\"}" "$dag")
  [ "$ref" = "200" ] || { echo "$dag: reference creation failed ($ref)" >&2; exit 1; }
  local reference
  reference=$(psql_q "select data_interval_start || '|' || data_interval_end from dag_run where dag_id = '$dag' and run_id = 'interval_ref'")
  psql_q "delete from dag_run where dag_id = '$dag'" >/dev/null
  native=$(api "$NATIVE" "{\"dag_run_id\":\"interval_native\",\"logical_date\":\"$logical\"}" "$dag")
  [ "$native" = "200" ] || { echo "$dag: native creation failed ($native)" >&2; exit 1; }
  local native_interval
  native_interval=$(psql_q "select data_interval_start || '|' || data_interval_end from dag_run where dag_id = '$dag' and run_id = 'interval_native'")
  echo "$dag: reference=$reference native=$native_interval"
  [ "$reference" = "$native_interval" ] || { echo "$dag: data interval differs" >&2; exit 1; }
  [ "$reference" != "|" ] || { echo "$dag: empty data interval" >&2; exit 1; }
}

check example_bash_operator 2026-11-19T13:37:00Z
check tutorial 2026-11-19T13:37:00Z
check canary 2026-11-19T13:37:00Z
# A plugin timetable: only its own Python code can infer the interval.
check example_workday_timetable 2026-11-19T13:37:00Z
echo "MANUAL INTERVAL MATCHES"
assert_native
