#!/usr/bin/env bash
# `GET .../taskInstances/{task}/links`: the operator's extra links through the Python child, the
# null URL, a task without links, the missing coordinates and the query 422/400s.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/extra-links-front.log 2>&1 &)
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
  rm -f dags/extra_links_probe.py
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
rm -f dags/extra_links_probe.py
REST="$(cat .dev-token)"
cp harness/api/fixtures/extra_links_probe.py dags/extra_links_probe.py
for _ in $(seq 1 60); do
  $COMPOSE exec -T airflow-dag-processor airflow dags reserialize >/dev/null 2>&1 || true
  [ "$(psql_q "select count(*) from dag where dag_id = 'extra_links_probe'")" = "1" ] && break
  sleep 5
done
[ "$(psql_q "select count(*) from dag where dag_id = 'extra_links_probe'")" = "1" ] || {
  echo "extra_links_probe was not parsed" >&2
  exit 1
}
curl -sS -o /dev/null -X PATCH -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' "$BASE/api/v2/dags/extra_links_probe"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"links_1","logical_date":"2026-11-22T00:00:00Z"}' \
  "$BASE/api/v2/dags/extra_links_probe/dagRuns"
# The probe link's URL is the `_link_ProbeLink` XCom, so the task has to finish before the call.
for _ in $(seq 1 120); do
  [ "$(psql_q "select count(*) from task_instance where dag_id = 'extra_links_probe' and run_id = 'links_1' and state = 'success'")" = "2" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where dag_id = 'extra_links_probe' and run_id = 'links_1' and state = 'success'")" = "2" ] || {
  echo "extra_links_probe tasks did not succeed" >&2
  exit 1
}
# The task runner pushes each link's `get_link` result to its XCom; drop one to exercise the
# route's `url or None` mapping (the XComOperatorLink then answers the empty string).
psql_q "delete from xcom_v2
         where key = '_link_NullLink'
           and task_instance_id in (select id from task_instance
                                     where dag_id = 'extra_links_probe' and run_id = 'links_1')" >/dev/null

call() {
  local label="$1" path="$2"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/extra-links-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$path"
  .venv/bin/python -m json.tool /tmp/extra-links-body.json 2>/dev/null || cat /tmp/extra-links-body.json
  echo
}

RUN='/api/v2/dags/extra_links_probe/dagRuns/links_1/taskInstances'
{
  call probe "$RUN/linked/links"
  call probe-try "$RUN/linked/links?try_number=1"
  call no-links "$RUN/plain/links"
  call missing-task "$RUN/nope/links"
  call missing-run "/api/v2/dags/extra_links_probe/dagRuns/nope/taskInstances/linked/links"
  call missing-dag "/api/v2/dags/nope/dagRuns/links_1/taskInstances/linked/links"
  call region-index-without-id "$RUN/linked/links?region_index=0"
  call bad-region-index "$RUN/linked/links?region_index=-2"
  call bad-map-index "$RUN/linked/links?map_index=x"
  call bad-try "$RUN/linked/links?try_number=x"
} > /tmp/extra-links-out.txt
cat /tmp/extra-links-out.txt
assert_native
