#!/usr/bin/env bash
# `POST dagRuns/list` and `POST taskInstances/list`: the same request goes to the original and to
# the Rust front door over one database; status and whole body must match, and so must the audit
# rows the task-instance list writes.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
ORIGINAL="http://localhost:8080"
RUST="http://localhost:18080"
export FALLBACK_LOG=/tmp/batch-lists-fallback.log

sh scripts/db-reset.sh >/dev/null
rm -f "$FALLBACK_LOG"
kill_own target/debug/run-original-stack
cleanup() {
  kill_own target/debug/run-original-stack
  $COMPOSE start airflow-scheduler airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT
(PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/batch-lists-front.log 2>&1 &)
for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' "$RUST/api/v2/version" || true)
  [ "$code" = "200" ] && break
  sleep 2
done
[ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
export TOKEN="$(cat .dev-token)"

psql_q "update dag set is_paused=false where dag_id in ('canary', 'example_task_group')" >/dev/null
for run in "canary one 2026-11-19" "canary two 2026-11-20" "example_task_group three 2026-11-21"; do
  set -- $run
  curl -sSf -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$2\",\"logical_date\":\"$3T00:00:00Z\",\"conf\":{\"team\":\"$2\"}}" \
    "$ORIGINAL/api/v2/dags/$1/dagRuns"
done
for _ in $(seq 1 120); do
  [ "$(psql_q "select count(*) from dag_run where state in ('success','failed')")" -ge 3 ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag_run where state in ('success','failed')")" -ge 3 ] ||
  { echo "the runs did not finish" >&2; exit 1; }

# The scheduler would overwrite these rows; the filters and sorts need known values.
$COMPOSE stop airflow-scheduler airflow-dag-processor >/dev/null
psql_q "update dag_run set start_date=run_after + interval '1 second',
          end_date=run_after + interval '3 seconds' where run_id <> 'two';
        update dag_run set state='failed', end_date=null where run_id='two';
        update task_instance set state=null, start_date=null, end_date=null, duration=null
         where run_id='two';
        update task_instance set state='failed', duration=5, pool='default_pool', queue='other'
         where run_id='one' and task_id='bash';
        insert into job (id, job_type, state, latest_heartbeat, start_date, hostname, unixname)
          values (900001, 'TriggererJob', 'running', '2026-11-20T01:00:00Z', '2026-11-20T00:00:00Z', 'h', 'airflow');
        insert into trigger (id, classpath, kwargs, created_date, triggerer_id)
          values (900001, 'airflow.providers.standard.triggers.temporal.DateTimeTrigger', '{}',
                  '2026-11-20T00:00:00.5Z', 900001);
        update task_instance set state='deferred', trigger_id=900001
         where run_id='two' and task_id='bash'" >/dev/null

python3 - <<'PY'
import json, os, sys, urllib.error, urllib.request

token = os.environ["TOKEN"]
failures = 0

def send(base, path, body, content_type, auth):
    headers = {}
    if auth:
        headers["Authorization"] = "Bearer " + auth
    if content_type:
        headers["Content-Type"] = content_type
    request = urllib.request.Request(base + path, data=body, headers=headers, method="POST")
    if not content_type:
        request.add_unredirected_header("Content-type", "")
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            status, raw = response.status, response.read()
    except urllib.error.HTTPError as error:
        status, raw = error.code, error.read()
    try:
        return status, json.loads(raw)
    except ValueError:
        return status, raw.decode()

def case(path, body, content_type="application/json", auth=token):
    global failures
    data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
    original = send("http://localhost:8080", path, data, content_type, auth)
    rust = send("http://localhost:18080", path, data, content_type, auth)
    rows = ""
    if isinstance(original[1], dict):
        for key in ("dag_runs", "task_instances"):
            if key in original[1]:
                rows = "total=%s rows=%d" % (original[1]["total_entries"], len(original[1][key]))
    same = original == rust
    failures += not same
    print("%s %s %s %s -> %s %s" % ("ok  " if same else "DIFF", path, data.decode()[:90],
                                    content_type, original[0], rows))
    if not same:
        print("  original:", json.dumps(original)[:1500])
        print("  rust:    ", json.dumps(rust)[:1500])

runs = "/api/v2/dags/~/dagRuns/list"
tis = "/api/v2/dags/~/dagRuns/~/taskInstances/list"

for body in [
    {}, {"dag_ids": ["canary"]}, {"dag_ids": []}, {"dag_ids": ["nope"]},
    {"states": ["failed"]}, {"states": [None]}, {"states": [None, "success"]}, {"states": []},
    {"page_limit": 1, "page_offset": 1}, {"page_limit": 0}, {"page_limit": "2"},
    {"page_limit": 100000}, {"order_by": "-run_after"}, {"order_by": "dag_run_id"},
    {"order_by": "-dag_id"}, {"order_by": "conf"}, {"order_by": ""},
    {"run_after_gte": "2026-11-20T00:00:00Z"}, {"run_after_gt": "2026-11-20T00:00:00+00:00"},
    {"logical_date_lte": "2026-11-20T00:00:00Z"}, {"logical_date_lt": 1795132800},
    {"start_date_gte": "2026-11-20t00:00z"}, {"end_date_lte": "2030-01-01T00:00:00Z"},
    {"duration_gte": 1}, {"duration_lt": "100"}, {"duration_gte": 0}, {"duration_gt": 100},
    {"conf_contains": "one"}, {"conf_contains": "%"}, {"conf_contains": ""},
    {"order_by": "duration"}, {"order_by": "nope"}, {"states": ["bogus"]}, {"states": "failed"},
    {"dag_ids": [1]}, {"page_limit": -1}, {"page_offset": "x"}, {"page_limit": 1.5},
    {"run_after_gte": "2026-11-20"}, {"run_after_gte": "abc"}, {"run_after_gte": True},
    {"duration_gt": "abc"}, {"order_by": 1}, {"unknown": 1, "page_limit": -1, "order_by": 2},
    [], "null", "", "{",
]:
    case(runs, body)
case(runs, "{}", content_type="text/plain")
case(runs, "{}", content_type="")
case(runs, "{}", content_type="application/vnd.api+json")
case(runs, "{}", auth=None)
case(runs, "{", auth=None)
case("/api/v2/dags/canary/dagRuns/list", {})
case("/api/v2/dags/canary/dagRuns/list", {"page_limit": -1})

for body in [
    {}, {"dag_ids": ["canary"]}, {"dag_run_ids": ["one", "three"]}, {"task_ids": ["bash"]},
    {"task_ids": []}, {"state": ["failed"]}, {"state": [None]}, {"state": [None, "success"]},
    {"pool": ["default_pool"]}, {"pool": ["nope"]}, {"queue": ["other"]}, {"executor": ["x"]},
    {"page_limit": 3, "page_offset": 2}, {"order_by": "map_index"}, {"order_by": "-duration"},
    {"order_by": "state"}, {"order_by": "start_date"}, {"order_by": "-end_date"},
    {"run_after_gte": "2026-11-20T00:00:00Z"}, {"logical_date_lt": "2026-11-20T00:00:00Z"},
    {"start_date_gte": "2020-01-01T00:00:00Z"}, {"end_date_lte": "2030-01-01T00:00:00Z"},
    {"duration_gte": 5}, {"duration_lte": 0},
    {"order_by": "task_id"}, {"state": ["none"]}, {"pool": [None]}, {"task_ids": "bash"},
    {"unknown": True}, [], "", "{",
]:
    case(tis, body)
case(tis, "{}", content_type="text/plain")
case(tis, "{}", auth=None)
case("/api/v2/dags/canary/dagRuns/~/taskInstances/list", {})
case("/api/v2/dags/~/dagRuns/one/taskInstances/list", {})

if os.path.exists(os.environ["FALLBACK_LOG"]):
    used = open(os.environ["FALLBACK_LOG"]).read()
    if used:
        print("requests reached the original through the front door:\n" + used)
        failures += 1
sys.exit("%d differences" % failures if failures else 0)
PY

# Both servers logged every task-instance list request: the rows pair up.
audit="select event, coalesce(owner,''), coalesce(dag_id,''), coalesce(run_id,''), coalesce(extra,''),
         count(*) % 2 from log where event = 'get_task_instances_batch' group by 1,2,3,4,5"
psql_q "$audit" > /tmp/batch-lists-audit.txt
[ -s /tmp/batch-lists-audit.txt ] || { echo "no audit rows" >&2; exit 1; }
if grep -q '|1$' /tmp/batch-lists-audit.txt; then
  echo "audit rows without a twin:" >&2
  grep '|1$' /tmp/batch-lists-audit.txt >&2
  exit 1
fi
