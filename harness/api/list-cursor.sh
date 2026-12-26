#!/usr/bin/env bash
# Keyset cursor pagination for `GET /api/v2/dags/{dag_id}/dagRuns` and
# `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances`: PostgreSQL keyset predicates
# (NULLS LAST/FIRST native ordering), forward/backward walks over every order shape, the bounded
# count and total_entries_limit, offset ignored in cursor mode, cursor tokens (msgspec MessagePack
# base64url), invalid tokens/shape/UUIDs, raw ordering checks and the list ordering defaults.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/list-cursor-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/list-cursor-front.log 2>&1 &)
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
psql_q "$(cat <<'SQL'
insert into dag_run (
  id, dag_id, queued_at, logical_date, start_date, end_date, state, run_id,
  run_type, triggered_by, triggering_user_name, conf, data_interval_start,
  data_interval_end, run_after, last_scheduling_decision, created_at, updated_at,
  clear_number, bundle_version, partition_key, partition_date
) values
  (990001, 'canary', '2026-11-19 00:00:00+00', '2026-11-19 00:00:01+00',
   '2026-11-19 00:00:10+00', '2026-11-19 00:00:16+00', 'success', 'cursor_run_1',
   'scheduled', 'TIMETABLE', 'airflow', '{"a": 1, "b": 2}'::jsonb,
   '2026-11-19 00:00:01+00', '2026-11-19 00:00:02+00', '2026-11-19 00:00:05+00',
   '2026-11-19 00:00:06+00', '2026-11-19 00:00:00+00', '2026-11-19 00:00:17.123456+00',
   0, null, 'pk_1', '2026-11-19 00:00:00+00'),
  (990002, 'canary', '2026-11-19 00:00:00+00', '2026-11-19 00:00:02+00',
   '2026-11-19 00:00:12+00', '2026-11-19 00:00:20+00', 'failed', 'cursor_run_2',
   'manual', 'REST_API', null, '{"b": 2}'::jsonb,
   '2026-11-19 00:00:02+00', '2026-11-19 00:00:03+00', '2026-11-19 00:00:06+00',
   null, '2026-11-19 00:00:00+00', '2026-11-19 00:00:18.5+00',
   0, null, null, null),
  (990003, 'canary', null, null, null, null, 'running', 'cursor_run_3',
   'scheduled', null, null, null, null, null, '2026-11-19 00:00:04+00',
   null, '2026-11-19 00:00:00+00', null, 0, null, null, null),
  (990004, 'canary', '2026-11-19 00:00:00+00', '2026-11-19 00:00:04+00',
   '2026-11-19 00:00:14+00', null, 'queued', 'cursor_run_4',
   'manual', 'UI', 'airflow', '{}'::jsonb,
   '2026-11-19 00:00:04+00', '2026-11-19 00:00:05+00', '2026-11-19 00:00:03+00',
   '2026-11-19 00:00:06+00', '2026-11-19 00:00:00+00', '2026-11-19 00:00:19.000001+00',
   0, null, null, '2026-11-20 00:00:00+00'),
  (990005, 'canary', '2026-11-19 00:00:00+00', '2026-11-19 00:00:05+00',
   '2026-11-19 00:00:16+00', '2026-11-19 00:00:25+00', 'success', 'cursor_run_5',
   'scheduled', 'TIMETABLE', null, '{"x": [1, 2.5, true, null]}'::jsonb,
   null, null, '2026-11-19 00:00:02+00', null, '2026-11-19 00:00:00+00',
   '2026-11-19 00:00:20+00', 0, null, null, null);

insert into task_instance (
  id, task_id, dag_id, run_id, region_index, region_id, start_date, end_date, duration,
  state, try_number, max_tries, working_set, pool, pool_slots, queue, priority_weight,
  operator, updated_at, rendered_map_index
) values
  ('aaaaaaaa-0000-4000-8000-000000000001', 'alpha', 'canary', 'cursor_run_1', 2,
   '00000000-0000-0000-0000-000000000000', '2026-11-19 00:00:11+00', '2026-11-19 00:00:16+00', 5.0,
   'success', 1, 0, true, 'default_pool', 1, 'default', 1, 'BashOperator',
   '2026-11-19 00:00:17+00', null),
  ('aaaaaaaa-0000-4000-8000-000000000002', 'beta', 'canary', 'cursor_run_1', 0,
   '00000000-0000-0000-0000-000000000000', null, null, null,
   'failed', 2, 0, true, 'default_pool', 1, 'default', 1, null,
   '2026-11-19 00:00:18+00', 'label_b'),
  ('aaaaaaaa-0000-4000-8000-000000000003', 'gamma', 'canary', 'cursor_run_1', 1,
   '00000000-0000-0000-0000-000000000000', '2026-11-19 00:00:13+00', null, null,
   null, 1, 0, true, 'default_pool', 1, 'default', 1, 'PythonOperator',
   '2026-11-19 00:00:19+00', null),
  ('aaaaaaaa-0000-4000-8000-000000000004', 'alpha', 'canary', 'cursor_run_2', 2,
   '00000000-0000-0000-0000-000000000000', '2026-11-19 00:00:14+00', '2026-11-19 00:00:20+00', 6.0,
   'running', 3, 0, true, 'default_pool', 1, 'default', 1, 'BashOperator',
   '2026-11-19 00:00:20+00', 'label_a'),
  ('aaaaaaaa-0000-4000-8000-000000000005', 'delta', 'canary', 'cursor_run_2', -1,
   '00000000-0000-0000-0000-000000000000', null, '2026-11-19 00:00:21+00', 2.5,
   'success', 1, 0, true, 'default_pool', 1, 'default', 1, null,
   '2026-11-19 00:00:21+00', null),
  ('aaaaaaaa-0000-4000-8000-000000000006', 'beta', 'canary', 'cursor_run_3', 0,
   '00000000-0000-0000-0000-000000000000', '2026-11-19 00:00:15+00', '2026-11-19 00:00:19+00', 4.0,
   'queued', 2, 0, true, 'default_pool', 1, 'default', 1, 'PythonOperator',
   '2026-11-19 00:00:22+00', null),
  ('aaaaaaaa-0000-4000-8000-000000000007', 'gamma', 'canary', 'cursor_run_4', 3,
   '00000000-0000-0000-0000-000000000000', '2026-11-19 00:00:16+00', '2026-11-19 00:00:24+00', 8.0,
   'failed', 1, 0, true, 'default_pool', 1, 'default', 1, 'BashOperator',
   '2026-11-19 00:00:23+00', 'label_a'),
  ('aaaaaaaa-0000-4000-8000-000000000008', 'delta', 'canary', 'cursor_run_5', 0,
   '00000000-0000-0000-0000-000000000000', null, null, null,
   'success', 1, 0, true, 'default_pool', 1, 'default', 1, null,
   '2026-11-19 00:00:24+00', 'label_c');
SQL
)" >/dev/null

BASE="$BASE" REST="$REST" python3 - <<'PY'
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

BASE = os.environ["BASE"]
REST = os.environ["REST"]
DAGS = "/api/v2/dags/~/dagRuns"
TIS = "/api/v2/dags/~/dagRuns/~/taskInstances"


def call(label, path, show_body=True):
    print("### " + label)
    req = urllib.request.Request(BASE + path, headers={"Authorization": "Bearer " + REST})
    try:
        with urllib.request.urlopen(req) as response:
            status = response.status
            body = response.read()
    except urllib.error.HTTPError as error:
        status = error.code
        body = error.read()
    print("status=%d" % status)
    if show_body:
        sys.stdout.write(body.decode("utf-8"))
        sys.stdout.write("\n")
    return status, body


def walk(label, base, order, limit=2, extra=()):
    params = [("limit", str(limit))]
    if order is not None:
        params.append(("order_by", order))
    params.extend(extra)
    cursor = ""
    pages = []
    for page in range(1, 20):
        path = base + "?" + urllib.parse.urlencode(params + [("cursor", cursor)])
        status, body = call("%s forward %d" % (label, page), path)
        if status != 200:
            return
        data = json.loads(body)
        pages.append(data)
        cursor = data["next_cursor"]
        if cursor is None:
            break
    previous = pages[-1]["previous_cursor"] if pages else None
    if previous is None:
        return
    cursor = previous
    for page in range(1, 20):
        path = base + "?" + urllib.parse.urlencode(params + [("cursor", cursor)])
        status, body = call("%s backward %d" % (label, page), path)
        if status != 200:
            return
        data = json.loads(body)
        cursor = data["previous_cursor"]
        if cursor is None:
            break


call("dagruns offset default", DAGS + "?limit=100")
call("dagruns offset state", DAGS + "?limit=100&order_by=state")
call("dagruns offset -dag_run_id", DAGS + "?limit=100&order_by=-dag_run_id")
call("taskinstances offset default", TIS + "?limit=100")
call("taskinstances offset map_index", TIS + "?limit=100&order_by=map_index")
call("taskinstances offset rendered_map_index", TIS + "?limit=100&order_by=rendered_map_index")
call("taskinstances offset -rendered_map_index", TIS + "?limit=100&order_by=-rendered_map_index")
call("dagruns first page offset ignored", DAGS + "?limit=2&cursor=&offset=3")
call("taskinstances first page offset ignored", TIS + "?limit=3&cursor=&offset=2")
call("dagruns cursor filter", DAGS + "?limit=1&cursor=&state=success")
call("taskinstances cursor filter", TIS + "?limit=1&cursor=&state=failed")
call("dagruns limit clamped", DAGS + "?limit=1000&cursor=")
call("taskinstances limit zero", TIS + "?limit=0&cursor=")
call("dagruns invalid token", DAGS + "?cursor=this-is-not-valid")
call("dagruns bare tilde", DAGS + "?cursor=~")
call("dagruns token structure", DAGS + "?cursor=gaFhAQ")
call("dagruns shape mismatch", DAGS + "?order_by=id&cursor=kA")
call("dagruns token nil", DAGS + "?order_by=id&cursor=kcA")
call("dagruns concrete dag", "/api/v2/dags/canary/dagRuns?limit=2&cursor=")
call("taskinstances concrete run", "/api/v2/dags/canary/dagRuns/cursor_run_1/taskInstances?limit=2&cursor=")
call("dagruns comma order", DAGS + "?order_by=id%2C-state&cursor=")
too_many = "&".join(["order_by=id"] * 11)
call("dagruns too many order terms", DAGS + "?" + too_many + "&cursor=")
call("taskinstances invalid token", TIS + "?cursor=this-is-not-valid")
call("taskinstances invalid uuid", TIS + "?order_by=id&cursor=kapub3QtYS11dWlk")
call("taskinstances shape mismatch", TIS + "?order_by=id&cursor=kA")
call("taskinstances comma order", TIS + "?order_by=map_index%2C-state&cursor=")
call("taskinstances too many order terms", TIS + "?" + "&".join(["order_by=map_index"] * 11) + "&cursor=")

call("taskinstances missing run", "/api/v2/dags/canary/dagRuns/no_such_run/taskInstances?cursor=this-is-not-valid")
call("taskinstances wildcard dag concrete run", "/api/v2/dags/~/dagRuns/cursor_run_1/taskInstances?cursor=this-is-not-valid")

for label, order in [
    ("default", None),
    ("id", "-id"),
    ("dag_run_id", "dag_run_id"),
    ("state", "state"),
    ("logical_date", "logical_date"),
    ("partition_date", "partition_date"),
    ("start_date", "start_date"),
    ("end_date", "end_date"),
    ("run_after", "-run_after"),
    ("updated_at", "updated_at"),
    ("conf", "conf"),
    ("duration", "duration"),
]:
    walk("dagruns " + label, DAGS, order, 2)

for label, order in [
    ("default", None),
    ("id", "-id"),
    ("map_index", "map_index"),
    ("-map_index", "-map_index"),
    ("state", "state"),
    ("duration", "-duration"),
    ("start_date", "start_date"),
    ("end_date", "end_date"),
    ("try_number", "-try_number"),
    ("logical_date", "logical_date"),
    ("run_after", "-run_after"),
    ("rendered_map_index", "rendered_map_index"),
    ("-rendered_map_index", "-rendered_map_index"),
    ("operator", "operator"),
]:
    walk("taskinstances " + label, TIS, order, 3)

walk("dagruns state success", DAGS, "id", 1, [("state", "success")])
walk("dagruns state and -run_after", DAGS, "state", 2, [("order_by", "-run_after")])
walk("taskinstances state failed", TIS, "map_index", 1, [("state", "failed")])

# The reference's TaskInstance sort resolves `data_interval_start` to a DagRun column but the
# TaskInstance row exposes no attribute for cursor encoding: a complete page is 200, while a page
# that must emit a boundary cursor is the reference's 500. Compare only the status for the latter.
status, _ = call("taskinstances data_interval_start complete page", TIS + "?limit=100&cursor=&order_by=data_interval_start")
status, _ = call("taskinstances data_interval_start boundary status", TIS + "?limit=2&cursor=&order_by=data_interval_start", show_body=False)

# `total_entries` stops at EXACT_COUNT_LIMIT (50000) in cursor mode.
PY

psql_q "insert into dag_run (
  dag_id, run_id, state, run_type, run_after, created_at, updated_at, clear_number
)
select 'canary', 'cap_' || g, 'success', 'manual',
       '2026-11-19 00:00:00+00'::timestamptz, '2026-11-19 00:00:00+00'::timestamptz,
       '2026-11-19 00:00:00+00'::timestamptz, 0
  from generate_series(1, 50001) g" >/dev/null

BASE="$BASE" REST="$REST" python3 - <<'PY'
import os, urllib.error, urllib.request
BASE = os.environ["BASE"]
REST = os.environ["REST"]
path = "/api/v2/dags/~/dagRuns?limit=1&order_by=id&cursor="
print("### dagruns total entries cap")
req = urllib.request.Request(BASE + path, headers={"Authorization": "Bearer " + REST})
with urllib.request.urlopen(req) as response:
    print("status=%d" % response.status)
    print(response.read().decode("utf-8"))
PY

if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  echo "keyset cursor routes fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
