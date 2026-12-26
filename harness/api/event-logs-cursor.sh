#!/usr/bin/env bash
# Keyset cursor pagination for `GET /api/v2/eventLogs`: offset unchanged, empty cursor vs omitted,
# forward/backward walks over every sort shape (aliases, ties, NULLs, multi-column), filters kept
# on every page, offset ignored, limit bounds, `extra` sort 400, invalid tokens, last-wins cursor,
# percent-encoded backward marker, empty backward page and the 50k bounded count.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
psql_stdin() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/event-logs-cursor-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/event-logs-cursor-front.log 2>&1 &)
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
  $COMPOSE start airflow-scheduler airflow-dag-processor airflow-worker airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-scheduler airflow-dag-processor airflow-worker airflow-triggerer >/dev/null
REST="$(cat .dev-token)"
psql_stdin <<'SQL'
delete from log;
insert into log (id, dttm, dag_id, task_id, run_id, map_index, try_number, event, logical_date,
                 owner, owner_display_name, extra, task_instance_id, team_name)
values
  (970001, '2026-01-15 06:00:00+00', 'canary', 't1', 'cursor_run_1', 0, 1, 'cursor_tie',
   '2026-01-15 05:00:00+00', 'alice', 'Alice', '{"k": 1}', null, 'team_a'),
  (970002, '2026-01-15 06:00:00+00', 'canary', 't2', 'cursor_run_1', 1, 2, 'cursor_tie',
   null, 'alice', 'Alice', null, null, 'team_a'),
  (970003, '2026-01-15 06:00:01+00', 'child_dag', null, 'cursor_run_2', null, 1, 'cursor_b',
   '2026-01-15 06:00:00+00', 'bob', 'Bob', '{"k": 2}', null, 'team_b'),
  (970004, '2026-01-15 06:00:02+00', 'canary', 't1', 'cursor_run_1', 0, 1,
   'cursor_null_owner', '2026-01-15 05:30:00+00', 'fallback_user', null, null, null, 'team_a'),
  (970005, '2026-01-15 06:00:03+00', null, null, null, null, null, 'cursor_no_dag', null,
   null, null, '{"x": "y"}', null, null),
  (970006, '2026-01-15 06:00:04+00', 'child_dag', 't3', 'cursor_run_2', 2, 3, 'cursor_a',
   '2026-01-15 06:00:05+00', 'carol', 'Carol', 'text', null, 'team_b'),
  (970007, '2026-01-15 06:00:05+00', 'canary', 't2', 'cursor_run_1', 1, 2, 'cursor_c',
   '2026-01-15 06:00:01+00', 'alice', 'Alice', null, null, 'team_a'),
  (970008, '2026-01-15 06:00:00+00', 'child_dag', 't1', 'cursor_run_2', 0, 1, 'cursor_tie',
   '2026-01-15 06:00:02+00', 'bob', 'Bob', null, null, 'team_b'),
  (970009, '2026-01-15 06:00:06+00', 'canary', null, 'cursor_run_1', null, 1,
   'cursor_this_is_a_very_long_event_name_over_31_chars', null, 'alice',
   'A very long display name over thirty one bytes', null, null, 'team_a'),
  (970010, null, 'canary', 't1', 'cursor_run_1', 0, 1, 'cursor_null_dttm',
   '2026-01-15 06:00:00+00', 'ghost', 'Ghost', null, null, 'team_a'),
  (970011, '2026-01-15 06:00:07+00', 'child_dag', 't1', 'cursor_run_2', 0, 1, 'cursor_empty_owner',
   '2026-01-15 06:00:00+00', 'empty_name', '', null, null, 'team_b');
SQL

BASE="$BASE" REST="$REST" python3 - <<'PY'
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

BASE = os.environ["BASE"]
REST = os.environ["REST"]
PATH = "/api/v2/eventLogs"


def call(label, path, show_body=True, expect_status=None):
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
    if expect_status is not None:
        assert status == expect_status, (label, status, body)
    if show_body:
        sys.stdout.write(body.decode("utf-8"))
        sys.stdout.write("\n")
    return status, body


def url(params):
    return PATH + "?" + urllib.parse.urlencode(params)


def offset_ids(query):
    status, body = call("offset reference " + query, PATH + "?" + query)
    assert status == 200, body
    return [row["event_log_id"] for row in json.loads(body)["event_logs"]]


def walk(label, order, filter_params=(), limit=3):
    params = [("limit", str(limit))]
    for term in order:
        params.append(("order_by", term))
    params.extend(filter_params)
    encoded_filter = urllib.parse.urlencode(
        [("limit", "100")] + [("order_by", t) for t in order] + list(filter_params)
    )
    expected_ids = offset_ids(encoded_filter)
    forward_pages = []
    cursor = ""
    for page in range(1, 40):
        status, body = call(
            "%s forward %d" % (label, page),
            url(params + [("cursor", cursor)]),
            expect_status=200,
        )
        data = json.loads(body)
        forward_pages.append(data)
        ids = [row["event_log_id"] for row in data["event_logs"]]
        if page == 1:
            assert data["previous_cursor"] is None, (label, data)
        else:
            assert data["previous_cursor"] is not None, (label, data)
        assert data["total_entries"] == len(expected_ids), (label, data["total_entries"], expected_ids)
        assert data["total_entries_limit"] == 50000, (label, data)
        if data["next_cursor"] is None:
            assert len(ids) <= limit, (label, ids)
            break
        assert len(ids) == limit, (label, ids)
        cursor = data["next_cursor"]
    collected = [row["event_log_id"] for page in forward_pages for row in page["event_logs"]]
    assert collected == expected_ids, (label, collected, expected_ids)
    assert len(collected) == len(set(collected)), (label, collected)
    if len(forward_pages) > 1:
        cursor = forward_pages[-1]["previous_cursor"]
        assert cursor is not None, (label, forward_pages[-1])
        for index in range(len(forward_pages) - 2, -1, -1):
            status, body = call(
                "%s backward %d" % (label, len(forward_pages) - 1 - index),
                url(params + [("cursor", cursor)]),
                expect_status=200,
            )
            data = json.loads(body)
            ids = [row["event_log_id"] for row in data["event_logs"]]
            expected = [row["event_log_id"] for row in forward_pages[index]["event_logs"]]
            assert ids == expected, (label, index, ids, expected)
            assert data["next_cursor"] is not None, (label, data)
            assert (data["previous_cursor"] is not None) == (index > 0), (label, index, data)
            cursor = data["previous_cursor"]
        assert cursor is None, (label, cursor)


call("offset default", PATH + "?limit=100")
call("offset page", PATH + "?limit=3&offset=2&order_by=id")
call("empty cursor first page", PATH + "?limit=3&cursor=")
call("empty cursor ignores offset", PATH + "?limit=3&offset=5&cursor=")
call("limit clamped", PATH + "?limit=1000&cursor=")
call("limit zero", PATH + "?limit=0&cursor=")

for label, order in [
    ("default", []),
    ("id asc", ["id"]),
    ("id desc", ["-id"]),
    ("when asc", ["when"]),
    ("when desc", ["-when"]),
    ("dttm asc", ["dttm"]),
    ("dttm desc", ["-dttm"]),
    ("event_log_id asc", ["event_log_id"]),
    ("event_log_id desc", ["-event_log_id"]),
    ("event asc", ["event"]),
    ("event desc", ["-event"]),
    ("owner asc", ["owner"]),
    ("owner desc", ["-owner"]),
    ("owner_display_name asc", ["owner_display_name"]),
    ("owner_display_name desc", ["-owner_display_name"]),
    ("logical_date asc", ["logical_date"]),
    ("logical_date desc", ["-logical_date"]),
    ("dag_id asc", ["dag_id"]),
    ("dag_id desc", ["-dag_id"]),
    ("task_id asc", ["task_id"]),
    ("task_id desc", ["-task_id"]),
    ("run_id asc", ["run_id"]),
    ("run_id desc", ["-run_id"]),
    ("event then -id", ["event", "-id"]),
    ("id then -when (pk present)", ["id", "-when"]),
    ("event then id (pk present)", ["event", "id"]),
    ("owner_display_name then -when", ["owner_display_name", "-when"]),
]:
    walk(label, order)

walk("filter dag", ["-when"], [("dag_id", "canary")])
walk("filter prefix", ["event", "-id"], [("event_prefix_pattern", "cursor_")])
walk("filter before", ["id"], [("before", "2026-01-15T06:00:03Z")])
walk("filter teams", ["id"], [("teams", "team_a")])
walk("filter after and included", ["-when"], [("after", "2026-01-15T06:00:00Z"), ("included_events", "cursor_a"), ("included_events", "cursor_c")])

for order in ["extra", "-extra"]:
    status, body = call(
        "cursor rejects extra sort " + order,
        PATH + "?" + urllib.parse.urlencode({"order_by": order, "cursor": ""}),
    )
    assert status == 400, body
    assert json.loads(body)["detail"] == "Sorting by `extra` is not supported with cursor pagination"
status, body = call(
    "cursor rejects extra in multi sort",
    PATH + "?order_by=id&order_by=-extra&cursor=",
)
assert status == 400, body

for label, query in [
    ("invalid token", "cursor=this-is-not-valid"),
    ("bare tilde", "cursor=~"),
    ("tilde invalid token", "cursor=~this-is-not-valid"),
    ("token map structure", "cursor=gaFhAQ"),
    ("token scalar structure", "cursor=wA"),
    ("token shape mismatch", "cursor=kA"),
    ("repeated cursor last invalid", "cursor=&cursor=this-is-not-valid"),
]:
    status, body = call(label, PATH + "?" + query)
    assert status == 400, (label, status, body)
call("repeated cursor last empty", PATH + "?cursor=this-is-not-valid&cursor=", expect_status=200)

status, body = call("first page token source", PATH + "?limit=2&order_by=id&cursor=", expect_status=200)
token = json.loads(body)["next_cursor"]
assert token
call("backward percent tilde", PATH + "?limit=2&order_by=id&cursor=%7E" + token, expect_status=200)

status, body = call("first row token source", PATH + "?limit=1&order_by=id&cursor=", expect_status=200)
first_token = json.loads(body)["next_cursor"]
assert first_token
status, body = call("backward from first row", PATH + "?limit=1&order_by=id&cursor=~" + first_token, expect_status=200)
data = json.loads(body)
assert data["event_logs"] == [], data
assert data["next_cursor"] is None and data["previous_cursor"] is None, data
PY

psql_q "insert into log (id, dttm, dag_id, task_id, run_id, map_index, try_number, event, logical_date,
                         owner, owner_display_name, extra, task_instance_id, team_name)
         select 1000000 + g, '2026-01-15 07:00:00+00', 'canary', 't', 'cap_run', 0, 1,
                'cursor_cap', null, 'cap', 'Cap', null, null, null
           from generate_series(1, 50001) g" >/dev/null

BASE="$BASE" REST="$REST" python3 - <<'PY'
import json
import os
import sys
import urllib.request

BASE = os.environ["BASE"]
REST = os.environ["REST"]
path = "/api/v2/eventLogs?limit=1&dag_id=canary&cursor=&order_by=id"
print("### bounded total entries cap")
req = urllib.request.Request(BASE + path, headers={"Authorization": "Bearer " + REST})
with urllib.request.urlopen(req) as response:
    body = response.read()
    print("status=%d" % response.status)
    data = json.loads(body)
    assert data["total_entries"] == 50000, data["total_entries"]
    assert data["total_entries_limit"] == 50000, data["total_entries_limit"]
    assert data["next_cursor"] is not None and data["previous_cursor"] is None, data
    sys.stdout.write(body.decode("utf-8"))
    sys.stdout.write("\n")
PY

if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  echo "eventLogs requests fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
