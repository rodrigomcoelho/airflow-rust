#!/usr/bin/env bash
# E8: the routes the supervisor calls while a task runs — skip-downstream, rendered-map-index,
# previous-successful-dagrun and the two dag-run reads. Same status and body as the reference, and
# skip-downstream leaves the same task_instance rows behind.
#
# The Dag stays paused, so a queued manual run gets its task instances with a NULL state and the
# scheduler never runs them: both sides compare from the same frozen fixture.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="${3:-$(cat .dev-token)}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
MISSING="00000000-0000-0000-0000-0000000000ff"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1"
}

# `sub` is the token subject: a TI route only accepts a token minted for the TI in its path.
mint() {
  local scope="$1" sub="$2" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"%s","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$scope" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

hit() {
  local base="$1" token="$2" method="$3" path="$4" body="${5:-}"
  printf '### %s %s\n' "$method" "$(label "$path")"
  if [ -n "$body" ]; then
    curl -sS -X "$method" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d "$body" -w '\n<<%{http_code}>>\n' "$base$path"
  else
    curl -sS -X "$method" -H "Authorization: Bearer $token" -w '\n<<%{http_code}>>\n' "$base$path"
  fi
}

api() {
  curl -sS -m 30 -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' "$@"
}

# HEAD responses have no body: compare the status line and the Content-Range header.
hit_head() {
  local base="$1" token="$2" path="$3"
  printf '### HEAD %s\n' "$(label "$path")"
  curl -sS -I -H "Authorization: Bearer $token" "$base$path" |
    tr -d '\r' | grep -iE '^(HTTP/|content-range:)' || true
}

create_run() {
  local run_id="$1" logical_date="$2" extra="${3:-}" dag="${4:-canary}" code
  for _ in $(seq 1 20); do
    code=$(curl -sS -o /dev/null -w '%{http_code}' -m 30 -X POST -H "Authorization: Bearer $REST" \
      -H 'Content-Type: application/json' \
      -d "{\"dag_run_id\":\"$run_id\",\"logical_date\":\"$logical_date\"$extra}" \
      "$BASE/api/v2/dags/$dag/dagRuns")
    [ "$code" = "200" ] && return 0
    sleep 1
  done
  echo "cannot create dag run $dag.$run_id (last $code)" >&2
  return 1
}

# Fixture written by the reference REST API on a freshly reset database. The Dag is paused while the
# queued runs get their task instances, then the scheduler and the worker stop and every wall-clock
# field is pinned: nothing can move while either side captures.
fixture() {
  local code
  for _ in $(seq 1 60); do
    code=$(curl -sS -o /dev/null -w '%{http_code}' -m 30 -X PATCH -H "Authorization: Bearer $REST" \
      -H 'Content-Type: application/json' -d '{"is_paused": true}' "$BASE/api/v2/dags/canary")
    [ "$code" = "200" ] && break
    sleep 1
  done
  create_run routes_prev 2026-11-17T00:00:00Z
  api -o /dev/null -X PATCH -d '{"state":"success"}' "$BASE/api/v2/dags/canary/dagRuns/routes_prev"
  create_run routes_base 2026-11-18T00:00:00Z ',"conf":{"k":[1,2]}'
  api -o /dev/null -X PATCH -d '{"note":"routes note"}' "$BASE/api/v2/dags/canary/dagRuns/routes_base"
  for _ in $(seq 1 60); do
    [ "$(psql_q "select count(*) from task_instance where run_id='routes_base' and working_set")" -ge 5 ] && break
    sleep 1
  done
  # Two more runs for the inlets/outlets check: one task whose outlet asset is active in the seed
  # (`asset2_producer`) and one whose outlet is not (`asset_with_extra_by_yield`).
  create_run assets_active 2026-11-18T00:00:00Z "" asset2_producer
  create_run assets_inactive 2026-11-18T00:00:00Z "" asset_with_extra_by_yield
  for _ in $(seq 1 60); do
    [ "$(psql_q "select count(*) from task_instance
                  where run_id in ('assets_active', 'assets_inactive') and working_set")" -ge 2 ] && break
    sleep 1
  done
  # The dag processor can unset `is_paused` when it re-parses after the reset, so freeze harder.
  $COMPOSE stop airflow-scheduler airflow-worker >/dev/null
  psql_q "update dag_run set start_date='2026-11-17T00:00:01.12Z', end_date='2026-11-17T00:05:00Z',
                 run_after='2026-11-17T00:00:00.123456Z',
                 data_interval_end='2026-11-17T00:00:00.123450Z'
           where run_id='routes_prev'" >/dev/null
  psql_q "update dag_run set state='queued', start_date='2026-11-18T00:00:00Z', end_date=null,
                 run_after='2026-11-18T00:00:00.000001Z',
                 data_interval_start='2026-11-18T00:00:00Z', data_interval_end='2026-11-18T00:00:00Z'
           where run_id='routes_base'" >/dev/null
  # `bash` already finished, so `skip-downstream` must leave it alone; the rest start from NULL.
  psql_q "update task_instance
             set state = case when task_id = 'bash' then 'success' else null end,
                 start_date = null, end_date = null, duration = null, hostname = '', pid = null,
                 rendered_map_index = null, next_method = null, next_kwargs = null, trigger_id = null
           where dag_id = 'canary' and run_id = 'routes_base' and working_set" >/dev/null
  psql_q "update task_instance
             set start_date = '2026-11-17T00:00:01.5Z', end_date = '2026-11-17T00:00:01.5Z',
                 duration = 0.0
           where dag_id = 'canary' and run_id = 'routes_prev' and working_set" >/dev/null
  psql_q "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
          select gen_random_uuid(), id, 'probe', '{\"x\":1}'::jsonb, now(), false
            from task_instance
           where dag_id = 'canary' and run_id = 'routes_base' and task_id = 'flaky' and working_set" >/dev/null
  psql_q "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
          select gen_random_uuid(), id, '_airflow_loop_decision_reason', '{\"loop\":true}'::jsonb,
                 '2026-11-18T00:00:00Z', false
            from task_instance
           where dag_id = 'canary' and run_id = 'routes_base' and task_id = 'flaky' and working_set limit 1" >/dev/null
  if [ "$(psql_q "select state from dag_run where run_id='routes_base'")" != "queued" ]; then
    echo "fixture is not frozen: routes_base must be queued" >&2
    return 1
  fi
}

# The scheduler and the worker are only needed to populate the fixture.
thaw() {
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}

capture() {
  local base="$1" out="$2"
  local ti flaky ti_active ti_inactive
  ti=$(psql_q "select id from task_instance where run_id='routes_base' and task_id='consume' and working_set order by try_number limit 1")
  flaky=$(psql_q "select id from task_instance where run_id='routes_base' and task_id='flaky' and working_set order by try_number limit 1")
  ti_active=$(psql_q "select id from task_instance where run_id='assets_active' and working_set limit 1")
  ti_inactive=$(psql_q "select id from task_instance where run_id='assets_inactive' and working_set limit 1")
  # Task instances get a fresh uuid7 per reset; the report names them instead of printing them.
  label() {
    local path="$1"
    path="${path//$ti/<consume>}"
    path="${path//$flaky/<flaky>}"
    path="${path//$ti_active/<assets-active>}"
    path="${path//$ti_inactive/<assets-inactive>}"
    printf '%s' "${path//$MISSING/<missing>}"
  }
  local t_consume t_flaky t_missing t_workload t_asset_active t_asset_inactive
  t_consume=$(mint execution "$ti")
  t_flaky=$(mint execution "$flaky")
  t_missing=$(mint execution "$MISSING")
  t_workload=$(mint workload "$flaky")
  t_asset_active=$(mint execution "$ti_active")
  t_asset_inactive=$(mint execution "$ti_inactive")

  {
    hit "$base" "$t_flaky" GET /execution/dags/canary
    hit "$base" "$t_flaky" GET /execution/dags/no_such_dag
    hit "$base" "$t_flaky" GET /execution/dag-runs/canary/routes_base
    hit "$base" "$t_flaky" GET /execution/dag-runs/canary/routes_prev
    hit "$base" "$t_flaky" GET /execution/dags/canary
    hit "$base" "$t_flaky" GET /execution/dags/no_such_dag
    hit "$base" "$t_flaky" GET /execution/dag-runs/canary/routes_base/state
    hit "$base" "$t_flaky" GET /execution/dag-runs/canary/routes_prev/state
    hit "$base" "$t_flaky" GET /execution/dag-runs/canary/no_such_run
    hit "$base" "$t_flaky" GET /execution/dag-runs/no_such_dag/routes_base
    hit "$base" "$t_flaky" GET /execution/dag-runs/canary/no_such_run/state
    hit "$base" "$t_flaky" GET /execution/dag-runs/no_such_dag/routes_base/state
    hit "$base" "$t_workload" GET /execution/dag-runs/canary/routes_base

    hit "$base" "$t_flaky" GET "/execution/task-instances/$flaky/previous-successful-dagrun"
    hit "$base" "$t_missing" GET "/execution/task-instances/$MISSING/previous-successful-dagrun"

    hit "$base" "$t_flaky" PATCH "/execution/task-instances/$flaky/rendered-map-index" '"0"'
    hit "$base" "$t_flaky" PATCH "/execution/task-instances/$flaky/rendered-map-index" '""'
    # `null` and an object are FastAPI validation errors: the reference lists them, the port keeps
    # its one-line 422 (ADR-037), so only the status line is compared for these two.
    hit "$base" "$t_flaky" PATCH "/execution/task-instances/$flaky/rendered-map-index" 'null'
    hit "$base" "$t_flaky" PATCH "/execution/task-instances/$flaky/rendered-map-index" '{"rendered_map_index":1}'
    hit "$base" "$t_missing" PATCH "/execution/task-instances/$MISSING/rendered-map-index" '"1"'

    # `consume` is what the worker names when `produce` reports DownstreamTasksSkipped; `bash`
    # already succeeded, `produce` is reached through its `(task_id, map_index)` slot, and
    # `(consume, 0)` addresses the same row again.
    hit "$base" "$t_consume" PATCH "/execution/task-instances/$ti/skip-downstream" '{"tasks":["consume"]}'
    hit "$base" "$t_consume" PATCH "/execution/task-instances/$ti/skip-downstream" \
      '{"tasks":["bash",["produce",-1],["consume",0]]}'
    hit "$base" "$t_consume" PATCH "/execution/task-instances/$ti/skip-downstream" '{"tasks":["no_such_task"]}'
    hit "$base" "$t_consume" PATCH "/execution/task-instances/$ti/skip-downstream" '{"tasks":[]}'
    hit "$base" "$t_consume" PATCH "/execution/task-instances/$ti/skip-downstream" '{"tasks":["consume"],"extra":1}'
    hit "$base" "$t_missing" PATCH "/execution/task-instances/$MISSING/skip-downstream" '{"tasks":["consume"]}'

    # TI reads: a frozen fixture, so counts/states/breadcrumbs/previous are byte-comparable.
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=canary&run_ids=routes_base"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=canary&run_ids=routes_base&states=null"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=canary&run_ids=routes_base&states=success"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=canary&run_ids=routes_base&states=null&states=success"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=canary&run_ids=routes_base&task_ids=bash&task_ids=flaky"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=canary&map_index=-1&run_ids=routes_base"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=canary&map_index=0&run_ids=routes_base"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=no_such"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?run_ids=routes_base"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=canary&run_ids=routes_base&logical_dates=2026-11-18T00:00:00Z"
    hit "$base" "$t_flaky" GET "/execution/task-instances/count?dag_id=canary&run_ids=routes_base&logical_dates=2026-11-19T00:00:00Z"

    hit "$base" "$t_flaky" GET "/execution/task-instances/states?dag_id=canary&run_ids=routes_base"
    hit "$base" "$t_flaky" GET "/execution/task-instances/states?dag_id=canary&run_ids=routes_base&task_ids=bash"
    hit "$base" "$t_flaky" GET "/execution/task-instances/states?dag_id=canary&run_ids=routes_base&map_index=-1"
    hit "$base" "$t_flaky" GET "/execution/task-instances/states?dag_id=canary&run_ids=routes_base&logical_dates=2026-11-18T00:00:00Z"
    hit "$base" "$t_flaky" GET "/execution/task-instances/states?dag_id=no_such"

    hit "$base" "$t_flaky" GET "/execution/task-instances/breadcrumbs?dag_id=canary&run_id=routes_base"
    hit "$base" "$t_flaky" GET "/execution/task-instances/breadcrumbs?dag_id=canary&run_id=routes_prev"
    hit "$base" "$t_flaky" GET "/execution/task-instances/breadcrumbs?dag_id=no_such&run_id=routes_base"

    hit "$base" "$t_flaky" GET "/execution/task-instances/previous/canary/bash?logical_date=2026-11-19T00:00:00Z&map_index=-1"
    hit "$base" "$t_flaky" GET "/execution/task-instances/previous/canary/bash?logical_date=2026-11-18T00:00:00Z&map_index=-1"
    hit "$base" "$t_flaky" GET "/execution/task-instances/previous/canary/bash?logical_date=2026-11-19T00:00:00Z&state=failed"
    hit "$base" "$t_flaky" GET "/execution/task-instances/previous/canary/flaky?logical_date=2026-11-19T00:00:00Z&map_index=0"
    hit "$base" "$t_flaky" GET "/execution/task-instances/previous/canary/no_such?logical_date=2026-11-19T00:00:00Z"

    hit "$base" "$t_asset_active" GET "/execution/task-instances/$ti_active/validate-inlets-and-outlets"
    hit "$base" "$t_asset_inactive" GET "/execution/task-instances/$ti_inactive/validate-inlets-and-outlets"
    hit "$base" "$t_flaky" GET "/execution/task-instances/$MISSING/validate-inlets-and-outlets"

    hit "$base" "$t_flaky" GET "/execution/dag-runs/canary/previous?logical_date=2026-11-19T00:00:00Z"
    hit "$base" "$t_flaky" GET "/execution/dag-runs/canary/previous?logical_date=2026-11-19T00:00:00Z&state=failed"
    hit "$base" "$t_flaky" GET "/execution/dag-runs/no_such/previous?logical_date=2026-11-19T00:00:00Z"

    # One note per run: replaces, no-op on null, removes on empty, then sets it again.
    hit "$base" "$t_flaky" PATCH "/execution/task-instances/$flaky/dag-run-note" '{"note":"runtime note"}'
    hit "$base" "$t_flaky" PATCH "/execution/task-instances/$flaky/dag-run-note" '{"note":null}'
    hit "$base" "$t_flaky" PATCH "/execution/task-instances/$flaky/dag-run-note" '{"note":""}'
    hit "$base" "$t_flaky" PATCH "/execution/task-instances/$flaky/dag-run-note" '{"note":"again"}'
    hit "$base" "$t_flaky" PATCH "/execution/task-instances/$MISSING/dag-run-note" '{"note":"x"}'

    hit "$base" "$t_flaky" DELETE "/execution/xcoms/canary/routes_base/flaky/probe?map_index=-1"
    hit "$base" "$t_flaky" DELETE "/execution/xcoms/canary/routes_base/flaky/probe?map_index=-1"
    hit "$base" "$t_flaky" DELETE "/execution/xcoms/canary/routes_base/nope/probe?map_index=-1"
    hit "$base" "$t_flaky" GET "/execution/xcoms/canary/routes_base/flaky/_airflow_loop_decision_reason?map_index=-1"
    hit "$base" "$t_flaky" DELETE "/execution/xcoms/canary/routes_base/flaky/_airflow_loop_decision_reason?map_index=-1"
    hit "$base" "$t_flaky" DELETE "/execution/xcoms/canary/routes_base/nope/_airflow_loop_other?map_index=-1"
    hit "$base" "$t_flaky" POST "/execution/xcoms/canary/routes_base/nope/_airflow_loop_probe" '"set"'
    echo "### note rows"
    psql_q "select coalesce(user_id, 'null') || '|' || coalesce(content, 'null')
              from dag_run_note n join dag_run dr on dr.id = n.dag_run_id
             where dr.run_id = 'routes_base'"
    echo "### xcom rows"
    psql_q "select x.key from xcom_v2 x join task_instance ti on ti.id = x.task_instance_id
             where ti.run_id = 'routes_base' order by x.key"

    # The rows the skip calls left behind: end_date is set and equals start_date on both sides.
    echo "### rows"
    psql_q "select task_id || '|' || coalesce(state, 'null')
                   || '|rmi=' || coalesce(rendered_map_index, 'null')
                   || '|end=' || case when end_date is null then 'null'
                                      when end_date = start_date then 'same-as-start'
                                      else 'other' end
              from task_instance
             where dag_id = 'canary' and run_id = 'routes_base' and working_set
             order by task_id"

    # Mapped XCom slice sequence over five producers: negative bounds clamp like Python slicing.
    for i in 0 1 2 3 4; do
      psql_q "insert into task_instance
        (id, task_id, dag_id, run_id, region_index, region_id, state, try_number, max_tries,
         working_set, pool, pool_slots, dag_version_id, task_display_name)
        select 'bbbbbbbb-0000-4000-8000-00000000000$i', 'flaky', 'canary', 'routes_base', $i,
               '00000000-0000-0000-0000-000000000000', 'success', 1, 0, true, 'default_pool', 1,
               dag_version_id, task_display_name
          from task_instance
         where dag_id = 'canary' and run_id = 'routes_base' and task_id = 'flaky'
           and working_set limit 1" >/dev/null
      # The middle row is a SQL NULL: the offset GET skips it, /item does not.
      value="to_jsonb($((10 + i)))"
      [ "$i" = 2 ] && value="null"
      psql_q "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
              values (gen_random_uuid(), 'bbbbbbbb-0000-4000-8000-00000000000$i', 'seq',
                      $value, '2026-11-18T00:00:00Z', false)" >/dev/null
    done
    SLICE='/execution/xcoms/canary/routes_base/flaky/seq/slice'
    hit "$base" "$t_flaky" GET "$SLICE?start=-2&stop=10"
    hit "$base" "$t_flaky" GET "$SLICE?start=2&stop=-10&step=-1"
    hit "$base" "$t_flaky" GET "$SLICE?start=1&stop=-10&step=-1"
    hit "$base" "$t_flaky" GET "$SLICE?start=-2&stop=4"
    hit "$base" "$t_flaky" GET "$SLICE?start=-10&stop=2"
    hit "$base" "$t_flaky" GET "$SLICE?start=-2&stop=-10"

    # XCom sequence reads: offset, item, HEAD count header, prior dates, POST validation/reply.
    psql_q "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
            select gen_random_uuid(), id, 'probe_prev', '\"prev\"'::jsonb, '2026-11-17T00:00:00Z', false
              from task_instance
             where dag_id = 'canary' and run_id = 'routes_prev' and task_id = 'flaky'
               and working_set limit 1" >/dev/null
    XCOM='/execution/xcoms/canary/routes_base/flaky'
    hit "$base" "$t_flaky" GET "$XCOM/seq?offset=0"
    hit "$base" "$t_flaky" GET "$XCOM/seq?offset=2"
    hit "$base" "$t_flaky" GET "$XCOM/seq?offset=-1"
    hit "$base" "$t_flaky" GET "$XCOM/seq?offset=99"
    hit "$base" "$t_flaky" GET "$XCOM/seq?offset=1&map_index=0"
    hit "$base" "$t_flaky" GET "$XCOM/seq/item/0"
    hit "$base" "$t_flaky" GET "$XCOM/seq/item/-1"
    hit "$base" "$t_flaky" GET "$XCOM/seq/item/99"
    hit "$base" "$t_flaky" GET "$XCOM/seq/item/nope"
    hit_head "$base" "$t_flaky" "$XCOM/seq"
    hit_head "$base" "$t_flaky" "$XCOM/seq?map_index=-1"
    hit "$base" "$t_flaky" GET "$XCOM/seq?previous_iteration=true"
    hit "$base" "$t_flaky" GET "$XCOM/seq?previous_iteration=true&include_prior_dates=true"
    hit "$base" "$t_flaky" GET "$XCOM/seq/slice?previous_iteration=true"
    hit "$base" "$t_flaky" GET "$XCOM/probe_prev"
    hit "$base" "$t_flaky" GET "$XCOM/probe_prev?include_prior_dates=true"
    hit "$base" "$t_flaky" POST "$XCOM/return_value?mapped_length=3" '"mapped"'
    hit "$base" "$t_flaky" POST "$XCOM/other_key?mapped_length=3" '"mapped"'
    hit "$base" "$t_flaky" POST "$XCOM/return_value?mapped_length=2000" '"too-big"'
    hit "$base" "$t_flaky" GET "$XCOM/return_value"
  } > "$out"
}

# The one named divergence: a FastAPI validation body is a list, the port answers one line
# (ADR-037). The explicit `rendered_map_index cannot be empty` 422 is still compared byte for byte.
normalize() {
  sed -E -e 's/^\{"detail":\[\{"type":"(string_type|extra_forbidden|missing)".*$/<<validation-body>>/' \
    -e 's/^\{"detail":"(Input should be a valid string|unknown field ).*"\}$/<<validation-body>>/' \
    -e 's/^invalid [a-z_\/]+$/<<validation-body>>/' "$1"
}

trap thaw EXIT
sh scripts/db-reset.sh >/dev/null
fixture "$BASE"
capture "$BASE" /tmp/routes-original.txt
normalize /tmp/routes-original.txt > /tmp/routes-original.norm
thaw

sh scripts/db-reset.sh >/dev/null
fixture "$BASE"

pkill -f "airflow-execution" 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' "$NATIVE/execution/health" || true)
  [ "$code" = "200" ] && break
  sleep 1
done

capture "$NATIVE" /tmp/routes-native.txt
normalize /tmp/routes-native.txt > /tmp/routes-native.norm
pkill -f "airflow-execution" 2>/dev/null || true
thaw

diff -u /tmp/routes-original.norm /tmp/routes-native.norm && echo "ROUTES MATCH"
# The rows after the two skip calls, checked on their own so the report names them.
sed -n '/^### rows$/,$p' /tmp/routes-original.norm > /tmp/routes-original.rows
sed -n '/^### rows$/,$p' /tmp/routes-native.norm > /tmp/routes-native.rows
diff -u /tmp/routes-original.rows /tmp/routes-native.rows && echo "SKIP-DOWNSTREAM MATCHES"
