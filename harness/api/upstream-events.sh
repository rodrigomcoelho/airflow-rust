#!/usr/bin/env bash
# `GET .../dagRuns/{run}/upstreamAssetEvents`: the consumed events, their created runs, the
# triggering flag, the missing-run 404 and an empty collection.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/upstream-events-front.log 2>&1 &)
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
$COMPOSE stop airflow-scheduler >/dev/null
create up_1 2026-11-19T00:00:00Z
create up_2 2026-11-20T00:00:00Z
create up_3 2026-11-21T00:00:00Z
psql_q "update dag_run set state='success', run_after='2026-11-19T00:00:00.000001Z',
               start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z',
               data_interval_start='2026-11-19T00:00:00Z', data_interval_end='2026-11-20T00:00:00Z'
         where run_id in ('up_1','up_2')" >/dev/null
psql_q "update dag_run set state='queued' where run_id='up_3'" >/dev/null
ASSET=$(psql_q "select id from asset order by id limit 1")
[ -n "$ASSET" ] || { echo "the seed has no asset" >&2; exit 1; }
NAME=$(psql_q "select name from asset where id = $ASSET")
psql_q "insert into asset_event (id, asset_id, extra, source_task_id, source_dag_id, source_run_id,
                                source_task_instance_id, source_map_index, timestamp, partition_key)
        values (9001, $ASSET, '{\"k\":\"v\"}'::json, 'bash', 'canary', 'src_1',
                '11111111-1111-1111-1111-111111111111', -1, '2026-11-19T00:00:01Z', null),
               (9002, $ASSET, '{\"k\":\"w\"}'::json, 'bash', 'canary', 'src_2',
                '11111111-1111-1111-1111-111111111111', 0, '2026-11-19T00:00:02Z', 'p1')" >/dev/null
psql_q "insert into dagrun_asset_event (event_id, dag_run_id)
        select e.id, dr.id from asset_event e, dag_run dr
         where e.id in (9001, 9002) and dr.run_id in ('up_1', 'up_2')" >/dev/null

sh scripts/run-original-cli.sh users create --username events_viewer --firstname Events \
  --lastname Viewer --email events@example.com --role Viewer --password eventspw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"events_viewer","password":"eventspw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

hit() {
  printf '### %s\n' "$1"
  curl -sS -o /tmp/upstream-events-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$1"
  sed -e "s/\"asset_id\": $ASSET/\"asset_id\": <asset>/g" /tmp/upstream-events-body.json
  echo
}

{
  hit '/api/v2/dags/canary/dagRuns/up_1/upstreamAssetEvents'
  hit '/api/v2/dags/canary/dagRuns/up_3/upstreamAssetEvents'
  hit '/api/v2/dags/canary/dagRuns/nope/upstreamAssetEvents'
  hit '/api/v2/assets/events?source_dag_id=canary&source_run_id=src_1'
  hit '/api/v2/assets/events?source_dag_id=canary&order_by=-timestamp'
  hit '/api/v2/assets/events?source_dag_id=canary&limit=1&offset=1&order_by=timestamp'
  hit '/api/v2/assets/events?source_dag_id=canary&name_pattern=shared'
  hit '/api/v2/assets/events?source_dag_id=canary&name_pattern=shared|orders'
  hit "/api/v2/assets/events?source_dag_id=canary&name_pattern=$NAME"
  hit "/api/v2/assets/events?source_dag_id=canary&name_prefix_pattern=shared_"
  hit '/api/v2/assets/events?source_dag_id=canary&name_pattern=~'
  hit '/api/v2/assets/events?source_dag_id=canary&name_prefix_pattern=~'
  hit '/api/v2/assets/events?source_dag_id=canary&name_pattern='
  hit '/api/v2/assets/events?source_dag_id=canary&name_prefix_pattern='
  hit '/api/v2/assets/events?source_dag_id=canary&source_task_id=bash'
  hit '/api/v2/assets/events?source_dag_id=canary&source_task_id=produce'
  hit '/api/v2/assets/events?source_dag_id=canary&source_map_index=-1'
  hit '/api/v2/assets/events?source_dag_id=canary&source_task_instance_id=11111111-1111-1111-1111-111111111111'
  hit "/api/v2/assets/events?source_dag_id=canary&asset_id=$ASSET"
  hit '/api/v2/assets/events?source_dag_id=canary&partition_key=p1'
  hit '/api/v2/assets/events?source_dag_id=canary&extra=k=w'
  hit '/api/v2/assets/events?source_dag_id=canary&timestamp_gte=2026-11-19T00:00:02Z'
  hit '/api/v2/assets/events?source_dag_id=canary&timestamp_lt=2026-11-19T00:00:02Z'
  hit '/api/v2/assets/events?source_dag_id=canary&partition_key_regexp_pattern=p.*'
  hit '/api/v2/assets/events?source_dag_id=canary&extra=nope'
  hit '/api/v2/assets/events?source_dag_id=canary&source_task_instance_id=nope'
  hit '/api/v2/assets/events?source_dag_id=canary&timestamp_gte=nope'
  hit '/api/v2/assets/events?order_by=nope'
  printf '### viewer\n'
  curl -sS -o /tmp/upstream-events-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $VIEWER" \
    "$BASE/api/v2/dags/canary/dagRuns/up_1/upstreamAssetEvents"
  sed -e "s/\"asset_id\": $ASSET/\"asset_id\": <asset>/g" /tmp/upstream-events-body.json
  echo
  printf '### viewer assets/events\n'
  curl -sS -o /tmp/upstream-events-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $VIEWER" \
    "$BASE/api/v2/assets/events?source_dag_id=canary&source_run_id=src_1"
  sed -e "s/\"asset_id\": $ASSET/\"asset_id\": <asset>/g" /tmp/upstream-events-body.json
  echo
} > /tmp/upstream-events-out.txt
cat /tmp/upstream-events-out.txt
# Proxied by design (ADR-085): the regexp timeout and the reference's 422 bodies.
assert_native \
  'GET /api/v2/assets/events?source_dag_id=canary&partition_key_regexp_pattern=p.*' \
  'GET /api/v2/assets/events?source_dag_id=canary&source_task_instance_id=nope' \
  'GET /api/v2/assets/events?source_dag_id=canary&timestamp_gte=nope'
