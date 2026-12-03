#!/usr/bin/env bash
# E14: `asset-events/by-asset` and `/by-asset-alias` with their filters and error shape.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="$(cat rust/.dev-token)"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml"

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
mint() {
  local sub="$1" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"execution","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}
quote() { python3 -c "import urllib.parse,sys;print(urllib.parse.quote(sys.argv[1], safe=''))" "$1"; }
hit() { curl -sS -H "Authorization: Bearer $TOKEN" -w '\n<<%{http_code}>>\n' "$1$2"; }

sh scripts/db-reset.sh >/dev/null
pkill -f airflow-execution 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/asset-events-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done
cleanup() {
  pkill -f airflow-execution 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"events_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='events_1' and working_set")" -ge 5 ] && break
  sleep 1
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
psql_q "update dag_run set state='queued', start_date=null, end_date=null where dag_id='canary' and run_id='events_1'" >/dev/null
TI=$(psql_q "select id from task_instance where dag_id='canary' and run_id='events_1' and task_id='bash' and working_set")
read -r NAME URI ASSET_ID <<<"$(psql_q "select a.name || ' ' || a.uri || ' ' || a.id from asset a join asset_active aa on aa.name = a.name and aa.uri = a.uri order by a.id limit 1")"
ALIAS_ID=$(psql_q "select id from asset_alias order by id limit 1")
RUN_ID=$(psql_q "select id from dag_run where dag_id='canary' and run_id='events_1'")

psql_q "delete from asset_event" >/dev/null
psql_q "insert into asset_event (asset_id, extra, source_task_id, source_dag_id, source_run_id, source_task_instance_id, source_map_index, timestamp, partition_key)
        values ($ASSET_ID, '{\"k\":\"v1\"}', 'bash', 'canary', 'events_1', '$TI', -1, '2026-11-19T10:00:00Z', 'p1'),
               ($ASSET_ID, '{\"k\":\"v2\"}', 'bash', 'canary', 'events_1', '$TI', -1, '2026-11-19T11:00:00Z', 'p2'),
               ($ASSET_ID, '{}', null, null, null, null, -1, '2026-11-19T12:00:00Z', null)" >/dev/null
psql_q "insert into dagrun_asset_event (dag_run_id, event_id)
        select $RUN_ID, id from asset_event where timestamp = '2026-11-19T11:00:00Z'" >/dev/null
psql_q "insert into asset_alias_asset_event (alias_id, event_id)
        select $ALIAS_ID, id from asset_event where timestamp = '2026-11-19T12:00:00Z'" >/dev/null

TOKEN=$(mint "$(uuidgen | tr 'A-Z' 'a-z')")
fail=0
compare() {
  local label="$1" path="$2"
  local reference native
  reference=$(hit "$BASE" "$path")
  native=$(hit "$NATIVE" "$path")
  if [ "$reference" != "$native" ]; then
    echo "MISMATCH $label:" >&2
    echo "  reference $reference" >&2
    echo "  native    $native" >&2
    fail=1
  fi
}

# Both `name` and `uri` are required query parameters; an empty one selects the other branch.
NAMEQ="name=$(quote "$NAME")"
URIQ="uri=$(quote "$URI")"
EMPTY="uri="
compare "name and uri" "/execution/asset-events/by-asset?$NAMEQ&$URIQ"
compare "by name only" "/execution/asset-events/by-asset?$NAMEQ&$EMPTY"
compare "by uri only" "/execution/asset-events/by-asset?name=&$URIQ"
compare "descending" "/execution/asset-events/by-asset?$NAMEQ&$EMPTY&ascending=false"
compare "limit" "/execution/asset-events/by-asset?$NAMEQ&$EMPTY&limit=2"
compare "after" "/execution/asset-events/by-asset?$NAMEQ&$EMPTY&after=$(quote 2026-11-19T11:30:00+00:00)"
compare "extra" "/execution/asset-events/by-asset?$NAMEQ&$EMPTY&extra=$(quote k=v1)"
compare "partition key" "/execution/asset-events/by-asset?$NAMEQ&$EMPTY&partition_key=p2"
compare "partition regex" "/execution/asset-events/by-asset?$NAMEQ&$EMPTY&partition_key_regexp_pattern=$(quote '^p')"
compare "name mismatch" "/execution/asset-events/by-asset?$NAMEQ&uri=$(quote other-uri)"
compare "unknown asset" "/execution/asset-events/by-asset?name=nope&$EMPTY"
compare "by alias" "/execution/asset-events/by-asset-alias?name=$(quote "$(psql_q "select name from asset_alias where id = $ALIAS_ID")")"

status() { grep -o '<<[0-9]*>>' | tr -d '<>'; }
# Omitted parameters are a 422 in both (the body shape is the port's, ADR-037).
for partial in "" "?$NAMEQ" "?$URIQ"; do
  [ "$(hit "$BASE" "/execution/asset-events/by-asset$partial" | status)" = "$(hit "$NATIVE" "/execution/asset-events/by-asset$partial" | status)" ] || {
    echo "MISMATCH missing parameter status ($partial)" >&2; fail=1; }
done
# Present but empty reaches the route's own 400.
compare "empty parameters" "/execution/asset-events/by-asset?name=&uri="

echo "asset-events: asset=$NAME alias=$ALIAS_ID"
[ "$fail" = "0" ] && echo "ASSET EVENTS MATCH"
exit "$fail"
