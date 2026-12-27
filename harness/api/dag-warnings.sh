#!/usr/bin/env bash
# `GET /api/v2/dagWarnings`: the seed warnings, the filters, the order and the error shapes.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/warnings-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
# The warnings are written by the dag-processor on its first parse after the reset.
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag_warning")" -ge 2 ] && break
  sleep 2
done
REST="$(cat .dev-token)"
hit() {
  printf '### %s\n' "$1"
  curl -sS -o /tmp/warnings-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$1"
  sed -E 's/20[0-9]{2}-[0-9]{2}-[0-9]{2}T[^"]+/<t>/g' /tmp/warnings-body.json
  echo
}

{
  hit '/api/v2/dagWarnings'
  hit '/api/v2/dagWarnings?dag_id=example_sensors'
  hit '/api/v2/dagWarnings?warning_type=runtime%20varying%20value'
  hit '/api/v2/dagWarnings?warning_type=nope'
  hit '/api/v2/dagWarnings?limit=1&order_by=-dag_id'
  hit '/api/v2/dagWarnings?order_by=nope'
  hit '/api/v2/dagWarnings?limit=-1'
  hit '/api/v2/dagWarnings?dag_id=&unknown_key=ignored'
  hit '/api/v2/dagWarnings?warning_type=yaml%3Adeprecated_field'
  hit '/api/v2/dagWarnings?warning_type=Yaml%3Ax'
  hit '/api/v2/dagWarnings?warning_type=a%3A'$(python3 -c "print('b'*60)")
  hit '/api/v2/dagWarnings?warning_type=nope&limit=-1&offset=x'
  hit '/api/v2/dagWarnings?order_by=nope&limit=-1'
  hit '/api/v2/dagWarnings?order_by=-message&limit=2'
  hit '/api/v2/dagWarnings?limit=-1&limit=1&offset=%2B0'
} > /tmp/warnings-out.txt
cat /tmp/warnings-out.txt
assert_native
