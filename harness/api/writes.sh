#!/usr/bin/env bash
# Phase 4: pool and variable writes on the front door. POST/GET/DELETE are native; PATCH and the
# validation / duplicate shapes decline to the reference, so both sides must leave the same rows and
# answer the same bytes. Same driver for the original api-server and for the front door.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
REST="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/writes-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/pools-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' -H "Authorization: Bearer $REST" \
      http://localhost:18080/api/v2/monitor/health || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi

cleanup() {
  kill_own target/debug/run-original-stack
  $COMPOSE up -d airflow-apiserver >/dev/null 2>&1 || true
}
trap cleanup EXIT

hit() {
  local method="$1" path="$2" body="${3:-}"
  printf '### %s %s\n' "$method" "$path"
  if [ -n "$body" ]; then
    curl -sS -X "$method" -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
      -d "$body" -w '\n<<%{http_code}>>\n' "$BASE$path"
  else
    curl -sS -X "$method" -H "Authorization: Bearer $REST" -w '\n<<%{http_code}>>\n' "$BASE$path"
  fi
}

sh scripts/db-reset.sh >/dev/null
[ "$MODE" != "--rust" ] || : > "$FALLBACK_LOG"

# Valid connection writes carrying `port` must be answered natively, not proxied.
{
  hit POST /api/v2/connections '{"connection_id":"port_conn","conn_type":"http","host":"example.com","port":8080}'
  hit GET /api/v2/connections/port_conn
  hit PATCH /api/v2/connections/port_conn '{"connection_id":"port_conn","conn_type":"http","port":70000}'
  hit GET /api/v2/connections/port_conn
  hit PATCH /api/v2/connections/port_conn '{"connection_id":"port_conn","conn_type":"http","port":null}'
  hit GET /api/v2/connections/port_conn
  hit DELETE /api/v2/connections/port_conn
  # A non-integer port is a pydantic 422 the unit declines to the reference.
  hit POST /api/v2/connections '{"connection_id":"bad_port","conn_type":"http","port":"8080"}'
} > /tmp/writes-out.txt
if [ "$MODE" = "--rust" ]; then
  if grep -v '^POST /api/v2/connections$' "$FALLBACK_LOG" | grep -q .; then
    echo "valid connection writes fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
  if [ "$(grep -c '^POST /api/v2/connections$' "$FALLBACK_LOG")" != 1 ]; then
    echo "the invalid port case did not fall back exactly once" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi

{
  hit GET /api/v2/pools
  hit POST /api/v2/pools '{"name":"harness_pool","slots":3,"description":"write test","include_deferred":false}'
  hit GET /api/v2/pools
  hit GET /api/v2/pools/harness_pool
  # A valid non-default PATCH carries pool, slots and include_deferred; the missing fields are a
  # pydantic 422 the unit declines to the reference.
  hit PATCH /api/v2/pools/harness_pool '{"pool":"harness_pool","slots":5,"include_deferred":false}'
  hit GET /api/v2/pools/harness_pool
  hit PATCH /api/v2/pools/harness_pool '{"pool":"harness_pool","slots":7}'
  hit PATCH /api/v2/pools/harness_pool '{"pool":"wrong","slots":7,"include_deferred":false}'
  hit PATCH /api/v2/pools/no_such '{"pool":"no_such","slots":7,"include_deferred":false}'
  hit PATCH /api/v2/pools/default_pool '{"pool":"default_pool","slots":7,"include_deferred":false}' 
  hit POST /api/v2/pools '{"name":"harness_pool","slots":1}'
  hit POST /api/v2/pools '{"name":"bad_slots","slots":-2}'
  hit POST /api/v2/pools '{"name":"team_pool","slots":1,"team_name":"analytics"}'
  hit POST /api/v2/pools '{"name":"  ","slots":1}'
  hit DELETE /api/v2/pools/default_pool
  hit DELETE /api/v2/pools/harness_pool
  hit DELETE /api/v2/pools/harness_pool
  hit GET /api/v2/pools/harness_pool
  echo '### rows'
  psql_q "select pool || '|' || slots || '|' || coalesce(description, 'null') || '|'
                 || include_deferred || '|' || coalesce(team_name, 'null')
            from slot_pool order by id"
  hit POST /api/v2/variables '{"key":"harness_var","value":"secret","description":"write test"}'
  hit GET /api/v2/variables/harness_var
  hit POST /api/v2/variables '{"key":"db_password","value":"hunter2"}'
  hit GET /api/v2/variables/db_password
  hit POST /api/v2/variables '{"key":"masked_secret","value":"hunter2"}'
  hit GET /api/v2/variables/masked_secret
  hit PATCH /api/v2/variables/masked_secret '{"key":"masked_secret","value":"***","description":"kept"}'
  hit GET /api/v2/variables/masked_secret
  hit POST /api/v2/variables '{"key":"masked_conf","value":"{\"password\":\"secret\",\"host\":\"old\"}","description":"orig"}'
  hit GET /api/v2/variables/masked_conf
  hit PATCH /api/v2/variables/masked_conf '{"key":"masked_conf","value":"{\"password\": \"***\", \"host\": \"new\"}","description":"changed"}'
  hit GET /api/v2/variables/masked_conf
  echo '### masked variable values'
  sh scripts/run-original-cli.sh variables get masked_secret
  sh scripts/run-original-cli.sh variables get masked_conf
  hit PATCH /api/v2/variables/harness_var '{"key":"harness_var","value":"updated"}'
  hit GET /api/v2/variables/harness_var
  hit PATCH /api/v2/variables/harness_var '{"key":"other","value":"x"}'
  hit PATCH /api/v2/variables/missing '{"key":"missing","value":"x"}'
  hit POST /api/v2/variables '{"key":"harness_var","value":"again"}'
  hit POST /api/v2/variables '{"key":"json_var","value":{"a":1}}'
  hit POST /api/v2/variables '{"key":"  ","value":"x"}'
  hit GET /api/v2/variables?limit=10
  hit DELETE /api/v2/variables/harness_var
  hit DELETE /api/v2/variables/harness_var
  hit GET /api/v2/variables/harness_var
  echo '### variable rows'
  psql_q "select key || '|' || is_encrypted || '|' || coalesce(description, 'null')
            from variable order by id"
  hit POST /api/v2/connections '{"connection_id":"harness_conn","conn_type":"http","host":"example.com","login":"u","password":"pw","port":8080,"extra":"{\"a\":1}"}'
  hit GET /api/v2/connections/harness_conn
  hit POST /api/v2/connections '{"connection_id":"harness_conn","conn_type":"http"}'
  hit POST /api/v2/connections '{"connection_id":"empty_extra","conn_type":"http","extra":""}'
  hit POST /api/v2/connections '{"connection_id":"bad_extra","conn_type":"http","extra":"not-json"}'
  hit POST /api/v2/connections '{"connection_id":"team_conn","conn_type":"http","team_name":"analytics"}'
  hit PATCH /api/v2/connections/harness_conn '{"connection_id":"harness_conn","conn_type":"http","host":"new.example.com"}'
  hit GET /api/v2/connections/harness_conn
  hit PATCH /api/v2/connections/harness_conn '{"connection_id":"wrong","conn_type":"http","host":"x"}'
  hit PATCH /api/v2/connections/no_such '{"connection_id":"no_such","conn_type":"http"}'
  hit PATCH /api/v2/connections/harness_conn '{"connection_id":"harness_conn","conn_type":"postgres","password":"new","extra":null}'
  hit GET /api/v2/connections/harness_conn
  hit PATCH '/api/v2/connections/harness_conn?update_mask=host' '{"connection_id":"harness_conn","conn_type":"http","host":"masked.example.com"}'
  hit GET /api/v2/connections/harness_conn
  hit DELETE /api/v2/connections/harness_conn
  hit DELETE /api/v2/connections/harness_conn
  hit GET /api/v2/connections/harness_conn
  hit POST /api/v2/connections '{"connection_id":"sensitive_conn","conn_type":"http","extra":"{\"kube_config\":\"secret\",\"kube_config_path\":\"/k\",\"routingKey\":\"rk\",\"extra__aws__app_key\":\"ak\",\"credential_config_file\":\"/c\",\"host\":\"h\"}"}'
  hit GET /api/v2/connections/sensitive_conn
  hit PATCH /api/v2/connections/sensitive_conn '{"connection_id":"sensitive_conn","conn_type":"http","extra":"{\"kube_config\": \"***\", \"kube_config_path\": \"/new\"}"}'
  hit GET /api/v2/connections/sensitive_conn
  hit DELETE /api/v2/connections/sensitive_conn
  echo '### connection rows'
  psql_q "select conn_id || '|' || conn_type || '|' || coalesce(host, 'null') || '|'
                 || coalesce(port::text, 'null') || '|'
                 || (password is not null) || '|' || is_encrypted || '|'
                 || (extra is not null) || '|' || is_extra_encrypted || '|'
                 || coalesce(team_name, 'null')
            from connection order by id"
} >> /tmp/writes-out.txt

# The 409 body of the global unique-constraint handler carries a random request id.
sed -E 's/ID [A-Za-z0-9]{8}/ID <id>/g' /tmp/writes-out.txt
