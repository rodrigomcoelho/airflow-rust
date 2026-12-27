#!/usr/bin/env bash
# Phase 4: pool, variable and connection writes (single and bulk) on the front door, for an admin
# and a restricted FAB role. Every request is native; both sides must answer the same bytes, leave
# the same rows and audit rows, and the front door fallback log must stay empty.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
REST="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
airflow_cli() { $COMPOSE exec -T airflow-apiserver airflow "$@" >/dev/null; }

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

hit_as() {
  local token="$1" method="$2" path="$3" body="${4:-}"
  printf '### %s %s\n' "$method" "$path"
  if [ -n "$body" ]; then
    curl -sS -X "$method" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d "$body" -w '\n<<%{http_code}>>\n' "$BASE$path"
  else
    curl -sS -X "$method" -H "Authorization: Bearer $token" -w '\n<<%{http_code}>>\n' "$BASE$path"
  fi
}
hit() { hit_as "$REST" "$@"; }

sh scripts/db-reset.sh >/dev/null
[ "$MODE" != "--rust" ] || : > "$FALLBACK_LOG"
psql_q "delete from log" >/dev/null
airflow_cli roles create vars_writer
airflow_cli roles add-perms vars_writer -r Pools Variables Connections -a can_read
airflow_cli roles add-perms vars_writer -r Variables -a can_create can_edit can_delete
airflow_cli users create --username fab_restricted --role vars_writer --firstname Restricted --lastname Fab --email restricted@example.com --password restrictedpw
airflow_cli users create --username fab_viewer --role Viewer --firstname Viewer --lastname Fab --email viewer@example.com --password viewerpw
login() {
  curl -sS -H 'Content-Type: application/json' \
    -d "{\"username\":\"$1\",\"password\":\"$2\"}" http://localhost:8080/auth/token |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])'
}
RESTRICTED="$(login fab_restricted restrictedpw)"
VIEWER="$(login fab_viewer viewerpw)"

# Valid connection writes carrying `port` must be answered natively, not proxied.
{
  hit POST /api/v2/connections '{"connection_id":"port_conn","conn_type":"http","host":"example.com","port":8080}'
  hit GET /api/v2/connections/port_conn
  hit PATCH /api/v2/connections/port_conn '{"connection_id":"port_conn","conn_type":"http","port":70000}'
  hit GET /api/v2/connections/port_conn
  hit PATCH /api/v2/connections/port_conn '{"connection_id":"port_conn","conn_type":"http","port":null}'
  hit GET /api/v2/connections/port_conn
  hit DELETE /api/v2/connections/port_conn
  # A string port is coerced by pydantic (lax int) and stored as an integer.
  hit POST /api/v2/connections '{"connection_id":"bad_port","conn_type":"http","port":"8080"}'
} > /tmp/writes-out.txt
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  echo "connection writes fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi

{
  hit GET /api/v2/pools
  hit POST /api/v2/pools '{"name":"harness_pool","slots":3,"description":"write test","include_deferred":false}'
  hit GET /api/v2/pools
  hit GET /api/v2/pools/harness_pool
  # A valid non-default PATCH carries pool, slots and include_deferred; the missing fields are a
  # nested BasePool request validation 422.
  hit PATCH /api/v2/pools/harness_pool '{"pool":"harness_pool","slots":5,"include_deferred":false}'
  hit GET /api/v2/pools/harness_pool
  hit PATCH '/api/v2/pools/harness_pool?update_mask=slots' '{"pool":"harness_pool","slots":6,"description":"ignored","include_deferred":false}'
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

{
  echo '### viewer denied and admin invalid writes'
  hit_as "$VIEWER" POST /api/v2/variables '{"key":"viewer_var","value":"x"}'
  hit_as "$VIEWER" PATCH /api/v2/variables/missing '{"key":"missing","value":"x"}'
  hit_as "$VIEWER" DELETE /api/v2/variables/missing
  hit_as "$VIEWER" PATCH /api/v2/variables '{"actions":[]}'
  hit_as "$VIEWER" PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["missing"]}]}'
  hit_as "$VIEWER" POST /api/v2/pools '{"name":"viewer_pool","slots":1,"include_deferred":false}'
  hit_as "$VIEWER" PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["missing"]}]}'
  hit_as "$VIEWER" POST /api/v2/connections '{"connection_id":"viewer_conn","conn_type":"http"}'
  hit_as "$VIEWER" PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["missing"]}]}'
  hit POST /api/v2/variables '{"key":"","value":"x"}'
  hit POST /api/v2/pools '{"name":"bad","include_deferred":false}'
  hit POST /api/v2/connections '{"connection_id":"bad","conn_type":"http","extra":"not-json"}'
  hit PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bad","value":"x"}]}]}'
  echo '### restricted single writes'
  hit_as "$RESTRICTED" POST /api/v2/pools '{"name":"restricted_pool","slots":1,"include_deferred":false}'
  hit_as "$RESTRICTED" PATCH /api/v2/pools/default_pool '{"pool":"default_pool","slots":1,"include_deferred":false}'
  hit_as "$RESTRICTED" DELETE /api/v2/pools/default_pool
  hit_as "$RESTRICTED" POST /api/v2/variables '{"key":"restricted_var","value":"rsv-secret-one","description":"restricted desc"}'
  hit_as "$RESTRICTED" GET /api/v2/variables/restricted_var
  hit_as "$RESTRICTED" PATCH /api/v2/variables/restricted_var '{"key":"restricted_var","value":"rsv-secret-two","description":"restricted updated"}'
  hit_as "$RESTRICTED" GET /api/v2/variables/restricted_var
  hit_as "$RESTRICTED" POST /api/v2/connections '{"connection_id":"restricted_conn","conn_type":"http"}'
  hit_as "$RESTRICTED" DELETE /api/v2/connections/restricted_conn
  echo '### restricted bulk writes'
  hit_as "$RESTRICTED" PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"restricted_bulk_pool","slots":1,"include_deferred":false}]}]}'
  hit_as "$RESTRICTED" PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"restricted_bulk_conn","conn_type":"http"}]}]}'
  hit_as "$RESTRICTED" PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"restricted_bulk_var","value":"rbv-secret-one","description":"restricted bulk"}]}]}'
  hit_as "$RESTRICTED" GET /api/v2/variables/restricted_bulk_var
  hit_as "$RESTRICTED" PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"restricted_bulk_var","value":"rbv-secret-two","description":"restricted bulk2"}]}]}'
  hit_as "$RESTRICTED" DELETE /api/v2/variables/restricted_bulk_var
  echo '### admin bulk pools'
  hit PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_persist","slots":2,"description":"bulk pool","include_deferred":false}]},{"action":"update","entities":[{"name":"bulk_pool_persist","slots":3,"description":"bulk pool 2","include_deferred":true}],"update_mask":["description","include_deferred"]},{"action":"create","action_on_existence":"overwrite","entities":[{"name":"bulk_pool_persist","slots":4}]}]}'
  hit PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_tmp","slots":1,"include_deferred":false}]},{"action":"update","entities":[{"name":"bulk_pool_persist","slots":5}]}]}'
  hit GET /api/v2/pools/bulk_pool_tmp
  hit PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"default_pool","slots":3,"include_deferred":false}]}]}'
  hit PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["default_pool"]}]}'
  hit PATCH /api/v2/pools '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_bulk_pool"]}]}'
  hit PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_dup","slots":1,"include_deferred":false}]},{"action":"create","entities":[{"name":"bulk_pool_dup","slots":2,"include_deferred":false}]}]}'
  hit GET /api/v2/pools/bulk_pool_dup
  hit PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_dup2","slots":1,"include_deferred":false},{"name":"bulk_pool_dup2","slots":2,"include_deferred":false}]}]}'
  hit GET /api/v2/pools/bulk_pool_dup2
  hit PATCH /api/v2/pools '{"actions":[{"action":"update","action_on_non_existence":"overwrite","entities":[{"name":"missing_bulk_pool","slots":2,"include_deferred":false}]}]}'
  echo '### admin bulk variables'
  hit PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_persist","value":"bkv-secret-one","description":"bulk var"},{"key":"bulk_var_persist","value":"bkv-secret-two","description":"bulk var 2"}]}]}'

  hit GET /api/v2/variables/bulk_var_persist
  hit PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_persist","value":"x"}]}]}'
  hit PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_partial_ok","value":"partial"}]},{"action":"create","entities":[{"key":"bulk_var_persist","value":"x"}]}]}'
  hit PATCH /api/v2/variables '{"actions":[{"action":"create","action_on_existence":"skip","entities":[{"key":"bulk_var_persist","value":"ignored"},{"key":"bulk_var_skip","value":"{\"password\":\"oldsecret\",\"host\":\"old\"}","description":"skip"}]}]}'
  hit PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_skip","value":"{\"password\": \"***\", \"host\": \"newer\"}","description":"updated"}],"update_mask":["value"]}]}'
  hit GET /api/v2/variables/bulk_var_skip
  sh scripts/run-original-cli.sh variables get bulk_var_skip
  hit PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_skip","value":"x"}],"update_mask":["key"]}]}'
  hit PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"missing_bulk_var","value":"x"}]}]}'
  hit PATCH /api/v2/variables '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"key":"missing_bulk_var","value":"x"}]}]}'
  hit PATCH /api/v2/variables '{"actions":[{"action":"update","action_on_non_existence":"overwrite","entities":[{"key":"missing_bulk_var","value":"x"}]}]}'
  hit PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bad_team_bulk_var","value":"x","team_name":"team_a"}]}]}'
  hit PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["bulk_var_persist","bulk_var_persist","missing_bulk_var"]}]}'
  hit GET /api/v2/variables/bulk_var_persist
  hit PATCH /api/v2/variables '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_bulk_var"]}]}'
  echo '### admin bulk connections'
  hit PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"bulk_conn_persist","conn_type":"http","description":"bulk conn","host":"bulk.invalid","login":"u","password":"bconn-secret","extra":"{\"path\":\"/bulk\",\"secret\":\"extra-secret\"}"}]}]}'
  hit GET /api/v2/connections/bulk_conn_persist
  hit PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"bulk_conn_persist","conn_type":"http","description":"bulk conn 2","host":"bulk2.invalid","password":"***","extra":"{\"path\":\"/new\",\"secret\":\"***\"}"}]}]}'
  hit GET /api/v2/connections/bulk_conn_persist
  hit PATCH /api/v2/connections '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"connection_id":"bulk_conn_persist","conn_type":"http","login":"u2"}]}]}'
  hit GET /api/v2/connections/bulk_conn_persist
  hit PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"bulk_conn_rollback","conn_type":"http"}]},{"action":"create","entities":[{"connection_id":"bulk_conn_dup","conn_type":"http"},{"connection_id":"bulk_conn_dup","conn_type":"http"}]}]}'
  hit GET /api/v2/connections/bulk_conn_rollback
  hit PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"missing_bulk_conn","conn_type":"http"}]}]}'
  hit PATCH /api/v2/connections '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"connection_id":"missing_bulk_conn","conn_type":"http"}]}]}'
  hit PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"bad_team_bulk_conn","conn_type":"http","team_name":"team_a"}]}]}'
  hit PATCH /api/v2/connections '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_bulk_conn"]}]}'
  echo '### audit log'
  psql_q "select coalesce(event,'-') || '|' || coalesce(owner,'-') || '|' || coalesce(owner_display_name,'-') || '|' || coalesce(team_name,'-') || '|' || coalesce(extra,'-') from log where event in ('post_pool','patch_pool','delete_pool','post_variable','patch_variable','delete_variable','post_connection','patch_connection','delete_connection','bulk_pools','bulk_variables','bulk_connections') order by event, owner, owner_display_name, team_name, extra" | tee /tmp/writes-audit.txt
} >> /tmp/writes-out.txt
if grep -qE 'bconn-secret|extra-secret|oldsecret|rsv-secret|rbv-secret|bkv-secret' /tmp/writes-audit.txt; then
  echo "a secret value leaked into the audit log:" >&2
  grep -nE 'bconn-secret|extra-secret|oldsecret|rsv-secret|rbv-secret|bkv-secret' /tmp/writes-audit.txt >&2
  exit 1
fi
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  echo "writes fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi

# The 409 body of the global unique-constraint handler carries a random request id.
sed -E 's/ID [A-Za-z0-9]{8}/ID <id>/g' /tmp/writes-out.txt
