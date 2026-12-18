#!/usr/bin/env bash
# Multi-team reads: pools, variables, connections and `/ui/teams` must match Airflow 3.4.0 byte
# for byte for SimpleAuthManager callers in team A, team B, an admin, a Viewer and a team-less Op,
# answered natively by the front door.
#
# Starts its own PostgreSQL and reference api-server with two teams, then the Rust front door
# against the same metadata DB and a port-forward to the reference. Needs
# `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-teams-admin
PG_PORT="${TEAMS_ADMIN_PG_PORT:-18950}"
REF_PORT="${TEAMS_ADMIN_REF_PORT:-18948}"
RUST_PORT="${TEAMS_ADMIN_RUST_PORT:-18949}"
REF="http://localhost:$REF_PORT"
RUST="http://localhost:$RUST_PORT"
TMP="$(mktemp -d)"
FRONT=""

stop_front() { [ -z "$FRONT" ] || { kill "$FRONT" && wait "$FRONT"; } 2>/dev/null || true; FRONT=""; }
cleanup() {
  stop_front
  docker rm -f "$NET-api" "$NET-pg" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

wait_for() {
  for _ in $(seq 1 180); do
    curl -sf -o /dev/null -m 2 "$1/api/v2/version" >/dev/null 2>&1 && return
    sleep 1
  done
  echo "$1 did not become healthy" >&2
  docker logs --tail 20 "$NET-api" >&2 || true
  cat "$TMP/front.log" >&2 || true
  exit 1
}

PASSWORDS='{"root":"rootpw","team_a_op":"apw","team_b_op":"bpw","viewer_a":"vpw","op_none":"npw"}'
USERS='root:admin,team_a_op:op:team_a,team_b_op:op:team_b,viewer_a:viewer:team_a,op_none:op'
echo "$PASSWORDS" > "$TMP/passwords.json"

docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

settings=(
  "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
  "AIRFLOW__CORE__MULTI_TEAM=True"
  "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=$USERS"
  "AIRFLOW__API__SECRET_KEY=teams-admin-harness"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
  "AIRFLOW__API_AUTH__JWT_SECRET=teams-admin-harness-secret-teams-admin-harness-secret-teams"
)
env_args=()
for entry in "${settings[@]}"; do env_args+=(-e "$entry"); done
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" "${env_args[@]}" \
  -e PASSWORDS="$PASSWORDS" -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/tmp/passwords.json \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.0}" -c \
  'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate; exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"

seed_rows() {
  local db="$1"
  docker exec -i "$NET-pg" psql -U airflow -d "$db" -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
insert into team (name) values ('team_a'), ('team_b') on conflict do nothing;
insert into slot_pool (id, pool, slots, description, include_deferred, team_name) values
  (960001, 'teamless_pool', 4, 'Global pool', false, null),
  (960002, 'team_a_pool', 4, 'Team A pool', false, 'team_a'),
  (960003, 'team_b_pool', 4, 'Team B pool', false, 'team_b');
insert into variable (id, key, val, description, is_encrypted, team_name) values
  (960001, 'teamless_var', '1', null, false, null),
  (960002, 'team_a_var', '1', null, false, 'team_a'),
  (960003, 'team_b_var', '1', null, false, 'team_b');
insert into connection (id, conn_id, conn_type, description, host, password, extra,
                        is_encrypted, is_extra_encrypted, team_name) values
  (960001, 'teamless_conn', 'http', 'Global connection', 'example.invalid', null, null, false, false, null),
  (960002, 'team_a_conn', 'http', 'Team A connection', 'a.invalid', 'secret', '{"a": 1}', false, false, 'team_a'),
  (960003, 'team_b_conn', 'http', 'Team B connection', 'b.invalid', null, null, false, false, 'team_b');
SQL
}
seed_rows airflow

stop_front
env "${settings[@]}" PORT="$RUST_PORT" \
  AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
  RUST_FALLBACK_LOG="$TMP/fallback" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
  target/debug/run-original-stack > "$TMP/front.log" 2>&1 &
FRONT=$!
wait_for "$RUST"

login() {
  curl -sS -H 'Content-Type: application/json' \
    -d "{\"username\":\"$1\",\"password\":\"$2\"}" "$REF/auth/token" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])'
}

call() {
  local base="$1" label="$2" token="$3" path="$4"
  local args=(-sS -o "$TMP/body" -w '%{http_code}')
  [ "$token" = - ] || args+=(-H "Authorization: Bearer $token")
  local status
  status="$(curl "${args[@]}" "$base$path")"
  echo "### $label $path"
  echo "status=$status"
  cat "$TMP/body"
  echo
}

probe() {
  local base="$1" who="$2" token="$3"
  for path in \
    /api/v2/pools \
    '/api/v2/pools?order_by=name&limit=2&offset=1' \
    '/api/v2/pools?pool_name_prefix_pattern=team_' \
    /api/v2/pools/default_pool \
    /api/v2/pools/teamless_pool \
    /api/v2/pools/team_a_pool \
    /api/v2/pools/team_b_pool \
    /api/v2/pools/missing_pool \
    /api/v2/variables \
    '/api/v2/variables?order_by=-key&limit=2' \
    '/api/v2/variables?variable_key_pattern=team_' \
    /api/v2/variables/teamless_var \
    /api/v2/variables/team_a_var \
    /api/v2/variables/team_b_var \
    /api/v2/variables/missing_var \
    /api/v2/connections \
    '/api/v2/connections?order_by=team_name&limit=2' \
    '/api/v2/connections?connection_id_pattern=team_' \
    /api/v2/connections/teamless_conn \
    /api/v2/connections/team_a_conn \
    /api/v2/connections/team_b_conn \
    /api/v2/connections/missing_conn \
    /ui/teams \
    '/ui/teams?order_by=name' \
    '/ui/teams?order_by=-name' \
    '/ui/teams?limit=1&offset=1' \
    '/ui/teams?limit=0' \
    '/ui/teams?order_by=id' \
    '/ui/teams?limit=-1' \
    '/ui/teams?offset=x' \
    '/ui/teams?order_by=name&order_by=name&order_by=name&order_by=name&order_by=name&order_by=name&order_by=name&order_by=name&order_by=name&order_by=name&order_by=name'
  do
    call "$base" "$who" "$token" "$path"
  done
}

calls() {
  local base="$1"
  probe "$base" admin "$ADMIN"
  probe "$base" team_a_op "$TEAM_A"
  probe "$base" team_b_op "$TEAM_B"
  probe "$base" viewer_a "$VIEWER"
  probe "$base" op_none "$OP_NONE"
}

ADMIN="$(login root rootpw)"
TEAM_A="$(login team_a_op apw)"
TEAM_B="$(login team_b_op bpw)"
VIEWER="$(login viewer_a vpw)"
OP_NONE="$(login op_none npw)"

: > "$TMP/fallback"
calls "$REF" > "$TMP/ref"
calls "$RUST" > "$TMP/rust"
diff "$TMP/ref" "$TMP/rust"
if [ -s "$TMP/fallback" ]; then
  echo "the front door proxied team-aware reads to the original:" >&2
  head -5 "$TMP/fallback" >&2
  exit 1
fi
# An invalid credential is rejected by the original, like every route the gate cannot authorize.
probe "$REF" anonymous - > "$TMP/ref-anonymous"
probe "$RUST" anonymous - > "$TMP/rust-anonymous"
diff "$TMP/ref-anonymous" "$TMP/rust-anonymous"
echo "teams-admin: $(grep -c '^###' "$TMP/ref") answers identical, 0 from the original"

# FAB has no teams: its answers must stay unchanged for the same reads.
stop_front
docker rm -f "$NET-api" >/dev/null 2>&1 || true
docker exec -i "$NET-pg" psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 \
  -c 'drop database if exists airflow_fab' -c 'create database airflow_fab' >/dev/null 2>&1
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" \
  -e AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
  -e AIRFLOW__API__SECRET_KEY=teams-admin-harness \
  -e AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE= \
  -e AIRFLOW__API_AUTH__JWT_SECRET=teams-admin-harness-secret-teams-admin-harness-secret-teams \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow_fab" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.0}" -c \
  'airflow db migrate && airflow users create --username fab_admin --role Admin --firstname Fab --lastname Admin --email fab@example.com --password fabpw && airflow users create --username fab_viewer --role Viewer --firstname Fab --lastname Viewer --email fabv@example.com --password fabvpw && exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"
seed_rows airflow_fab
env \
  AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
  AIRFLOW__API__SECRET_KEY=teams-admin-harness \
  AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE= \
  AIRFLOW__API_AUTH__JWT_SECRET=teams-admin-harness-secret-teams-admin-harness-secret-teams \
  PORT="$RUST_PORT" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow_fab" \
  RUST_FALLBACK_LOG="$TMP/fallback-fab" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
  target/debug/run-original-stack > "$TMP/front-fab.log" 2>&1 &
FRONT=$!
wait_for "$RUST"

FAB_ADMIN="$(login fab_admin fabpw)"
FAB_VIEWER="$(login fab_viewer fabvpw)"
: > "$TMP/fallback-fab"
{
  probe "$REF" fab_admin "$FAB_ADMIN"
  probe "$REF" fab_viewer "$FAB_VIEWER"
} > "$TMP/ref-fab"
{
  probe "$RUST" fab_admin "$FAB_ADMIN"
  probe "$RUST" fab_viewer "$FAB_VIEWER"
} > "$TMP/rust-fab"
diff "$TMP/ref-fab" "$TMP/rust-fab"
if grep -q '^GET /api/v2/' "$TMP/fallback-fab"; then
  echo "the FAB front door proxied a native API read:" >&2
  cat "$TMP/fallback-fab" >&2
  exit 1
fi
echo "teams-admin FAB: $(grep -c '^###' "$TMP/ref-fab") answers unchanged"
