#!/usr/bin/env bash
# Connection test matrix (immediate and enqueued): stored-only vs complete bodies, validation 422s, masked values, the
# disabled/readability 404s and multi-team role checks. A/B byte-for-byte against 3.4.1 with the
# metadata child running in the reference container and no front-door fallback.
#
# Starts its own PostgreSQL and reference api-server with two teams and [core] test_connection
# enabled, then the Rust front door against the same metadata DB. Needs `cargo build -p
# airflow-api-server --bin run-original-stack` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-connection-test
PG_PORT="${CONNECTION_TEST_PG_PORT:-18970}"
REF_PORT="${CONNECTION_TEST_REF_PORT:-18968}"
RUST_PORT="${CONNECTION_TEST_RUST_PORT:-18969}"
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
  "AIRFLOW__CORE__TEST_CONNECTION=Enabled"
  "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=$USERS"
  "AIRFLOW__API__SECRET_KEY=connection-test-harness"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
  "AIRFLOW__API_AUTH__JWT_SECRET=connection-test-harness-secret-connection-test-harness-secret-1"
)
env_args=()
for entry in "${settings[@]}"; do env_args+=(-e "$entry"); done
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" "${env_args[@]}" \
  -e PASSWORDS="$PASSWORDS" -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e PYTHONDONTWRITEBYTECODE=1 \
  -e AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/tmp/passwords.json \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
  -v "$PWD/scripts:/opt/airflow/scripts:ro" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate; exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"

docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
insert into team (name) values ('team_a'), ('team_b') on conflict do nothing;
insert into connection (id, conn_id, conn_type, description, host, password, extra,
                        is_encrypted, is_extra_encrypted, team_name) values
  (970001, 'stored_global', 'fs', 'Global fs', null, null, '{"path":"/"}', false, false, null),
  (970002, 'stored_team_a', 'fs', 'Team A fs', null, null, '{"path":"/"}', false, false, 'team_a'),
  (970003, 'stored_team_b', 'fs', 'Team B fs', null, null, '{"path":"/"}', false, false, 'team_b');
SQL

stop_front
env "${settings[@]}" PORT="$RUST_PORT" \
  AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
  RUST_API_METADATA_CHILD="docker exec -i $NET-api python3.13 /opt/airflow/scripts/metadata_child.py" \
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
  local base="$1" label="$2" token="$3" body="$4"
  local args=(-sS -o "$TMP/body" -w '%{http_code}' -X POST
    -H 'Content-Type: application/json' -d "$body")
  [ "$token" = - ] || args+=(-H "Authorization: Bearer $token")
  local status
  status="$(curl "${args[@]}" "$base/api/v2/connections/test")"
  echo "### $label $body"
  echo "status=$status"
  cat "$TMP/body"
  echo
}

probe() {
  local base="$1" who="$2" token="$3" label body
  while IFS='|' read -r label body; do
    call "$base" "$who" "$token" "$body"
  done <<'CASES'
stored-missing|{"connection_id":"missing_conn"}
stored-global|{"connection_id":"stored_global"}
stored-team-a|{"connection_id":"stored_team_a"}
stored-team-b|{"connection_id":"stored_team_b"}
stored-team-b-name|{"connection_id":"stored_team_b","team_name":"team_b"}
stored-unknown-team|{"connection_id":"stored_global","team_name":"team_ghost"}
stored-team-type|{"connection_id":"stored_global","team_name":7}
stored-invalid-id|{"connection_id":"bad id"}
stored-extra-field|{"connection_id":"stored_global","host":null}
complete-new|{"connection_id":"new_conn","conn_type":"fs","description":null,"host":null,"login":null,"schema":null,"port":null,"password":null,"extra":"{\"path\":\"/\"}"}
complete-existing|{"connection_id":"stored_team_a","conn_type":"fs","description":null,"host":null,"login":null,"schema":null,"port":null,"password":null,"extra":"{\"path\":\"/\"}"}
complete-team-b|{"connection_id":"new_conn","conn_type":"fs","host":null,"login":null,"schema":null,"port":null,"password":null,"extra":null,"team_name":"team_b"}
partial-conn-type|{"connection_id":"stored_global","conn_type":"fs"}
partial-host|{"connection_id":"stored_global","host":"h"}
partial-description|{"connection_id":"stored_global","description":"d"}
missing-extra|{"connection_id":"new_conn","conn_type":"fs","host":null,"login":null,"schema":null,"port":null,"password":null}
null-conn-type|{"connection_id":"new_conn","conn_type":null,"host":null,"login":null,"schema":null,"port":null,"password":null,"extra":null}
masked-password|{"connection_id":"new_conn","conn_type":"fs","host":null,"login":null,"schema":null,"port":null,"password":"***","extra":null}
masked-partial-password|{"connection_id":"new_conn","conn_type":"fs","host":null,"login":null,"schema":null,"port":null,"password":"Bearer ***","extra":null}
masked-extra|{"connection_id":"new_conn","conn_type":"fs","host":null,"login":null,"schema":null,"port":null,"password":"pw","extra":"{\"kube_config\":\"***\"}"}
masked-nested-extra|{"connection_id":"new_conn","conn_type":"fs","host":null,"login":null,"schema":null,"port":null,"password":"pw","extra":"{\"auth\":{\"token\":\"***\"}}"}
unknown-field|{"connection_id":"stored_global","conn_id":"x"}
bad-extra|{"connection_id":"new_conn","conn_type":"fs","host":null,"login":null,"schema":null,"port":null,"password":null,"extra":"not-json"}
bad-port|{"connection_id":"new_conn","conn_type":"fs","host":null,"login":null,"schema":null,"port":"x","password":null,"extra":null}
empty-body|{}
CASES
}

# Enqueued tests (`/connections/enqueue-test`): no scheduler runs on either side, so they stay
# pending. Tokens and timestamps differ by nature and are blanked.
poll() {
  local base="$1" label="$2" token="$3" test_token="$4" status
  local args=(-sS -o "$TMP/body" -w '%{http_code}' -H "Authorization: Bearer $token")
  [ "$test_token" = - ] || args+=(-H "Airflow-Connection-Test-Token: $test_token")
  status="$(curl "${args[@]}" "$base/api/v2/connections/enqueue-test")"
  echo "### $label"
  echo "status=$status"
  cat "$TMP/body"
  echo
}

enqueue() {
  local base="$1" who="$2" token="$3" label body status test_token
  while IFS='|' read -r label body; do
    status="$(curl -sS -o "$TMP/body" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
      -H "Authorization: Bearer $token" -d "$body" "$base/api/v2/connections/enqueue-test")"
    echo "### enqueue $who $label"
    echo "status=$status"
    cat "$TMP/body"
    echo
    [ "$status" = 202 ] || continue
    test_token="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["token"])' "$TMP/body")"
    poll "$base" "poll own $who $label" "$token" "$test_token"
    poll "$base" "poll team_b_op $who $label" "$TEAM_B" "$test_token"
  done <<'CASES'
new|{"connection_id":"enq_new","conn_type":"fs","password":"pw","extra":"{\"path\":\"/\"}","queue":"q"}
again|{"connection_id":"enq_new","conn_type":"fs"}
team-a-commit|{"connection_id":"stored_team_a","conn_type":"fs","commit_on_success":true}
team-mismatch|{"connection_id":"stored_global","conn_type":"fs","team_name":"team_b"}
bad-executor|{"connection_id":"enq_x","conn_type":"fs","executor":"Nope"}
missing-type|{"connection_id":"enq_x"}
unknown-field|{"connection_id":"enq_x","conn_type":"fs","zzz":1}
null-commit|{"connection_id":"enq_x","conn_type":"fs","commit_on_success":null}
CASES
  poll "$base" "poll unknown $who" "$token" nope
  poll "$base" "poll no header $who" "$token" -
}

sql() { docker exec "$NET-pg" psql -U airflow -d airflow -X -At -v ON_ERROR_STOP=1 -c "$1"; }

enqueued() {
  local base="$1"
  sql 'delete from connection_test_request' >/dev/null
  enqueue "$base" admin "$ADMIN"
  enqueue "$base" team_a_op "$TEAM_A"
  enqueue "$base" viewer_a "$VIEWER"
  enqueue "$base" op_none "$OP_NONE"
  sql "select connection_id, active_connection_id, state, conn_type, queue, executor, team_name,
              commit_on_success, commit_allows_update, is_encrypted, is_extra_encrypted,
              password = 'pw'
         from connection_test_request order by connection_id"
}

blank() {
  sed -E 's/"token":"[^"]*"/"token":"T"/g; s/token: `[^`]*`/token: `T`/g; s/"created_at":"[^"]*"/"created_at":"C"/g'
}

ADMIN="$(login root rootpw)"
TEAM_A="$(login team_a_op apw)"
TEAM_B="$(login team_b_op bpw)"
VIEWER="$(login viewer_a vpw)"
OP_NONE="$(login op_none npw)"

calls() {
  local base="$1"
  probe "$base" admin "$ADMIN"
  probe "$base" team_a_op "$TEAM_A"
  probe "$base" team_b_op "$TEAM_B"
  probe "$base" viewer_a "$VIEWER"
  probe "$base" op_none "$OP_NONE"
}

: > "$TMP/fallback"
calls "$REF" > "$TMP/ref"
calls "$RUST" > "$TMP/rust"
diff "$TMP/ref" "$TMP/rust"
enqueued "$REF" | blank > "$TMP/ref-enqueued"
enqueued "$RUST" | blank > "$TMP/rust-enqueued"
diff "$TMP/ref-enqueued" "$TMP/rust-enqueued"
grep -q '^status=202' "$TMP/ref-enqueued"
if [ -s "$TMP/fallback" ]; then
  echo "the front door proxied connection tests to the original:" >&2
  cat "$TMP/fallback" >&2
  exit 1
fi
echo "connection-test: $(cat "$TMP/ref" "$TMP/ref-enqueued" | grep -c '^###') answers identical, 0 from the original"
