#!/usr/bin/env bash
# A/B: Execution API connection and variable lookups against 3.4.1.
#
# Starts a private pair (its own postgres and 3.4.1 api-server on its own network/ports),
# seeds one team-scoped bundle/Dag/task instance, then probes the same requests on the reference
# Execution API and on the native one, with the same environment on both sides:
#   - a custom secrets backend (harness/execution/fixtures/fake_secrets.py),
#   - AIRFLOW_CONN_* / AIRFLOW_VAR_* global and team forms,
#   - metastore rows, global and team-scoped.
# Runs every variant twice: multi-team off and on. Fails on the first status/body/header diff.
#
# Needs a built target/debug/airflow-execution and Docker. Run through the stack lock.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET="${SX_NET:-airflow-sx-secrets}"
PG_PORT="${SX_PG_PORT:-18960}"
REF_PORT="${SX_REF_PORT:-18961}"
RUST_PORT="${SX_RUST_PORT:-18962}"
REF="http://localhost:$REF_PORT"
RUST="http://localhost:$RUST_PORT"
JWT_SECRET="sx-harness-jwt-secret-sx-harness-jwt-secret-sx-harness-jwt-secret"
FERNET_KEY="$(openssl rand -base64 32 | tr '+/' '-_')"
EXECUTION_BIN="${SX_BINARY:-./target/debug/airflow-execution}"
TMP="$(mktemp -d)"
RUST_PID=""
MULTI=""
FAILED=0
CHECKED=0

cleanup() {
  stop_rust
  docker rm -f "$NET-api" "$NET-pg" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

stop_rust() {
  if [ -n "$RUST_PID" ]; then
    kill "$RUST_PID" 2>/dev/null || true
    wait "$RUST_PID" 2>/dev/null || true
    RUST_PID=""
  fi
}

wait_http() {
  local url="$1" name="$2"
  for _ in $(seq 1 180); do
    curl -sf -o /dev/null -m 2 "$url" && return 0
    sleep 1
  done
  echo "$name did not become healthy" >&2
  return 1
}

psql_q() {
  docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c "$1"
}

seed() {
  local ti="$1" with_team="$2"
  psql_q "insert into dag_bundle(name, active) values ('sx_bundle', true) on conflict do nothing;"
  psql_q "insert into team(name) values ('team_a'), ('team_b') on conflict do nothing;"
  if [ "$with_team" = "1" ]; then
    psql_q "insert into dag_bundle_team(dag_bundle_name, team_name) values ('sx_bundle', 'team_a') on conflict do nothing;"
  fi
  psql_q "
    insert into dag(dag_id, is_paused, is_stale, bundle_name, timetable_type, partition_mapper_info,
                    max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits)
    values ('sx_dag', false, false, 'sx_bundle', 'CronDataIntervalTimetable', '{}', 16, 0, false)
    on conflict do nothing;
    insert into dag_run(dag_id, run_id, run_type, run_after)
    values ('sx_dag', 'sx_run', 'manual', now()) on conflict do nothing;
    insert into task_instance(id, task_id, dag_id, run_id, try_number, pool, pool_slots)
    values ('$ti', 'sx_task', 'sx_dag', 'sx_run', 1, 'default_pool', 1)
    on conflict do nothing;"
  # Metastore secrets: one global, one per team.
  psql_q "insert into connection(conn_id, conn_type, host, team_name, is_encrypted, is_extra_encrypted)
          values ('db_global', 'http', 'global.example', null, false, false) on conflict do nothing;"
  psql_q "insert into connection(conn_id, conn_type, host, team_name, is_encrypted, is_extra_encrypted)
          values ('db_team', 'http', 'team.example', 'team_a', false, false) on conflict do nothing;"
  psql_q "insert into variable(key, val, is_encrypted, team_name) values
            ('db_global_var', 'db-global', false, null),
            ('db_team_var', 'db-team', false, 'team_a'),
            ('db_other_var', 'db-other', false, 'team_b')
          on conflict (key) do nothing;"
}

mint() {
  local sub="$1" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"execution","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$JWT_SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

# The environment both sides must see. AIRFLOW_CONN_/VAR_ values are the same strings.
settings() {
  SETTINGS=(
    "AIRFLOW__CORE__MULTI_TEAM=$MULTI"
    "AIRFLOW__CORE__FERNET_KEY=$FERNET_KEY"
    "AIRFLOW__CORE__LOAD_EXAMPLES=False"
    "AIRFLOW__API_AUTH__JWT_SECRET=$JWT_SECRET"
    "AIRFLOW__API_AUTH__JWT_ISSUER=airflow"
    "AIRFLOW__SECRETS__BACKEND=fake_secrets.FakeBackend"
    "AIRFLOW_CONN_ENV_HTTP=http://user:pa%20ss@env.example:8080/env-schema?x=1&y=hello%20world"
    'AIRFLOW_CONN_ENV_JSON={"conn_type":"postgres","host":"json.example","port":"5432","extra":{"a":1}}'
    "AIRFLOW_CONN__TEAM_A___TEAM_ONLY_HTTP=http://team.example:9091/team-schema"
    "AIRFLOW_VAR_ENV_ONLY=env-value"
    "AIRFLOW_VAR_EMPTY_VAR="
    "AIRFLOW_VAR__TEAM_A___TEAM_ONLY=team-env-value"
  )
}

start_reference() {
  docker rm -f "$NET-api" >/dev/null 2>&1 || true
  local env_args=()
  for setting in "${SETTINGS[@]}"; do env_args+=(-e "$setting"); done
  docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" \
    -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
    -e "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager" \
    -e AIRFLOW__API__SECRET_KEY=sx-harness \
    -e PYTHONPATH=/opt/airflow/custom \
    -v "$PWD/harness/execution/fixtures:/opt/airflow/custom:ro" \
    "${env_args[@]}" \
    --entrypoint bash apache/airflow:3.4.1 -c \
    'airflow db migrate && exec airflow api-server --workers 1' >/dev/null
  wait_http "$REF/api/v2/version" "the 3.4.1 api-server" || {
    docker logs --tail 80 "$NET-api" >&2 || true
    exit 1
  }
}

start_rust() {
  stop_rust
  env "${SETTINGS[@]}" \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:$PG_PORT/airflow" \
    AIRFLOW_CONFIG="$TMP/airflow.cfg" AIRFLOW_HOME="$TMP" \
    EXECUTION_PORT="$RUST_PORT" \
    RUST_EXECUTION_SECRETS_CHILD="docker exec -i $NET-api python3.13" \
    RUST_EXECUTION_SECRETS_TIMEOUT="${SX_RUST_TIMEOUT:-30}" \
    "$EXECUTION_BIN" > "$TMP/rust.log" 2>&1 &
  RUST_PID=$!
  wait_http "$RUST/execution/health" "the native Execution API" || {
    tail -60 "$TMP/rust.log" >&2 || true
    exit 1
  }
}

# One request on both sides; compares status, body and the headers both routes set.
probe() {
  local method="$1" path="$2" token="$3"
  local side base
  for side in ref rust; do
    [ "$side" = ref ] && base="$REF" || base="$RUST"
    curl -sS -o "$TMP/$side.body" -D "$TMP/$side.headers" -w '%{http_code}' \
      -X "$method" -H "Authorization: Bearer $token" "$base$path" > "$TMP/$side.status" || true
  done
  CHECKED=$((CHECKED + 1))
  local want got
  want="$(cat "$TMP/ref.status")"
  got="$(cat "$TMP/rust.status")"
  if [ "$want" != "$got" ] || ! cmp -s "$TMP/ref.body" "$TMP/rust.body"; then
    printf 'DIFF %-6s %-40s 3.4.1=%s native=%s\n' "$method" "$path" "$want" "$got"
    printf '  3.4.1 body: %s\n' "$(cat "$TMP/ref.body")"
    printf '  native body: %s\n' "$(cat "$TMP/rust.body")"
    FAILED=$((FAILED + 1))
    return
  fi
  local ref_type rust_type
  ref_type="$(grep -i '^content-type:' "$TMP/ref.headers" | tr -d '\r' | head -1)"
  rust_type="$(grep -i '^content-type:' "$TMP/rust.headers" | tr -d '\r' | head -1)"
  if [ "$ref_type" != "$rust_type" ]; then
    printf 'DIFF %-6s %-40s header: 3.4.1=[%s] native=[%s]\n' "$method" "$path" "$ref_type" "$rust_type"
    FAILED=$((FAILED + 1))
    return
  fi
  printf 'ok   %-6s %-40s %s\n' "$method" "$path" "$want"
}

probe_all() {
  local token="$1" key
  for key in env_http env_json team_only_http db_global db_team backend_conn backend_broken backend_denied missing_conn; do
    probe GET "/execution/connections/$key" "$token"
  done
  for key in env_only empty_var team_only db_global_var db_team_var db_other_var backend_var backend_broken backend_denied missing_var; do
    probe GET "/execution/variables/$key" "$token"
  done
  probe GET /execution/variables/keys "$token"
  probe GET '/execution/variables/keys?prefix=db_' "$token"
  probe GET '/execution/variables/keys?limit=2&offset=1' "$token"
}

write_probes() {
  local token="$1" ref_read rust_read ref_row rust_row
  # Each side writes its own key; then each side reads the other's write.
  curl -sS -o /dev/null -X PUT -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
    -d '{"val":"same","description":"d"}' "$REF/execution/variables/write_ref"
  curl -sS -o /dev/null -X PUT -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
    -d '{"val":"same","description":"d"}' "$RUST/execution/variables/write_rust"
  ref_read="$(curl -sS -H "Authorization: Bearer $token" "$REF/execution/variables/write_rust")"
  rust_read="$(curl -sS -H "Authorization: Bearer $token" "$RUST/execution/variables/write_ref")"
  expect_eq "$ref_read" '{"key":"write_rust","value":"same"}' "the reference reads a native write"
  expect_eq "$rust_read" '{"key":"write_ref","value":"same"}' "native reads a reference write"
  ref_row="$(psql_q "select team_name || '|' || is_encrypted from variable where key = 'write_ref'")"
  rust_row="$(psql_q "select team_name || '|' || is_encrypted from variable where key = 'write_rust'")"
  expect_eq "$rust_row" "$ref_row" "both writes store the same team scope and encryption flag"
  # A native delete is a 404 for the reference afterwards.
  curl -sS -o /dev/null -X DELETE -H "Authorization: Bearer $token" "$RUST/execution/variables/write_rust"
  expect_eq \
    "$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $token" "$REF/execution/variables/write_rust")" \
    "404" "the reference sees a native delete"
}

expect_eq() {
  CHECKED=$((CHECKED + 1))
  if [ "$1" != "$2" ]; then
    echo "DIFF: $3: expected [$2], got [$1]" >&2
    FAILED=$((FAILED + 1))
  else
    echo "ok   $3"
  fi
}

status_of() {
  local method="$1" path="$2" token="$3"
  curl -sS -o "$TMP/probe.body" -w '%{http_code}' -X "$method" \
    -H "Authorization: Bearer $token" "$RUST$path"
}

# Native-only checks the reference cannot be compared with: it has no child process, no timeout
# and no request concurrency bound to observe. The A/B probes above already prove the printing
# backend does not corrupt the protocol.
native_robustness() {
  local token="$1"
  echo "--- native robustness"
  local i pids=() bad elapsed_ms start end
  start=$(python3 -c 'import time; print(time.time_ns())')
  for i in $(seq 1 200); do
    ( curl -sS -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $token" \
        "$RUST/execution/variables/quick_var" > "$TMP/concurrent.$i" ) &
    pids+=($!)
  done
  wait "${pids[@]}"
  end=$(python3 -c 'import time; print(time.time_ns())')
  bad=$(cat "$TMP"/concurrent.* | grep -vc '^200$' || true)
  elapsed_ms=$(( (end - start) / 1000000 ))
  expect_eq "$bad" "0" "200 concurrent lookups all answered"
  if [ "$elapsed_ms" -ge 15000 ]; then
    echo "DIFF: 200 concurrent lookups took ${elapsed_ms}ms (serial would be ~40000ms)" >&2
    FAILED=$((FAILED + 1))
  else
    printf 'ok   200 concurrent lookups in %sms\n' "$elapsed_ms"
  fi
  printf 'ok   child pid/rss: %s kB\n' "$(curl -sS -H "Authorization: Bearer $token" "$RUST/execution/variables/rss_var")"

  # A wedged backend call is a 500, never a silent 404; after three in a row the next lookup
  # works on a fresh child.
  stop_rust
  SX_RUST_TIMEOUT=1 start_rust
  local attempt
  for attempt in 1 2 3; do
    expect_eq "$(status_of GET /execution/variables/slow_var "$token")" "500" \
      "a slow backend call times out as 500 ($attempt)"
  done
  expect_eq "$(status_of GET /execution/connections/backend_conn "$token")" "200" \
    "the next lookup works after the timeouts"

  # A backend that kills the child: 500, and the server keeps serving.
  expect_eq "$(status_of GET /execution/variables/exit_var "$token")" "500" \
    "a backend that exits the child is a 500"
  expect_eq "$(status_of GET /execution/connections/backend_conn "$token")" "200" \
    "the next lookup works after the child died"
  stop_rust
  SX_RUST_TIMEOUT=30 start_rust
}

variant() {
  local multi="$1"
  MULTI="$multi"
  echo "### multi_team=$MULTI"
  settings
  # Fresh database per variant.
  docker rm -f "$NET-pg" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  docker network create "$NET" >/dev/null
  docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
    -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
  until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done
  start_reference
  local ti
  ti="$(uuidgen | tr 'A-Z' 'a-z')"
  seed "$ti" "$([ "$MULTI" = True ] && echo 1 || echo 0)"
  start_rust
  local token
  token="$(mint "$ti")"
  probe_all "$token"
  write_probes "$token"
  if [ "$MULTI" = True ]; then
    native_robustness "$token"
  fi
  stop_rust
  docker rm -f "$NET-api" >/dev/null 2>&1 || true
}

for variant_flag in ${SX_VARIANTS:-False True}; do
  variant "$variant_flag"
done

echo "### $CHECKED comparisons, $FAILED differences"
[ "$FAILED" = 0 ] && echo "SECRET SOURCES MATCH"
exit "$FAILED"
