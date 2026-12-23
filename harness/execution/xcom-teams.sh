#!/usr/bin/env bash
# A/B: multi-team XCom access on the Execution API against 3.4.1.
#
# A private pair (own postgres, own 3.4.1 api-server) seeds two teams, a bundle for each plus a
# teamless bundle, one Dag/run/task instance and XCom per bundle, and a requester in team A, a
# callback of team A and a teamless one. The native Execution API runs on the host against the
# same database; both sides answer the same GET, HEAD, slice, item, POST and DELETE requests for a
# same-team, another-team and a teamless Dag, with [core] multi_team off and on.
#
# Needs a built target/debug/airflow-execution and Docker. Run through the private-container lock.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET="${SX_NET:-airflow-sx-xcom-teams}"
PG_PORT="${SX_PG_PORT:-18980}"
REF_PORT="${SX_REF_PORT:-18981}"
RUST_PORT="${SX_RUST_PORT:-18982}"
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
  docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c "$1" < /dev/null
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

# probe <method> <path> <token> [json body]
probe() {
  local method="$1" path="$2" token="$3" data="${4:-}"
  local side base args
  for side in ref rust; do
    [ "$side" = ref ] && base="$REF" || base="$RUST"
    args=(-sS -o "$TMP/$side.body" -D "$TMP/$side.headers" -w '%{http_code}'
          -H "Authorization: Bearer $token")
    # `-I` is a real HEAD (curl knows there is no body); `-X HEAD` waits for one.
    if [ "$method" = HEAD ]; then args+=(-I); else args+=(-X "$method"); fi
    if [ -n "$data" ]; then args+=(-H 'Content-Type: application/json' -d "$data"); fi
    curl "${args[@]}" "$base$path" > "$TMP/$side.status" || true
  done
  CHECKED=$((CHECKED + 1))
  local want got
  want="$(cat "$TMP/ref.status")"
  got="$(cat "$TMP/rust.status")"
  if [ "$want" != "$got" ] ||
     { [ "$method" != HEAD ] && ! cmp -s "$TMP/ref.body" "$TMP/rust.body"; }; then
    printf 'DIFF %-6s %-58s 3.4.1=%s native=%s\n' "$method" "$path" "$want" "$got"
    printf '  3.4.1 body: %s\n' "$(cat "$TMP/ref.body")"
    printf '  native body: %s\n' "$(cat "$TMP/rust.body")"
    FAILED=$((FAILED + 1))
    return
  fi
  local ref_type rust_type ref_range rust_range
  ref_type="$(grep -i '^content-type:' "$TMP/ref.headers" | tr -d '\r' | head -1 || true)"
  rust_type="$(grep -i '^content-type:' "$TMP/rust.headers" | tr -d '\r' | head -1 || true)"
  ref_range="$(grep -i '^content-range:' "$TMP/ref.headers" | tr -d '\r' | head -1 || true)"
  rust_range="$(grep -i '^content-range:' "$TMP/rust.headers" | tr -d '\r' | head -1 || true)"
  if [ "$ref_type" != "$rust_type" ] || [ "$ref_range" != "$rust_range" ]; then
    printf 'DIFF %-6s %-58s headers: 3.4.1=[%s|%s] native=[%s|%s]\n' \
      "$method" "$path" "$ref_type" "$ref_range" "$rust_type" "$rust_range"
    FAILED=$((FAILED + 1))
    return
  fi
  printf 'ok   %-6s %-58s %s %s\n' "$method" "$path" "$want" "${ref_range:-}"
}

REQ_SAME=aaaaaaaa-0000-4000-8000-000000000001
REQ_NONE=aaaaaaaa-0000-4000-8000-000000000005
CB_SAME=aaaaaaaa-0000-4000-8000-000000000006
PROD_OTHER=aaaaaaaa-0000-4000-8000-000000000003
PROD_GLOBAL=aaaaaaaa-0000-4000-8000-000000000004

seed() {
  psql_q "
    insert into team(name) values ('team_a'), ('team_b') on conflict do nothing;
    insert into dag_bundle(name, active) values ('sx_same', true), ('sx_other', true), ('sx_global', true)
      on conflict do nothing;
    insert into dag_bundle_team(dag_bundle_name, team_name) values
      ('sx_same', 'team_a'), ('sx_other', 'team_b') on conflict do nothing;
    insert into dag(dag_id, is_paused, is_stale, bundle_name, timetable_type, partition_mapper_info,
                    max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits)
    values ('same_dag', false, false, 'sx_same', 'CronDataIntervalTimetable', '{}', 16, 0, false),
           ('other_dag', false, false, 'sx_other', 'CronDataIntervalTimetable', '{}', 16, 0, false),
           ('global_dag', false, false, 'sx_global', 'CronDataIntervalTimetable', '{}', 16, 0, false)
      on conflict do nothing;
    insert into dag_run(dag_id, run_id, run_type, run_after) values
      ('same_dag', 'r1', 'manual', now()), ('other_dag', 'r1', 'manual', now()),
      ('global_dag', 'r1', 'manual', now()) on conflict do nothing;
    insert into task_instance(id, task_id, dag_id, run_id, try_number, pool, pool_slots, working_set) values
      ('$REQ_SAME', 'requester', 'same_dag', 'r1', 1, 'default_pool', 1, true),
      ('$PROD_OTHER', 'producer', 'other_dag', 'r1', 1, 'default_pool', 1, true),
      ('$PROD_GLOBAL', 'producer', 'global_dag', 'r1', 1, 'default_pool', 1, true),
      ('$REQ_NONE', 'requester', 'global_dag', 'r1', 1, 'default_pool', 1, true)
      on conflict do nothing;
    insert into callback(id, type, fetch_method, data, bundle_name, priority_weight, created_at) values
      ('$CB_SAME', 'triggerer', 'api', '{}'::jsonb, 'sx_same', 1, now()) on conflict do nothing;
  " >/dev/null
  reset_xcoms
}

# The XCom rows every requester block starts from: one value for each target task.
reset_xcoms() {
  psql_q "
    delete from xcom_v2 where key = 'k';
    insert into xcom_v2(id, task_instance_id, key, value, \"timestamp\", dag_result) values
      (gen_random_uuid(), '$REQ_SAME', 'k', '\"v\"'::jsonb, now(), false),
      (gen_random_uuid(), '$REQ_NONE', 'k', '\"v\"'::jsonb, now(), false),
      (gen_random_uuid(), '$PROD_OTHER', 'k', '\"v\"'::jsonb, now(), false),
      (gen_random_uuid(), '$PROD_GLOBAL', 'k', '\"v\"'::jsonb, now(), false);
  " >/dev/null
}

start_reference() {
  docker rm -f "$NET-api" >/dev/null 2>&1 || true
  docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" \
    -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
    -e "AIRFLOW__CORE__MULTI_TEAM=$MULTI" \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
    -e AIRFLOW__API__SECRET_KEY=sx-harness \
    -e "AIRFLOW__CORE__FERNET_KEY=$FERNET_KEY" \
    -e "AIRFLOW__API_AUTH__JWT_SECRET=$JWT_SECRET" \
    -e AIRFLOW__API_AUTH__JWT_ISSUER=airflow \
    -e AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager \
    -e PYTHONDONTWRITEBYTECODE=1 \
    --entrypoint bash apache/airflow:3.4.1 -c \
    'airflow db migrate && exec airflow api-server --workers 1' >/dev/null
  wait_http "$REF/api/v2/version" "the 3.4.1 api-server" || {
    docker logs --tail 60 "$NET-api" >&2 || true
    exit 1
  }
}

start_rust() {
  stop_rust
  env "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@localhost:$PG_PORT/airflow" \
    "AIRFLOW__CORE__MULTI_TEAM=$MULTI" \
    "AIRFLOW__CORE__FERNET_KEY=$FERNET_KEY" \
    "AIRFLOW__API_AUTH__JWT_SECRET=$JWT_SECRET" \
    AIRFLOW__API_AUTH__JWT_ISSUER=airflow \
    AIRFLOW_CONFIG="$TMP/airflow.cfg" AIRFLOW_HOME="$TMP" EXECUTION_PORT="$RUST_PORT" \
    "$EXECUTION_BIN" > "$TMP/rust.log" 2>&1 &
  RUST_PID=$!
  wait_http "$RUST/execution/health" "the native Execution API" || {
    tail -40 "$TMP/rust.log" >&2 || true
    exit 1
  }
}

# The six XCom routes for one Dag/task, as the requester token.
routes() {
  local token="$1" dag="$2" run="$3" task="$4"
  local base="/execution/xcoms/$dag/$run/$task"
  probe GET "$base/k" "$token"
  probe HEAD "$base/k" "$token"
  probe GET "$base/k/slice?start=0&stop=1" "$token"
  probe GET "$base/k/item/0" "$token"
  probe POST "$base/k" "$token" '"written"'
  probe DELETE "$base/k" "$token"
}

variant() {
  local multi="$1"
  MULTI="$multi"
  echo "### multi_team=$MULTI"
  docker rm -f "$NET-api" "$NET-pg" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  docker network create "$NET" >/dev/null
  docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
    -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
  until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done
  start_reference
  seed
  start_rust
  local token none callback
  token="$(mint "$REQ_SAME")"
  none="$(mint "$REQ_NONE")"
  callback="$(mint "$CB_SAME")"
  echo "--- requester in team A"
  reset_xcoms
  routes "$token" same_dag r1 requester
  routes "$token" other_dag r1 producer
  routes "$token" global_dag r1 producer
  echo "--- callback requester in team A"
  reset_xcoms
  routes "$callback" same_dag r1 requester
  routes "$callback" other_dag r1 producer
  routes "$callback" global_dag r1 producer
  echo "--- teamless requester"
  reset_xcoms
  routes "$none" global_dag r1 requester
  stop_rust
}

for variant_flag in ${SX_VARIANTS:-False True}; do
  variant "$variant_flag"
done

echo "### $CHECKED comparisons, $FAILED differences"
[ "$FAILED" = 0 ] && echo "XCOM TEAM ACCESS MATCHES"
exit "$FAILED"
