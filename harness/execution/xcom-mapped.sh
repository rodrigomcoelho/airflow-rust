#!/usr/bin/env bash
# A/B: XCom reads of a mapped task against 3.4.1.
#
# A private pair (own postgres, own 3.4.1 api-server) parses one DAG with a mapped task, then the
# harness seeds its top-level expansion region, three mapped attempts (one pushing JSON null, one
# SQL NULL for another key), an archived attempt and an archived older run. The native Execution
# API runs on the host against the same database and both sides answer the same requests:
# map_index, offset (positive and negative), /item, slice, HEAD length, prior dates and the
# archived-attempt status by API version.
#
# Needs a built target/debug/airflow-execution and Docker. Run through the private-container lock.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET="${SX_NET:-airflow-sx-xcom}"
PG_PORT="${SX_PG_PORT:-18970}"
REF_PORT="${SX_REF_PORT:-18971}"
RUST_PORT="${SX_RUST_PORT:-18972}"
REF="http://localhost:$REF_PORT"
RUST="http://localhost:$RUST_PORT"
JWT_SECRET="sx-harness-jwt-secret-sx-harness-jwt-secret-sx-harness-jwt-secret"
FERNET_KEY="$(openssl rand -base64 32 | tr '+/' '-_')"
EXECUTION_BIN="${SX_BINARY:-./target/debug/airflow-execution}"
TMP="$(mktemp -d)"
RUST_PID=""
FAILED=0
CHECKED=0

cleanup() {
  [ -z "$RUST_PID" ] || kill "$RUST_PID" 2>/dev/null || true
  docker rm -f "$NET-api" "$NET-pg" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  [ "${SX_KEEP:-}" = 1 ] && echo "kept $TMP" || rm -rf "$TMP"
}
trap cleanup EXIT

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

# probe <method> <path> <token> [extra header]
probe() {
  local method="$1" path="$2" token="$3" extra="${4:-}"
  local side base args
  for side in ref rust; do
    [ "$side" = ref ] && base="$REF" || base="$RUST"
    args=(-sS -o "$TMP/$side.body" -D "$TMP/$side.headers" -w '%{http_code}'
          -H "Authorization: Bearer $token")
    # `-I` is a real HEAD (curl knows there is no body); `-X HEAD` waits for one.
    if [ "$method" = HEAD ]; then args+=(-I); else args+=(-X "$method"); fi
    [ -n "$extra" ] && args+=(-H "$extra")
    curl "${args[@]}" "$base$path" > "$TMP/$side.status" || true
  done
  CHECKED=$((CHECKED + 1))
  local want got
  want="$(cat "$TMP/ref.status")"
  got="$(cat "$TMP/rust.status")"
  if [ "$want" != "$got" ] ||
     { [ "$method" != HEAD ] && ! cmp -s "$TMP/ref.body" "$TMP/rust.body"; }; then
    printf 'DIFF %-6s %-60s 3.4.1=%s native=%s\n' "$method" "$path" "$want" "$got"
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
    printf 'DIFF %-6s %-60s headers: 3.4.1=[%s|%s] native=[%s|%s]\n' \
      "$method" "$path" "$ref_type" "$ref_range" "$rust_type" "$rust_range"
    FAILED=$((FAILED + 1))
    return
  fi
  printf 'ok   %-6s %-60s %s %s\n' "$method" "$path" "$want" "${ref_range:-}"
}

docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" \
  -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e AIRFLOW__API__SECRET_KEY=sx-harness \
  -e "AIRFLOW__CORE__FERNET_KEY=$FERNET_KEY" \
  -e "AIRFLOW__API_AUTH__JWT_SECRET=$JWT_SECRET" \
  -e AIRFLOW__API_AUTH__JWT_ISSUER=airflow \
  -v "$PWD/harness/execution/fixtures/mapped-probe-dags:/opt/airflow/dags:ro" \
  --entrypoint bash apache/airflow:3.4.1 -c \
  'airflow db migrate && exec airflow api-server --workers 1' >/dev/null
wait_http "$REF/api/v2/version" "the 3.4.1 api-server" || {
  docker logs --tail 60 "$NET-api" >&2 || true
  exit 1
}
docker exec "$NET-api" airflow dags reserialize >/dev/null
VERSION="$(psql_q "select id from dag_version where dag_id = 'mapped_probe' order by version_number desc limit 1")"
[ -n "$VERSION" ] || { echo "the probe Dag was not parsed" >&2; exit 1; }

psql_q "
  insert into dag_run(dag_id, run_id, run_type, run_after, logical_date, created_dag_version_id,
                      data_interval_start, data_interval_end)
  values ('mapped_probe', 'new', 'manual', '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z', '$VERSION',
          '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z'),
         ('mapped_probe', 'old', 'manual', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '$VERSION',
          '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
  insert into dynamic_region(id, dag_id, run_id, node_id, family_root_id, path, created_at)
  values ('11111111-1111-4111-8111-111111111111', 'mapped_probe', 'new', 'mapped',
          '11111111-1111-4111-8111-111111111111', '\\x', now()),
         ('22222222-2222-4222-8222-222222222222', 'mapped_probe', 'old', 'mapped',
          '22222222-2222-4222-8222-222222222222', '\\x', now());
  insert into task_instance(id, task_id, dag_id, run_id, region_index, region_id, state, try_number,
                            max_tries, working_set, pool, pool_slots, dag_version_id)
  values ('aaaaaaaa-0000-4000-8000-000000000000', 'mapped', 'mapped_probe', 'new', 0,
          '11111111-1111-4111-8111-111111111111', 'success', 1, 0, true, 'default_pool', 1, '$VERSION'),
         ('aaaaaaaa-0000-4000-8000-000000000001', 'mapped', 'mapped_probe', 'new', 1,
          '11111111-1111-4111-8111-111111111111', 'success', 1, 0, true, 'default_pool', 1, '$VERSION'),
         ('aaaaaaaa-0000-4000-8000-000000000002', 'mapped', 'mapped_probe', 'new', 2,
          '11111111-1111-4111-8111-111111111111', 'success', 1, 0, true, 'default_pool', 1, '$VERSION'),
         ('aaaaaaaa-0000-4000-8000-000000000009', 'mapped', 'mapped_probe', 'new', 9,
          '11111111-1111-4111-8111-111111111111', 'success', 2, 0, null, 'default_pool', 1, '$VERSION'),
         ('aaaaaaaa-0000-4000-8000-000000000008', 'mapped', 'mapped_probe', 'old', 0,
          '22222222-2222-4222-8222-222222222222', 'success', 1, 0, null, 'default_pool', 1, '$VERSION');
  insert into xcom_v2(id, task_instance_id, key, value, \"timestamp\", dag_result) values
    (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000000', 'return_value', '1'::jsonb, now(), false),
    (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000001', 'return_value', 'null'::jsonb, now(), false),
    (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000002', 'return_value', '3'::jsonb, now(), false),
    (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000000', 'sqlnull', '1'::jsonb, now(), false),
    (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000001', 'sqlnull', null, now(), false),
    (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000002', 'sqlnull', '3'::jsonb, now(), false),
    (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000008', 'oldkey', '99'::jsonb, now(), false),
    (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000009', 'return_value', '9'::jsonb, now(), false);
" >/dev/null

env "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@localhost:$PG_PORT/airflow" \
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

TOKEN="$(mint aaaaaaaa-0000-4000-8000-000000000000)"
ARCHIVED="$(mint aaaaaaaa-0000-4000-8000-000000000009)"
BASE=/execution/xcoms/mapped_probe/new/mapped

probe GET "$BASE/return_value?map_index=0" "$TOKEN"
probe GET "$BASE/return_value?map_index=1" "$TOKEN"
probe GET "$BASE/return_value?map_index=2" "$TOKEN"
probe GET "$BASE/return_value?offset=0" "$TOKEN"
probe GET "$BASE/return_value?offset=1" "$TOKEN"
probe GET "$BASE/return_value?offset=2" "$TOKEN"
probe GET "$BASE/return_value?offset=-1" "$TOKEN"
probe GET "$BASE/return_value?offset=9" "$TOKEN"
probe GET "$BASE/sqlnull?offset=1" "$TOKEN"
probe GET "$BASE/sqlnull/item/1" "$TOKEN"
probe GET "$BASE/return_value/item/1" "$TOKEN"
probe GET "$BASE/return_value/slice?start=0&stop=3" "$TOKEN"
probe GET "$BASE/return_value/slice?step=-1" "$TOKEN"
probe GET "$BASE/return_value/slice?step=0" "$TOKEN"
probe HEAD "$BASE/return_value" "$TOKEN"
probe HEAD "$BASE/return_value?map_index=-1" "$TOKEN"
probe GET "$BASE/return_value?previous_iteration=true" "$TOKEN"
probe GET "$BASE/oldkey?include_prior_dates=true" "$TOKEN"
probe GET "$BASE/return_value/slice?include_prior_dates=true" "$TOKEN"
# Archived attempt: 410 on the current API version, 404 before it.
probe GET "$BASE/return_value?map_index=9" "$ARCHIVED"
probe GET "$BASE/return_value?map_index=9" "$ARCHIVED" "Airflow-API-Version: 2026-06-30"
probe GET "$BASE/return_value?offset=0" "$ARCHIVED"

echo "### $CHECKED comparisons, $FAILED differences"
[ "$FAILED" = 0 ] && echo "MAPPED XCOM MATCHES"
exit "$FAILED"
