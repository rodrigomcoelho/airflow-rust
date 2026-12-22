#!/usr/bin/env bash
# A custom auth manager: the original 3.4.1 api-server runs SimpleAuthManager's subclass that
# denies one Dag, and the Rust front door must answer the same statuses for reads, writes and the
# UI. Before the single gate, native routes authorized with the FAB/Simple rules instead of the
# custom manager's (e.g. the denied Dag was listed, an allowed Dag was refused).
#
# Needs `cargo build -p airflow-api-server` and Docker. Starts its own containers.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET="${CUSTOM_AUTH_NET:-airflow-custom-auth}"
PG_PORT="${CUSTOM_AUTH_PG_PORT:-18950}"
REF_PORT="${CUSTOM_AUTH_REF_PORT:-18951}"
RUST_PORT="${CUSTOM_AUTH_RUST_PORT:-18952}"
REF="http://localhost:$REF_PORT"
RUST="http://localhost:$RUST_PORT"
MANAGER=custom_auth_manager.DenyOneDagAuthManager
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
    curl -sf -o /dev/null -m 2 "$1/api/v2/version" && return
    sleep 1
  done
  echo "$1 did not become healthy" >&2
  docker logs --tail 30 "$NET-api" >&2 || true
  [ ! -f "$TMP/front.log" ] || cat "$TMP/front.log" >&2
  exit 1
}

JSON='Content-Type: application/json'
PASSWORDS='{"root":"rootpw","viewer":"viewerpw"}'
SETTINGS=(
  "AIRFLOW__CORE__AUTH_MANAGER=$MANAGER"
  "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=root:admin,viewer:viewer"
  "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/tmp/passwords.json"
  "AIRFLOW__API__SECRET_KEY=custom-auth-harness"
  "AIRFLOW__API_AUTH__JWT_SECRET=custom-auth-harness-secret-custom-auth-harness-secret-custom-auth"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
)
ENV_ARGS=()
for setting in "${SETTINGS[@]}"; do ENV_ARGS+=(-e "$setting"); done

start_front() {
  stop_front
  env "${SETTINGS[@]}" PORT="$RUST_PORT" \
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
    RUST_FALLBACK_LOG="$TMP/fallback" \
    RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
    target/debug/run-original-stack > "$TMP/front.log" 2>&1 &
  FRONT=$!
  wait_for "$RUST"
}

login() {
  curl -sS -H "$JSON" -d '{"username":"root","password":"rootpw"}' "$REF/auth/token" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])'
}

# probe <method> <path> [body]: the same request on 3.4.1 and on the front door, status only.
FAILED=0
CHECKED=0
probe() {
  local method="$1" path="$2" body="${3:-}"
  local args=(-sS -o /dev/null -w '%{http_code}' -X "$method")
  [ -n "$body" ] && args+=(-H "$JSON" -d "$body")
  local want got
  want="$(curl "${args[@]}" -H "Authorization: Bearer $TOKEN" "$REF$path")"
  got="$(curl "${args[@]}" -H "Authorization: Bearer $TOKEN" "$RUST$path")"
  CHECKED=$((CHECKED + 1))
  if [ "$want" != "$got" ]; then
    printf 'DIFF %-6s %-90s 3.4.1=%s front=%s\n' "$method" "$path" "$want" "$got"
    FAILED=$((FAILED + 1))
  else
    printf 'ok   %-6s %-90s %s\n' "$method" "$path" "$want"
  fi
}

echo "### starting the 3.4.1 api-server with $MANAGER"
docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

echo "$PASSWORDS" > "$TMP/passwords.json"
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" \
  -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e PYTHONPATH=/opt/airflow/custom \
  -e "PASSWORDS=$PASSWORDS" \
  -v "$PWD/harness/api/fixtures:/opt/airflow/custom:ro" \
  -v "$PWD/harness/ui-parity/fixtures/dags:/opt/airflow/dags:ro" \
  "${ENV_ARGS[@]}" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate && exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"

docker exec "$NET-api" airflow dags reserialize >/dev/null
TOKEN="$(login)"
# One run for the idempotent Dag-run write probes (both sides share this database).
curl -sS -o /dev/null -X POST -H "$JSON" -H "Authorization: Bearer $TOKEN" \
  -d '{"dag_run_id":"custom-auth-probe","logical_date":null}' \
  "$REF/api/v2/dags/ui_parity_failed/dagRuns" || true

echo "### starting the front door"
start_front
grep -q "serving the original React UI" "$TMP/front.log" ||
  { echo "the front door did not log the React UI fallback" >&2; cat "$TMP/front.log" >&2; exit 1; }

# Reads: both Dags (one denied), generic resources (the custom manager is an admin) and lists.
for path in \
  /api/v2/dags \
  /api/v2/dags/ui_parity_healthy \
  /api/v2/dags/ui_parity_failed \
  /api/v2/dags/ui_parity_healthy/dagVersions \
  /api/v2/dags/ui_parity_healthy/dagVersions/diff \
  /api/v2/dags/ui_parity_failed/dagRuns \
  /api/v2/dags/~/dagRuns \
  /api/v2/dags/ui_parity_healthy/details \
  /api/v2/dags/ui_parity_failed/tasks \
  /api/v2/dagStats \
  /api/v2/importErrors \
  /api/v2/eventLogs \
  /api/v2/pools \
  /api/v2/variables \
  "/api/v2/backfills?dag_id=ui_parity_failed"; do
  probe GET "$path"
done

# Writes: idempotent Dag/run edits and a dry-run backfill, plus one denied Dag write.
probe PATCH /api/v2/dags/ui_parity_failed '{"is_paused":true}'
probe PATCH /api/v2/dags/ui_parity_failed '{"is_paused":false}'
probe PATCH /api/v2/dags/ui_parity_healthy '{"is_paused":false}'
probe PATCH /api/v2/dags/ui_parity_failed/dagRuns/custom-auth-probe '{"note":"custom-auth"}'
probe POST /api/v2/backfills/dry_run \
  '{"dag_id":"ui_parity_failed","from_date":"2026-01-01T00:00:00Z","to_date":"2026-01-02T00:00:00Z"}'
probe POST /api/v2/dags/ui_parity_failed/dagRuns/custom-auth-probe/clear \
  '{"dry_run":true,"only_failed":false}'
# Undo the state the probes set, and anything a native write may have done before the gate.
curl -sS -o /dev/null -X PATCH -H "$JSON" -H "Authorization: Bearer $TOKEN" \
  -d '{"is_paused":true}' "$REF/api/v2/dags/ui_parity_healthy"
curl -sS -o /dev/null -X PATCH -H "$JSON" -H "Authorization: Bearer $TOKEN" \
  -d '{"is_paused":false}' "$REF/api/v2/dags/ui_parity_failed"
curl -sS -o /dev/null -X DELETE -H "Authorization: Bearer $TOKEN" \
  "$REF/api/v2/dags/ui_parity_failed/dagRuns/custom-auth-probe"

# UI: the React shell and its BFF must answer as 3.4.1; the Rust server functions must be gone.
for path in /ui /ui/dags /ui/config /dags/ui_parity_healthy /ui/api/dags /ui/api/config /ui/api/backfills; do
  probe GET "$path"
done
probe POST /ui/api/auth/token '{"token_type":"api"}'

echo "### $((CHECKED - FAILED)) of $CHECKED statuses match 3.4.1"
[ "$FAILED" = 0 ]
