#!/usr/bin/env bash
# `/dags/{dag_id}/details`: Airflow 3.4.0 and the front door must render `default_args` and
# `dag_run_timeout` the same way, for every value type of the probe Dag.
#
# Starts its own containers and needs `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-dag-details
PG_PORT="${DAG_DETAILS_PG_PORT:-18950}"
REF_PORT="${DAG_DETAILS_REF_PORT:-18948}"
RUST_PORT="${DAG_DETAILS_RUST_PORT:-18949}"
TMP="$(mktemp -d)"
FRONT=""

cleanup() {
  [ -z "$FRONT" ] || { kill "$FRONT" && wait "$FRONT"; } 2>/dev/null || true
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
  docker logs --tail 20 "$NET-api" >&2 || true
  cat "$TMP/front.log" >&2 || true
  exit 1
}

docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

settings=(
  "AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
  "AIRFLOW__API_AUTH__JWT_SECRET=dag-details-harness-secret-dag-details-harness-secret-dag-details"
  "AIRFLOW__API__SECRET_KEY=dag-details-harness"
)
env_args=()
for entry in "${settings[@]}"; do env_args+=(-e "$entry"); done
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" "${env_args[@]}" \
  -v "$PWD/harness/api/fixtures/dag_details_probe.py:/opt/airflow/dags/dag_details_probe.py:ro" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.0}" -c \
  'airflow db migrate; airflow users create -u root -p rootpw -f a -l b -r Admin -e a@example.com
   airflow dags reserialize; exec airflow api-server --workers 1' >/dev/null
wait_for "http://localhost:$REF_PORT"
env "${settings[@]}" PORT="$RUST_PORT" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
  RUST_FALLBACK_LOG="$TMP/fallback" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
  target/debug/run-original-stack > "$TMP/front.log" 2>&1 &
FRONT=$!
wait_for "http://localhost:$RUST_PORT"

TOKEN="$(curl -sS -H 'Content-Type: application/json' -d '{"username":"root","password":"rootpw"}' \
  "http://localhost:$REF_PORT/auth/token" |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])')"
# `last_parsed` is the time the reference loaded the Dag, so it differs between its own answers.
probe() {
  for dag in dag_details_probe dag_details_plain; do
    echo "### $dag"
    curl -sS -f -H "Authorization: Bearer $TOKEN" "http://localhost:$1/api/v2/dags/$dag/details" |
      python3 -c 'import json, sys; d = json.load(sys.stdin); d.pop("last_parsed"); print(json.dumps(d, indent=1))'
  done
}
probe "$REF_PORT" > "$TMP/ref"
probe "$RUST_PORT" > "$TMP/rust"
diff "$TMP/ref" "$TMP/rust"
if grep /details "$TMP/fallback"; then
  echo "the details came from the original" >&2
  exit 1
fi
echo "dag details: $(grep -c '^###' "$TMP/ref") answers identical"
