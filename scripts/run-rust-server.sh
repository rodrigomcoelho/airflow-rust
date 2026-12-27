#!/usr/bin/env bash
# Runs the Rust api-server with the ambient configuration the reference container has.
# The binary only reads real Airflow variables; this script is the harness adapter.
#
# `.env` (gitignored, see `.env.example`) supplies FERNET_KEY and the JWT settings the compose
# passes to the containers.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -f .env ]; then set -a; . ./.env; set +a; fi

# Host Airflow config overrides must also reach the metadata snapshot child running in the
# reference container (the database DSN and Celery settings remain the container's own).
host_metadata_env=""
names=$(env | sed -n 's/^\(AIRFLOW__[A-Za-z0-9_]*\)=.*/\1/p' | sort)
while IFS= read -r name; do
  [ -n "$name" ] || continue
  case "$name" in
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN | AIRFLOW__CELERY__*) continue ;;
  esac
  eval "value=\${$name}"
  host_metadata_env="$host_metadata_env -e $(printf '%q' "$name")=$(printf '%q' "$value")"
done <<EOF
$names
EOF

export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
# The reference stack logs in with FAB; the config default is the Simple auth manager.
export AIRFLOW__CORE__AUTH_MANAGER="${AIRFLOW__CORE__AUTH_MANAGER:-airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager}"
export AIRFLOW__API_AUTH__JWT_SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
export AIRFLOW__API_AUTH__JWT_ISSUER="${AIRFLOW__API_AUTH__JWT_ISSUER:-airflow}"
export AIRFLOW__CORE__FERNET_KEY="${FERNET_KEY:-}"
export AIRFLOW__LOGGING__BASE_LOG_FOLDER="${AIRFLOW__LOGGING__BASE_LOG_FOLDER:-$PWD/logs}"
# The hybrid reads the host bind mount but answers the container path the reference prints.
export RUST_LOG_DISPLAY_FOLDER="${RUST_LOG_DISPLAY_FOLDER:-/opt/airflow/logs}"
# The host API/replay harnesses were recorded with the pre-A9 React default; the image defaults
# to rust. Callers can still set AIRFLOW__RUST_UI__MODE=rust to exercise the Rust UI.
export AIRFLOW__RUST_UI__MODE="${AIRFLOW__RUST_UI__MODE:-react}"
export RUST_API_CHILD="${RUST_API_CHILD:-$PWD/.venv/bin/python $PWD/scripts/extra_links_child.py}"
if [ -z "${RUST_API_BACKFILL_CHILD:-}" ]; then
  backfill_b64=$(base64 < scripts/backfill_timetable_child.py | tr -d '\n')
  export RUST_API_BACKFILL_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml exec -T airflow-apiserver python3 -c \"import base64;exec(base64.b64decode('$backfill_b64'))\""
fi
if [ -z "${RUST_API_METADATA_CHILD:-}" ]; then
  metadata_script=scripts/metadata_child.py
  case "${RUST_API_METADATA_REFERENCE:-}" in
    1 | true | TRUE | yes | YES | on | ON) metadata_script=scripts/metadata_reference_child.py ;;
  esac
  metadata_b64=$(base64 < "$metadata_script" | tr -d '\n')
  export RUST_API_METADATA_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml exec -T$host_metadata_env airflow-apiserver python3 -c \"import base64;exec(base64.b64decode('$metadata_b64'))\""
fi
if [ -z "${RUST_API_LISTENER_CHILD:-}" ]; then
  listener_b64=$(base64 < scripts/listener_child.py | tr -d '\n')
  export RUST_API_LISTENER_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml exec -T$host_metadata_env airflow-apiserver python3 -c \"import base64;exec(base64.b64decode('$listener_b64'))\""
fi
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
export AIRFLOW__CORE__FERNET_KEY="${AIRFLOW__CORE__FERNET_KEY:-${FERNET_KEY:-}}"
exec target/debug/run-original-stack "$@"
