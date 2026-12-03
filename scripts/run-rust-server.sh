#!/usr/bin/env bash
# Runs the Rust api-server with the ambient configuration the reference container has.
# The binary only reads real Airflow variables; this script is the harness adapter.
#
# `.env` (gitignored, see `.env.example`) supplies FERNET_KEY and the JWT settings the compose
# passes to the containers.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -f .env ]; then set -a; . ./.env; set +a; fi

export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
export AIRFLOW__API_AUTH__JWT_SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
export AIRFLOW__API_AUTH__JWT_ISSUER="${AIRFLOW__API_AUTH__JWT_ISSUER:-airflow}"
export AIRFLOW__CORE__FERNET_KEY="${FERNET_KEY:-}"
export AIRFLOW__LOGGING__BASE_LOG_FOLDER="${AIRFLOW__LOGGING__BASE_LOG_FOLDER:-$PWD/logs}"
# The hybrid reads the host bind mount but answers the container path the reference prints.
export RUST_LOG_DISPLAY_FOLDER="${RUST_LOG_DISPLAY_FOLDER:-/opt/airflow/logs}"
export RUST_API_CHILD="${RUST_API_CHILD:-$PWD/.venv/bin/python $PWD/scripts/extra_links_child.py}"
if [ -z "${RUST_API_METADATA_CHILD:-}" ]; then
  metadata_b64=$(base64 < scripts/metadata_child.py | tr -d '\n')
  export RUST_API_METADATA_CHILD="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml exec -T airflow-apiserver python3 -c \"import base64;exec(base64.b64decode('$metadata_b64'))\""
fi
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
exec rust/app/target/debug/run-original-stack
