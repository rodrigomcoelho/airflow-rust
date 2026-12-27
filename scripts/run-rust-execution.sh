#!/usr/bin/env bash
# Runs the native Execution API with the reference stack's ambient configuration.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -f .env ]; then set -a; . ./.env; set +a; fi

export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
export AIRFLOW__CORE__FERNET_KEY="${AIRFLOW__CORE__FERNET_KEY:-${FERNET_KEY:-}}"
export AIRFLOW__API_AUTH__JWT_SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
export AIRFLOW__API_AUTH__JWT_ISSUER="${AIRFLOW__API_AUTH__JWT_ISSUER:-airflow}"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
export EXECUTION_PORT="${EXECUTION_PORT:-18093}"
if [ -z "${RUST_API_BACKFILL_CHILD:-}" ]; then
  backfill_b64=$(base64 < scripts/backfill_timetable_child.py | tr -d '\n')
  export RUST_API_BACKFILL_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml exec -T airflow-apiserver python3 -c \"import base64;exec(base64.b64decode('$backfill_b64'))\""
fi
exec target/debug/airflow-execution
