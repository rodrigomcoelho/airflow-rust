#!/usr/bin/env bash
# Runs the native triggerer with the reference stack's ambient configuration.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -f .env ]; then set -a; . ./.env; set +a; fi

export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
export AIRFLOW__CORE__FERNET_KEY="${AIRFLOW__CORE__FERNET_KEY:-${FERNET_KEY:-}}"
export AIRFLOW__API__SECRET_KEY="${AIRFLOW__API__SECRET_KEY:-DjJPjwBb0OEOO4ueMJD6cg==}"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
export RUST_TRIGGERER_PYTHON="${RUST_TRIGGERER_PYTHON:-${RUST_WORKER_PYTHON:-$PWD/.venv/bin/python}}"
exec target/debug/airflow-triggerer "$@"
