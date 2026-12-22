#!/usr/bin/env bash
# Runs the original CLI inside the reference stack with the same binary and environment the
# compose uses. Arguments are appended by the recorder.
set -euo pipefail
cd "$(dirname "$0")/.."
auth_manager="${AIRFLOW__CORE__AUTH_MANAGER:-}"
dsn="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-}"
if [ -n "$dsn" ]; then
  dsn="$(printf '%s' "$dsn" | sed 's|@localhost:15432/|@postgres/|')"
fi
if [ -n "$auth_manager" ] && [ -n "$dsn" ]; then
  exec docker compose -p airflow-original exec -T \
    -e "AIRFLOW__CORE__AUTH_MANAGER=$auth_manager" \
    -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=$dsn" \
    airflow-apiserver airflow "$@"
fi
if [ -n "$auth_manager" ]; then
  exec docker compose -p airflow-original exec -T \
    -e "AIRFLOW__CORE__AUTH_MANAGER=$auth_manager" \
    airflow-apiserver airflow "$@"
fi
if [ -n "$dsn" ]; then
  exec docker compose -p airflow-original exec -T \
    -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=$dsn" \
    airflow-apiserver airflow "$@"
fi
exec docker compose -p airflow-original exec -T airflow-apiserver airflow "$@"
