#!/usr/bin/env bash
# Runs the original CLI inside the reference stack with the same binary and environment the
# compose uses. Arguments are appended by the recorder.
set -euo pipefail
cd "$(dirname "$0")/.."
env_args=()
if [ -n "${AIRFLOW__CORE__AUTH_MANAGER:-}" ]; then
  env_args+=(-e "AIRFLOW__CORE__AUTH_MANAGER=$AIRFLOW__CORE__AUTH_MANAGER")
fi
if [ -n "${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-}" ]; then
  dsn="$(printf '%s' "$AIRFLOW__DATABASE__SQL_ALCHEMY_CONN" | sed 's|@localhost:15432/|@postgres/|')"
  env_args+=(-e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=$dsn")
fi
if [ -n "${AIRFLOW__DATABASE__SQL_ALCHEMY_SCHEMA:-}" ]; then
  env_args+=(-e "AIRFLOW__DATABASE__SQL_ALCHEMY_SCHEMA=$AIRFLOW__DATABASE__SQL_ALCHEMY_SCHEMA")
fi
if [ -n "${AIRFLOW__DATABASE__EXTERNAL_DB_MANAGERS:-}" ]; then
  env_args+=(-e "AIRFLOW__DATABASE__EXTERNAL_DB_MANAGERS=$AIRFLOW__DATABASE__EXTERNAL_DB_MANAGERS")
fi
exec docker compose -p airflow-original exec -T ${env_args[@]+"${env_args[@]}"} \
  airflow-apiserver airflow "$@"
