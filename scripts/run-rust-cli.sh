#!/usr/bin/env bash
# Replays the Rust CLI with the same ambient configuration the reference container has.
# The binary itself only reads real Airflow variables; this script is the harness adapter.
set -euo pipefail
cd "$(dirname "$0")/.."
export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
export AIRFLOW__CORE__EXECUTOR="${AIRFLOW__CORE__EXECUTOR:-CeleryExecutor}"
exec rust/app/target/debug/airflow "$@"
