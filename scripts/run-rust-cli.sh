#!/usr/bin/env bash
# Replays the Rust CLI with the same ambient configuration the reference container has.
# The binary itself only reads real Airflow variables; this script is the harness adapter.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -f .env ]; then set -a; . ./.env; set +a; fi
. harness/lib/host-env.sh
export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
export AIRFLOW__CORE__EXECUTOR="${AIRFLOW__CORE__EXECUTOR:-CeleryExecutor}"
export AIRFLOW__CORE__AUTH_MANAGER="${AIRFLOW__CORE__AUTH_MANAGER:-airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager}"
export AIRFLOW__CORE__FERNET_KEY="${AIRFLOW__CORE__FERNET_KEY:-${FERNET_KEY:-}}"
# The reference container has no TMPDIR, so Python's tempfile.gettempdir() is /tmp there.
export TMPDIR=/tmp
exec target/debug/airflow "$@"
