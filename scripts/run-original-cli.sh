#!/usr/bin/env bash
# Runs the original CLI inside the reference stack with the same binary and environment the
# compose uses. Arguments are appended by the recorder.
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose -p airflow-original exec -T airflow-apiserver airflow "$@"
