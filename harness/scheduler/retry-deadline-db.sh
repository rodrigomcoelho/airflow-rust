#!/usr/bin/env bash
# DB test: retry_at deadline matches the 3.4.1 exponential-backoff rule.
# Usage: harness/scheduler/retry-deadline-db.sh [DSN]
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

DSN="${1:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
export AIRFLOW_SCHEDULER_DSN="$DSN"
cargo test -p airflow-scheduler --test retry_deadline_db -- --ignored --nocapture
