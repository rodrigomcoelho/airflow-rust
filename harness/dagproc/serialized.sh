#!/usr/bin/env bash
# U2 gate: the versioned write reproduces the seed's versions/hashes, is idempotent, and picks the
# in-place vs new-version branch exactly like the reference.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_admin() { $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }

psql_admin "drop database if exists serialized_check" >/dev/null 2>&1 || true
psql_admin "create database serialized_check owner airflow" >/dev/null
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN='postgresql+psycopg://airflow:airflow@localhost:15432/serialized_check' \
  target/debug/airflow db migrate > /tmp/serialized-migrate.log

DAGSERIALIZED_DSN='postgresql://airflow:airflow@localhost:15432/serialized_check' \
  cargo test --manifest-path crates/airflow-serialized/Cargo.toml --test golden -- --ignored --nocapture \
  > /tmp/serialized-test.log 2>&1 || { tail -30 /tmp/serialized-test.log; exit 1; }
grep -E "serialized:" /tmp/serialized-test.log || tail -5 /tmp/serialized-test.log
