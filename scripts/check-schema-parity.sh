#!/usr/bin/env bash
# Proves `db migrate` parity (ADR-020): create a scratch database, run the Rust command against
# it, dump its schema and compare with the golden. Never touches the `airflow` database.
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_admin() { $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1"; }

psql_admin "drop database if exists parity_check" >/dev/null 2>&1 || true
psql_admin "create database parity_check owner airflow" >/dev/null

AIRFLOW__DATABASE__SQL_ALCHEMY_CONN='postgresql+psycopg://airflow:airflow@localhost:15432/parity_check' \
  target/debug/airflow db migrate > /tmp/parity-migrate.out

dump() { $COMPOSE exec -T postgres pg_dump -U airflow -d parity_check --schema-only --no-owner --no-privileges "$@"; }
# `db migrate` also creates Celery's result tables, which have a golden of their own.
celery=(public.celery_taskmeta public.celery_tasksetmeta public.task_id_sequence public.taskset_id_sequence)
dump "${celery[@]/#/--exclude-table=}" > /tmp/parity.sql
dump "${celery[@]/#/--table=}" > /tmp/parity-celery.sql

# pg_dump emits a random \restrict token per run; trailing whitespace is irrelevant.
norm() { grep -v '^\\\(un\)\?restrict' "$1" | sed 's/[[:space:]]*$//'; }

tables=$(grep -c '^CREATE TABLE' /tmp/parity.sql)
if diff -q <(norm crates/airflow-db/assets/schema.sql) <(norm /tmp/parity.sql) >/dev/null; then
  echo "schema parity: OK ($tables tables)"
else
  echo "schema parity: DIFF"
  diff <(norm crates/airflow-db/assets/schema.sql) <(norm /tmp/parity.sql) | head -40
  exit 1
fi

# Only the statements: the dump headers are not part of what `db migrate` runs.
statements() { norm "$1" | grep -Ev '^(--|SET |SELECT pg_catalog|$)'; }
if ! diff <(statements crates/airflow-db/assets/celery_schema.sql) <(statements /tmp/parity-celery.sql); then
  echo "celery schema parity: DIFF"
  exit 1
fi

versions=$($COMPOSE exec -T postgres psql -U airflow -d parity_check -X -q -t -A -c \
  "select (select version_num from alembic_version) || '/' || (select version_num from alembic_version_fab)")
echo "alembic heads: $versions"

psql_admin "drop database parity_check" >/dev/null
