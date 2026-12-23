#!/usr/bin/env bash
# `airflow db migrate` on an existing database, A/B: a database created at an older Airflow
# revision (with realistic rows) is upgraded to the 3.4.1 head twice -- once with the reference
# `airflow db migrate`, once with the Rust CLI -- and the full schema dump and the data of every
# table are compared.
#
# Usage: harness/db/upgrade.sh <start> [--keep]
#   <start> is one of 2.6.2 2.10.3 3.0.0 3.1.8 3.2.0 3.3.0 (the reference _REVISION_HEADS_MAP
#   entry, so each start is exactly what that Airflow stamped) or a bare revision id for a
#   migration that only runs between two version heads (seed file seed/<start>.sql).
# Needs target/debug/airflow (cargo build -p airflow-api-server --bin airflow) and Docker.
# Uses its own network, port and database; never the shared airflow-original stack.
set -euo pipefail
exec < /dev/null
. "$(cd "$(dirname "$0")" && pwd)/lib.sh"
cd "$REPO_ROOT"

START="${1:?usage: harness/db/upgrade.sh <start> [--keep]}"
KEEP="${2:-}"

case "$START" in
  2.6.2) REV=4bc4d934e2bc ;;
  2.10.3) REV=5f2621c13b39 ;;
  3.0.0) REV=29ce7909c52b ;;
  3.1.8) REV=509b94a1042d ;;
  3.2.0) REV=1d6611b6ab7c ;;
  3.3.0) REV=d2f4e1b3c5a7 ;;
  # A bare revision id starts at that exact revision.
  [0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]) REV=$START ;;
  *) echo "unknown start $START" >&2; exit 2 ;;
esac

TMP="$(mktemp -d "target/db-upgrade.XXXXXX")"
cleanup() {
  if [ "$KEEP" = "--keep" ]; then return; fi
  stop_postgres
  rm -rf "$TMP"
}
trap cleanup EXIT

start_postgres

echo "== create the 2.6.2 base database with the reference, then seed it"
reference airflow db migrate --to-revision 4bc4d934e2bc > "$TMP/start.log" 2>&1
psql_db airflow < harness/db/seed/base.sql
if [ "$REV" != 4bc4d934e2bc ]; then
  echo "== move it to the $START starting revision with the reference chain"
  reference airflow db migrate --to-revision "$REV" >> "$TMP/start.log" 2>&1
fi
if [ -f "harness/db/seed/$START.sql" ]; then
  echo "== seed rows that only exist at $START"
  psql_db airflow < "harness/db/seed/$START.sql"
fi

copy_db airflow reference_db
copy_db airflow rust_db

echo "== upgrade the reference copy"
reference reference_db db migrate > "$TMP/reference.log" 2>&1
# The Rust `db migrate` also refreshes FAB permissions (MAP, documented port decision) while
# the reference does that when the API server starts; apply the same SQL to its database.
psql_db reference_db < crates/airflow-db/assets/fab_sync_permissions.sql
echo "== upgrade the Rust copy"
rust_cli rust_db db migrate > "$TMP/rust.log" 2>&1

echo "== compare"
compare_databases reference_db rust_db
if [ "$KEEP" = "--keep" ]; then
  echo "artifacts in $TMP"
  echo "retry the Rust upgrade with: AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@127.0.0.1:$PG_PORT/rust_db $RUST_BIN db migrate"
  echo "remove it with: docker rm -f $NET-pg && docker network rm $NET"
fi
