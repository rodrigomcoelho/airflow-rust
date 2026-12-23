#!/usr/bin/env bash
# Shared setup for the `db migrate` proof scripts: a private PostgreSQL pair (own network and
# port, never the shared airflow-original stack), the 3.4.1 reference CLI in one-shot
# containers, and the dump/compare helpers.
#
# Callers: harness/db/upgrade.sh (A/B from a starting revision) and harness/db/edge-cases.sh.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
NET="${DB_UPGRADE_NET:-airflow-db-upgrade}"
PG_PORT="${DB_UPGRADE_PG_PORT:-18960}"
FERNET_KEY=46BKJoQYlPPOexq0OhDZnIlNepKFf87WFwLbfzqDDho=
DSN="postgresql+psycopg://airflow:airflow@$NET-pg/airflow"
RUST_BIN="${RUST_BIN:-$REPO_ROOT/target/debug/airflow}"

start_postgres() {
  cd "$REPO_ROOT"
  docker network create "$NET" >/dev/null
  docker run -d --name "$NET-pg" --network "$NET" \
    -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow \
    -p "127.0.0.1:$PG_PORT:5432" postgres:16 >/dev/null
  for _ in $(seq 1 60); do
    docker exec "$NET-pg" pg_isready -U airflow >/dev/null 2>&1 && return
    sleep 1
  done
  echo "postgres did not become ready" >&2
  exit 1
}

stop_postgres() {
  docker rm -f "$NET-pg" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}

reference() { # <db> <airflow args...>
  local db=$1; shift
  docker run --rm --network "$NET" \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${DSN%/*}/$db" \
    -e AIRFLOW__CORE__FERNET_KEY="$FERNET_KEY" \
    apache/airflow:3.4.1 airflow "$@"
}

rust_cli() { # <db> <airflow args...>
  local db=$1; shift
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@127.0.0.1:$PG_PORT/$db" \
    AIRFLOW__CORE__FERNET_KEY="$FERNET_KEY" \
    "$RUST_BIN" "$@"
}

psql_admin() { docker exec -i "$NET-pg" psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 "$@"; }
psql_db() { local db=$1; shift; docker exec -i "$NET-pg" psql -U airflow -d "$db" -X -q -v ON_ERROR_STOP=1 "$@"; }

copy_db() { psql_admin -c "create database $2 template $1" >/dev/null; }

dump_schema() {
  docker exec "$NET-pg" pg_dump -U airflow -d "$1" --schema-only --no-owner --no-privileges |
    grep -v '^\\\(un\)\?restrict' | sed 's/[[:space:]]*$//' > "$2"
}

dump_data() { # <db> <dir>
  local db=$1 dir=$2
  mkdir -p "$dir"
  local tables
  tables=$(psql_db "$db" -tA -c "select tablename from pg_tables where schemaname = 'public' order by 1")
  psql_db "$db" -tA -c \
    "select table_name || E'\t' || column_name || E'\t' || data_type || E'\t' || udt_name from information_schema.columns where table_schema = 'public' order by table_name, ordinal_position" \
    > "$dir/types.tsv"
  for table in $tables; do
    psql_db "$db" -c "\\copy (select * from public.\"$table\") to stdout with (format csv, header, null '\\N')" > "$dir/$table.csv"
  done
}

compare_databases() { # <reference db> <rust db>
  local tmp
  tmp="$(mktemp -d "$REPO_ROOT/target/db-compare.XXXXXX")"
  dump_schema "$1" "$tmp/reference.sql"
  dump_schema "$2" "$tmp/rust.sql"
  dump_data "$1" "$tmp/reference"
  dump_data "$2" "$tmp/rust"
  mv "$tmp/reference/types.tsv" "$tmp/types.tsv"
  python3 "$REPO_ROOT/harness/db/compare.py" "$tmp"
  local status=$?
  rm -rf "$tmp"
  return $status
}
