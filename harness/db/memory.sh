#!/usr/bin/env bash
# Peak RSS of the Rust upgrade with many large serialized Dag documents: the 0101 hand port
# reads documents one at a time, so memory must not grow with the batch.
#
# Usage: harness/db/memory.sh [count] [document bytes]
# Needs target/debug/airflow and Docker. Never the shared airflow-original stack.
set -euo pipefail
exec < /dev/null
. "$(cd "$(dirname "$0")" && pwd)/lib.sh"
cd "$REPO_ROOT"

COUNT="${1:-1000}"
SIZE="${2:-1048576}"
TMP="$(mktemp -d "target/db-memory.XXXXXX")"
cleanup() { stop_postgres; rm -rf "$TMP"; }
trap cleanup EXIT
start_postgres

echo "== create a 3.1.8 database with $COUNT serialized Dags of about $SIZE bytes"
reference airflow db migrate --to-revision 509b94a1042d > "$TMP/start.log" 2>&1
psql_db airflow -c "insert into dag (dag_id, max_active_tasks, has_task_concurrency_limits, max_consecutive_failed_dag_runs, bundle_name) values ('big_dag', 1, false, 0, 'dags-folder')" >/dev/null
psql_db airflow -c "
  insert into dag_version (id, version_number, dag_id, created_at, last_updated)
  select ('00000000-0000-4000-8000-' || lpad(to_hex(n), 12, '0'))::uuid, n, 'big_dag', now(), now()
  from generate_series(1, $COUNT) n" >/dev/null
psql_db airflow -c "
  insert into serialized_dag (dag_id, last_updated, dag_hash, data, data_compressed, id, dag_version_id, created_at)
  select 'big_dag', now(), 'hash',
    json_build_object('__version', 1, 'dag', json_build_object(
      'dag_id', 'big_dag', 'fileloc', '/opt/airflow/dags/big.py',
      'deadline', json_build_array(json_build_object('__type', 'deadline_alert', '__var', json_build_object(
        'reference', json_build_object('x', 1), 'interval', 60.0, 'callback', json_build_object('path', 'p')))),
      'payload', repeat('x', $SIZE)))::json,
    null,
    ('10000000-0000-4000-8000-' || lpad(to_hex(n), 12, '0'))::uuid,
    ('00000000-0000-4000-8000-' || lpad(to_hex(n), 12, '0'))::uuid,
    now()
  from generate_series(1, $COUNT) n" >/dev/null

echo "== upgrade with the Rust CLI under /usr/bin/time -l"
/usr/bin/time -l env \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@127.0.0.1:$PG_PORT/airflow" \
  "$RUST_BIN" db migrate > "$TMP/migrate.log" 2> "$TMP/time.txt" || { tail -5 "$TMP/migrate.log"; exit 1; }
grep "maximum resident set size" "$TMP/time.txt" | awk '{ printf "peak RSS: %.1f MiB\n", $1 / 1048576 }'
psql_db airflow -tA -c "select count(*) || ' serialized rows, ' || count(data_compressed) || ' still compressed' from serialized_dag"
psql_db airflow -tA -c "select count(*) || ' deadline rows, ' || count(deadline_alert_id) || ' linked' from deadline"
psql_db airflow -tA -c "select count(*) || ' deadline_alert rows' from deadline_alert"
