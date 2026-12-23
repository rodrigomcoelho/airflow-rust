#!/usr/bin/env bash
# `airflow db migrate` edge cases, against the same private PostgreSQL pair:
#   - an empty database is created and stamped at both heads;
#   - a second run on a database at head changes nothing;
#   - an unknown revision is refused with the reference's message, stamp untouched;
#   - `db check-migrations` matches the reference on an old database, at head and on a
#     database without FAB;
#   - core at head with the FAB tables missing: the FAB manager creates them from the ORM
#     (reference) / from the golden FAB schema (Rust) and continues, A/B compared;
#   - the 0142 source guard refuses a missing and a NOT VALID foreign key, both sides;
#   - an upgrade killed in the middle of a revision resumes and reaches the same final state
#     as the reference;
#   - two concurrent migrates both succeed and reach the same final state as the reference.
#
# Usage: harness/db/edge-cases.sh
# Needs target/debug/airflow and Docker. Never the shared airflow-original stack.
set -euo pipefail
exec < /dev/null
. "$(cd "$(dirname "$0")" && pwd)/lib.sh"
cd "$REPO_ROOT"

TMP="$(mktemp -d "target/db-edge.XXXXXX")"
cleanup() { stop_postgres; rm -rf "$TMP"; }
trap cleanup EXIT
start_postgres

FAILED=0
pass() { echo "PASS $1"; }
fail() { echo "FAIL $1" >&2; FAILED=1; }
heads() { psql_db "$1" -tA -c "select (select version_num from alembic_version) || '/' || (select version_num from alembic_version_fab)"; }

drop_fab() {
  psql_db "$1" -c "drop table if exists
    ab_user_group, ab_user_role, ab_permission_view_role, ab_permission_view, ab_group_role,
    ab_user, ab_view_menu, ab_register_user, ab_role, ab_permission, ab_group cascade" >/dev/null
  psql_db "$1" -c "drop table if exists alembic_version_fab" >/dev/null
}

# A 2.6.2 database with the realistic seed, and the reference's upgrade of it.
reference airflow db migrate --to-revision 4bc4d934e2bc > "$TMP/start.log" 2>&1
psql_db airflow < harness/db/seed/base.sql
copy_db airflow reference_db
reference reference_db db migrate > "$TMP/reference.log" 2>&1
psql_db reference_db < crates/airflow-db/assets/fab_sync_permissions.sql

echo "== empty database"
psql_admin -c "create database empty_db" >/dev/null
rust_cli empty_db db migrate > "$TMP/empty.log" 2>&1
if [ "$(heads empty_db)" = "b4f1a7d2c903/20f2f9e27083" ]; then pass "empty database stamped at both heads"; else fail "empty database heads: $(heads empty_db)"; fi
tables=$(psql_db empty_db -tA -c "select count(*) from pg_tables where schemaname = 'public'")
golden=$(( $(grep -c '^CREATE TABLE public\.' crates/airflow-db/assets/schema.sql) + $(grep -c '^CREATE TABLE public\.' crates/airflow-db/assets/celery_schema.sql) ))
if [ "$tables" = "$golden" ]; then pass "empty database has the golden $golden tables"; else fail "empty database has $tables tables, golden has $golden"; fi

echo "== already at head"
dump_data empty_db "$TMP/head-1"
rust_cli empty_db db migrate > "$TMP/head.log" 2>&1
dump_data empty_db "$TMP/head-2"
if diff -r "$TMP/head-1" "$TMP/head-2" >/dev/null; then pass "second run changes nothing"; else fail "second run changed rows"; fi

echo "== unknown revision"
psql_db empty_db -c "update alembic_version set version_num = 'deadbeefdead'" >/dev/null
set +e
rust_cli empty_db db migrate > "$TMP/unknown.out" 2>&1
status=$?
set -e
if [ "$status" = 1 ] && grep -q "Can't locate revision identified by 'deadbeefdead'" "$TMP/unknown.out"; then
  pass "unknown revision refused with the reference message"
else
  fail "unknown revision: exit $status, $(tail -1 "$TMP/unknown.out")"
fi
if [ "$(psql_db empty_db -tA -c 'select version_num from alembic_version')" = "deadbeefdead" ]; then
  pass "unknown revision left the stamp untouched"
else
  fail "unknown revision moved the stamp"
fi

echo "== check-migrations"
copy_db airflow old_db
set +e
reference old_db db check-migrations -t 2 > "$TMP/check-reference.log" 2>&1
reference_status=$?
rust_cli old_db db check-migrations -t 2 > "$TMP/check-rust.log" 2>&1
rust_status=$?
set -e
if [ "$reference_status" != 0 ] && [ "$rust_status" != 0 ]; then
  pass "check-migrations waits and fails on an old database"
else
  fail "check-migrations on an old database: reference $reference_status, Rust $rust_status"
fi
set +e
reference reference_db db check-migrations -t 2 > "$TMP/check-reference-head.log" 2>&1
reference_head_status=$?
rust_cli reference_db db check-migrations -t 2 > "$TMP/check-rust-head.log" 2>&1
rust_head_status=$?
set -e
if [ "$reference_head_status" = 0 ] && [ "$rust_head_status" = 0 ]; then
  pass "check-migrations returns 0 at head"
else
  fail "check-migrations at head: reference $reference_head_status, Rust $rust_head_status"
fi

echo "== core at head, FAB tables missing"
copy_db reference_db fabless_reference
copy_db reference_db fabless_rust
drop_fab fabless_reference
drop_fab fabless_rust
set +e
reference fabless_reference db check-migrations -t 2 > "$TMP/fabless-reference-check.log" 2>&1
fabless_reference_status=$?
rust_cli fabless_rust db check-migrations -t 2 > "$TMP/fabless-rust-check.log" 2>&1
fabless_rust_status=$?
set -e
if [ "$fabless_reference_status" = "$fabless_rust_status" ]; then
  pass "check-migrations agrees without FAB tables (both exit $fabless_reference_status)"
else
  fail "check-migrations without FAB: reference $fabless_reference_status, Rust $fabless_rust_status"
fi
reference fabless_reference db migrate > "$TMP/fabless-reference.log" 2>&1
psql_db fabless_reference < crates/airflow-db/assets/fab_sync_permissions.sql
rust_cli fabless_rust db migrate > "$TMP/fabless-rust.log" 2>&1
if compare_databases fabless_reference fabless_rust > "$TMP/fabless-compare.log" 2>&1; then
  pass "FAB tables created and the database still migrated"
else
  fail "FAB-less upgrade differs"; tail -10 "$TMP/fabless-compare.log" >&2
fi

echo "== 0142 source guard"
copy_db airflow guard_start
reference guard_start db migrate --to-revision 90e4d18ccadf > "$TMP/guard-start.log" 2>&1
guard_case() { # <name> <tampering sql> <expected message>
  local name=$1 tampering=$2 expected=$3
  copy_db guard_start "guard_$name"
  psql_db "guard_$name" -c "$tampering" >/dev/null
  copy_db "guard_$name" "guard_${name}_reference"
  copy_db "guard_$name" "guard_${name}_rust"
  set +e
  reference "guard_${name}_reference" db migrate > "$TMP/guard-$name-reference.log" 2>&1
  local reference_status=$?
  rust_cli "guard_${name}_rust" db migrate > "$TMP/guard-$name-rust.log" 2>&1
  local rust_status=$?
  set -e
  if [ "$reference_status" != 0 ] && [ "$rust_status" != 0 ] && grep -q "$expected" "$TMP/guard-$name-rust.log"; then
    pass "0142 guard: $name"
  else
    fail "0142 guard $name: reference $reference_status, Rust $rust_status: $(tail -1 "$TMP/guard-$name-rust.log")"
  fi
}
guard_case missing "ALTER TABLE xcom DROP CONSTRAINT xcom_task_instance_fkey" "Unsupported attempt ownership source schema"
guard_case not_valid "ALTER TABLE task_instance_history DROP CONSTRAINT task_instance_history_ti_fkey; ALTER TABLE task_instance_history ADD CONSTRAINT task_instance_history_ti_fkey FOREIGN KEY (dag_id, task_id, run_id, map_index) REFERENCES task_instance (dag_id, task_id, run_id, map_index) ON DELETE CASCADE ON UPDATE CASCADE NOT VALID" "validated source FK"

echo "== interrupted upgrade"
copy_db airflow interrupted_db
# Block one revision on a table lock, then kill the upgrade while it waits for it.
docker exec -i "$NET-pg" psql -U airflow -d interrupted_db -X -q \
  -c "begin; lock table task_instance in access exclusive mode; select pg_sleep(8); commit;" >/dev/null 2>&1 &
locker=$!
sleep 1
env AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@127.0.0.1:$PG_PORT/interrupted_db" \
  "$RUST_BIN" db migrate > "$TMP/interrupted-1.log" 2>&1 &
upgrade=$!
sleep 4
kill -9 "$upgrade" 2>/dev/null || true
wait "$upgrade" 2>/dev/null || true
wait "$locker" 2>/dev/null || true
# The killed process must have released the migrations advisory lock.
for _ in $(seq 1 30); do
  held=$(psql_db postgres -tA -c "select count(*) from pg_locks where locktype = 'advisory' and objid = 1")
  [ "$held" = 0 ] && break
  sleep 1
done
before=$(psql_db interrupted_db -tA -c 'select version_num from alembic_version')
if [ "$before" = "b4f1a7d2c903" ]; then
  fail "the upgrade was not interrupted (already at head)"
fi
rust_cli interrupted_db db migrate > "$TMP/interrupted-2.log" 2>&1
if compare_databases reference_db interrupted_db > "$TMP/interrupted-compare.log" 2>&1; then
  pass "interrupted at $before, resumed, final state matches the reference"
else
  fail "interrupted upgrade did not converge"; tail -10 "$TMP/interrupted-compare.log" >&2
fi

echo "== two concurrent migrates"
copy_db airflow concurrent_db
env AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@127.0.0.1:$PG_PORT/concurrent_db" \
  "$RUST_BIN" db migrate > "$TMP/concurrent-1.log" 2>&1 &
first=$!
env AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@127.0.0.1:$PG_PORT/concurrent_db" \
  "$RUST_BIN" db migrate > "$TMP/concurrent-2.log" 2>&1 &
second=$!
set +e
wait "$first"; first_status=$?
wait "$second"; second_status=$?
set -e
if [ "$first_status" = 0 ] && [ "$second_status" = 0 ]; then
  pass "both concurrent migrates succeeded"
else
  fail "concurrent migrates: $first_status and $second_status"; tail -5 "$TMP/concurrent-1.log" "$TMP/concurrent-2.log" >&2
fi
if compare_databases reference_db concurrent_db > "$TMP/concurrent-compare.log" 2>&1; then
  pass "concurrent final state matches the reference"
else
  fail "concurrent final state differs"; tail -10 "$TMP/concurrent-compare.log" >&2
fi

[ "$FAILED" = 0 ] && echo "RESULT: PASS" || { echo "RESULT: FAIL"; exit 1; }
