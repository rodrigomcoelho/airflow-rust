#!/usr/bin/env bash
# Snapshot the metadata schema of the pinned reference stack. This is the golden of ADR-020:
# what `airflow db migrate` produces on a fresh database. `alembic_version` rows are stamped
# separately (assets/stamp.sql), so this file stays a pure schema dump.
#
# pg_dump 16.16 wraps the dump in psql-only `\restrict`/`\unrestrict` lines; they are dropped
# because the schema is applied by SQLx, not by psql.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p crates/airflow-db/assets
docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml exec -T postgres \
  pg_dump -U airflow -d airflow --schema-only --no-owner --no-privileges \
  | awk '!/^\\restrict/ && !/^\\unrestrict/' > crates/airflow-db/assets/schema.sql
cat > crates/airflow-db/assets/stamp.sql <<'SQL'
insert into alembic_version (version_num) values ('b4f1a7d2c903') on conflict do nothing;
insert into alembic_version_fab (version_num) values ('02ca36b0235b') on conflict do nothing;
SQL
wc -c crates/airflow-db/assets/schema.sql
