#!/usr/bin/env bash
# U2 gate, `dag`/`dag_tag` half: writing the parsed documents into a freshly migrated database
# reproduces the recorded rows, and a re-parse does not revert the deployment's pause state.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
DSN="postgresql://airflow:airflow@localhost:15432/dag_write_check"

psql_admin() { $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }

psql_admin "drop database if exists dag_write_check" >/dev/null 2>&1 || true
psql_admin "create database dag_write_check owner airflow" >/dev/null
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN='postgresql+psycopg://airflow:airflow@localhost:15432/dag_write_check' \
  target/debug/airflow db migrate > /tmp/dagwrite-migrate.log

# The crate ships the CRLF-free fixtures; cargo test reads them with include_str!.
DAGWRITE_DSN="$DSN" cargo test --manifest-path crates/airflow-dagrow/Cargo.toml --test write_golden -- --ignored --nocapture \
  > /tmp/dagwrite-test.log 2>&1 || { tail -20 /tmp/dagwrite-test.log; exit 1; }

$COMPOSE exec -T postgres psql -U airflow -d dag_write_check -X -q -A -t \
  -c "select json_agg(t)::text from (select * from dag order by dag_id) t" < /dev/null > "$WORK/written-dag.json"

.venv/bin/python harness/dagproc/compare-write.py "$WORK/written-dag.json" crates/airflow-dagrow/tests/fixtures/dag-rows.json

$COMPOSE exec -T postgres psql -U airflow -d dag_write_check -X -q -A -t \
  -c "select count(*) from dag_tag" < /dev/null | grep -qx "233" || {
  echo "dag_tag: expected 233 rows" >&2
  exit 1
}
echo "write: 233 dag_tag rows"
