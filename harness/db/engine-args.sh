#!/usr/bin/env bash
# `[database] sql_alchemy_engine_args`: `airflow db check` in both stacks with one value per case.
# Compares the exit status, whether `echo` printed the statement, and whether PostgreSQL was asked
# for the serializable isolation level.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
TMP=/tmp/airflow-engine-args
mkdir -p "$TMP"
FALLBACK="$TMP/fallback.log"
: > "$FALLBACK"
psql_admin() { $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
serializable_lines() { $COMPOSE logs --no-color postgres 2>&1 | grep -ci serializable || true; }
psql_admin "alter role airflow set log_statement = 'all'"
trap 'psql_admin "alter role airflow reset log_statement"' EXIT

check() {
  local label="$1" args="$2" pooled="${3:-True}" status=0 before echoed=no serializable=no
  before=$(serializable_lines)
  if [ "$MODE" = "--rust" ]; then
    AIRFLOW__DATABASE__SQL_ALCHEMY_ENGINE_ARGS="$args" \
      AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED="$pooled" \
      RUST_FALLBACK_LOG="$FALLBACK" sh scripts/run-rust-cli.sh db check > "$TMP/out" 2>&1 || status=1
  else
    $COMPOSE exec -T \
      -e "AIRFLOW__DATABASE__SQL_ALCHEMY_ENGINE_ARGS=$args" \
      -e "AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED=$pooled" \
      airflow-apiserver airflow db check > "$TMP/out" 2>&1 || status=1
  fi
  # Only of a run that worked: the reference's traceback quotes the statement too.
  [ "$status" = 0 ] && grep -qi 'select 1 as is_alive' "$TMP/out" && echoed=yes
  sleep 2
  [ "$(serializable_lines)" -gt "$before" ] && serializable=yes
  echo "$label failed=$status echoed=$echoed serializable=$serializable"
}

check none ''
check invalid-json '{'
check unknown '{"nope": 1}'
check connect-args '{"connect_args": {}}'
check pool-timeout '{"pool_timeout": 7}'
check pool-timeout-unpooled '{"pool_timeout": 7}' False
check lifo '{"pool_use_lifo": true}'
check reset-commit '{"pool_reset_on_return": "commit"}'
check reset-invalid '{"pool_reset_on_return": "never"}'
check python-only '{"insertmanyvalues_page_size": 100}'
check psycopg2-only '{"executemany_mode": "values_only"}'
check echo '{"echo": true}'
check isolation '{"isolation_level": "SERIALIZABLE"}'
check isolation-options '{"execution_options": {"isolation_level": "SERIALIZABLE"}}'
check isolation-invalid '{"isolation_level": "SNAPSHOT"}'

if [ -s "$FALLBACK" ]; then
  echo "db check fell back to the Python CLI:" >&2
  cat "$FALLBACK" >&2
  exit 1
fi
