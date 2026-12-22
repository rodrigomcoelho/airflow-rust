#!/usr/bin/env bash
# Pools, Variables and Connections admin commands: native Rust CLI versus the reference CLI.
# Runs the same command corpus against a freshly reset metadata database and prints stdout, stderr
# and exit status for every step, plus the rows left in the database.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
TMP=/tmp/airflow-cli-admin
rm -rf "$TMP"
mkdir -p "$TMP"
HOST_TMP="$PWD/config/cli-admin-tmp"
rm -rf "$HOST_TMP"
mkdir -p "$HOST_TMP"
chmod 777 "$HOST_TMP"
trap 'rm -rf "$HOST_TMP"' EXIT
if [ "$MODE" = "--rust" ]; then
  ARG_TMP="$HOST_TMP"
else
  ARG_TMP=/opt/airflow/config/cli-admin-tmp
fi
FALLBACK="$TMP/fallback.log"
: > "$FALLBACK"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
cli() {
  if [ "$MODE" = "--rust" ]; then
    RUST_FALLBACK_LOG="$FALLBACK" sh scripts/run-rust-cli.sh "$@"
  else
    sh scripts/run-original-cli.sh "$@"
  fi
}
run() {
  local name="$1"
  shift
  printf '### %s\n' "$name"
  set +e
  cli "$@" > "$TMP/out" 2> "$TMP/err"
  local status=$?
  set -e
  strip_logs "$TMP/out"
  strip_logs "$TMP/err"
  normalize_paths "$TMP/out"
  normalize_paths "$TMP/err"
  echo "exit=$status"
  echo '--- stdout'
  cat "$TMP/out"
  echo '--- stderr'
  cat "$TMP/err"
}
run_env() {
  local name="$1"
  local assignment="$2"
  shift 2
  printf '### %s\n' "$name"
  set +e
  if [ "$MODE" = "--rust" ]; then
    env "$assignment" RUST_FALLBACK_LOG="$FALLBACK" sh scripts/run-rust-cli.sh "$@" > "$TMP/out" 2> "$TMP/err"
  else
    $COMPOSE exec -T -e "$assignment" airflow-apiserver airflow "$@" > "$TMP/out" 2> "$TMP/err"
  fi
  local status=$?
  set -e
  strip_logs "$TMP/out"
  strip_logs "$TMP/err"
  normalize_paths "$TMP/out"
  normalize_paths "$TMP/err"
  echo "exit=$status"
  echo '--- stdout'
  cat "$TMP/out"
  echo '--- stderr'
  cat "$TMP/err"
}
strip_logs() {
  python3 - "$1" <<'PY'
import re, sys

path = sys.argv[1]
data = open(path, "rb").read()
data = re.sub(rb"(?m)^\d{4}-\d{2}-\d{2}T[\d:.]+Z \[[^\n]*\n", b"", data)
open(path, "wb").write(data)
PY
}
normalize_paths() {
  sed "s|${ARG_TMP}|<TMP>|g" "$1" > "$1.tmp" && mv "$1.tmp" "$1"
}
cat_file() {
  local path="$1"
  printf '### file %s bytes=%s\n' "$(basename "$path")" "$(wc -c < "$path" | tr -d ' ')"
  cat "$path"
  echo
  echo '### eof'
}

sh scripts/db-reset.sh >/dev/null

{
  run pools-list pools list
  run pools-get-default pools get default_pool
  run pools-get-missing pools get missing_pool
  run pools-set-new pools set my_pool 5 'My pool'
  run pools-set-update pools set my_pool 9 'Updated pool' --include-deferred
  run pools-get-my pools get my_pool
  run pools-set-negative pools set neg_pool -1 'Infinite'
  run pools-get-negative pools get neg_pool
  cat > "$HOST_TMP/pools.json" <<'JSON'
{
  "imp_a": {"slots": 3, "description": "imported a"},
  "imp_b": {"slots": 7, "description": "", "include_deferred": true},
  "imp_c": {"slots": 2}
}
JSON
  run pools-import-mixed pools import "$ARG_TMP/pools.json"
  run pools-get-imported pools get imp_a
  run pools-export pools export "$ARG_TMP/pools-export.json"
  cat_file "$HOST_TMP/pools-export.json"
  run pools-delete pools delete my_pool
  run pools-delete-missing pools delete missing_pool
  run pools-list-final pools list

  run vars-list-empty variables list
  run vars-list-hide-only variables list --hide-sensitive
  run vars-set-plain variables set my_var hello --description 'A var'
  run vars-get-plain variables get my_var
  run vars-set-json variables set json_var '{"a": 1, "b": [true, null]}'
  run vars-get-raw variables get json_var
  run vars-get-json variables get json_var --json
  run vars-set-quoted variables set quoted_var '"quoted"'
  run vars-get-missing-default variables get missing --default fallback
  run vars-get-missing variables get missing
  run vars-list variables list
  run vars-list-values variables list --show-values
  run vars-list-masked variables list --show-values --hide-sensitive
  run_env vars-list-warning AIRFLOW_VAR_HIDDEN=hidden variables list
  run_env vars-get-env AIRFLOW_VAR_MY_VAR=fromenv variables get my_var
  run vars-export variables export "$ARG_TMP/vars-export.json"
  cat_file "$HOST_TMP/vars-export.json"
  cat > "$HOST_TMP/vars-import.json" <<'JSON'
{
  "imp_str": "hello",
  "imp_obj": {"value": {"x": 2}, "description": "desc"},
  "imp_num": 42,
  "imp_wrap_str": {"value": "plain", "description": ""}
}
JSON
  run vars-import variables import "$ARG_TMP/vars-import.json"
  run vars-get-imp-str variables get imp_str
  run vars-get-imp-obj variables get imp_obj --json
  run vars-get-imp-obj-raw variables get imp_obj
  run vars-get-imp-num variables get imp_num --json
  run vars-import-skip variables import "$ARG_TMP/vars-import.json" -a skip
  run vars-import-fail variables import "$ARG_TMP/vars-import.json" -a fail
  run vars-set-overwrite variables set imp_str changed
  run vars-import-overwrite variables import "$ARG_TMP/vars-import.json"
  run vars-export-after variables export "$ARG_TMP/vars-export2.json"
  cat_file "$HOST_TMP/vars-export2.json"
  printf 'ENV_A=one\n# comment\nENV_B={"x": 1}\n' > "$HOST_TMP/vars.env"
  run vars-import-env variables import "$ARG_TMP/vars.env"
  run vars-get-env-a variables get ENV_A
  run vars-get-env-b variables get ENV_B --json
  run vars-export-stdout variables export -
  run vars-delete variables delete my_var
  run vars-get-deleted variables get my_var
  run vars-list-final variables list

  run conn-list-empty connections list
  run conn-list-hide-only connections list --hide-sensitive
  run conn-add-fields connections add conn_fields --conn-type postgres --conn-host db.example.com --conn-login user --conn-password secret --conn-schema public --conn-port 5432 --conn-description 'Main db'
  run conn-get-fields connections get conn_fields
  run conn-add-uri connections add conn_uri --conn-uri 'http://u:p@host:8080/db?a=1'
  run conn-get-uri connections get conn_uri
  run conn-add-json connections add conn_json --conn-json '{"conn_type":"http","host":"h","login":"l","password":"p","port":9090,"extra":{"key":"value","token":"hidden"}}'
  run conn-get-json connections get conn_json
  run conn-add-extra connections add conn_extra --conn-type postgres --conn-host example.com --conn-extra '{"password":"x","plain":"y"}'
  run conn-get-extra connections get conn_extra
  run conn-add-duplicate connections add conn_extra --conn-type postgres
  run conn-list connections list
  run conn-list-values connections list --show-values
  run conn-list-masked connections list --show-values --hide-sensitive
  run_env conn-list-warning AIRFLOW_CONN_HIDDEN=x connections list
  run_env conn-get-env AIRFLOW_CONN_ENV_CONN='{"conn_type":"http","host":"envhost","login":"eu","password":"ep"}' connections get env_conn
  run conn-add-bad-id connections add 'bad id' --conn-type postgres
  run conn-add-missing connections add conn_missing
  run conn-add-both connections add both --conn-type http --conn-uri 'http://h' --conn-json '{}'
  run conn-export-json connections export "$ARG_TMP/conns.json"
  cat_file "$HOST_TMP/conns.json"
  run conn-export-env-uri connections export "$ARG_TMP/conns.env"
  cat_file "$HOST_TMP/conns.env"
  run conn-export-env-json connections export "$ARG_TMP/conns-json.env" --serialization-format json
  cat_file "$HOST_TMP/conns-json.env"
  run conn-export-stdout connections export - --file-format json
  run conn-export-unsupported connections export "$ARG_TMP/conns.txt"
  run conn-export-both-format connections export "$ARG_TMP/x.json" --format env --file-format json
  run conn-export-serialization-error connections export "$ARG_TMP/x.json" --serialization-format json
  cat > "$HOST_TMP/conns-import.json" <<'JSON'
{
  "imp_uri": "postgresql://user:pa%2Fss@host:5432/db?sslmode=require",
  "imp_obj": {"conn_type": "http", "host": "example.com", "login": "u", "password": "p", "port": 8080, "extra": {"a": "b"}},
  "imp_extra_dejson": {"conn_type": "ftp", "host": "f", "extra_dejson": {"x": 1}}
}
JSON
  run conn-import connections import "$ARG_TMP/conns-import.json"
  run conn-get-imp-uri connections get imp_uri
  run conn-get-imp-obj connections get imp_obj
  run conn-get-imp-dejson connections get imp_extra_dejson
  run conn-import-again connections import "$ARG_TMP/conns-import.json"
  run conn-import-overwrite connections import "$ARG_TMP/conns-import.json" --overwrite
  printf 'ENV_CONN=http://eu:ep@envhost:81/path\n' > "$HOST_TMP/conns-import.env"
  run conn-import-env connections import "$ARG_TMP/conns-import.env"
  run conn-get-env-imported connections get env_conn
  run conn-delete connections delete conn_extra
  run conn-delete-missing connections delete conn_extra
  run conn-list-final connections list

  echo '### db pools'
  psql_q "select pool || '|' || slots || '|' || coalesce(description, '<null>') || '|'
                 || include_deferred || '|' || coalesce(team_name, '<null>')
            from slot_pool order by pool"
  echo '### db variables'
  psql_q "select key || '|' || coalesce(description, '<null>') || '|' || is_encrypted
                 || '|' || coalesce(team_name, '<null>') || '|' || length(val)
            from variable order by key"
  echo '### db connections'
  psql_q "select conn_id || '|' || conn_type || '|' || coalesce(description, '<null>') || '|'
                 || coalesce(host, '<null>') || '|' || coalesce(login, '<null>') || '|'
                 || coalesce(schema, '<null>') || '|' || coalesce(port::text, '<null>') || '|'
                 || is_encrypted || '|' || is_extra_encrypted || '|'
                 || coalesce(team_name, '<null>') || '|' || length(coalesce(password, '')) || '|'
                 || length(coalesce(extra, ''))
            from connection order by conn_id"
} > "$TMP/report"

rm -rf "$HOST_TMP"
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK" ]; then
  echo "ported commands fell back to the Python CLI:" >&2
  cat "$FALLBACK" >&2
  exit 1
fi
cat "$TMP/report"
