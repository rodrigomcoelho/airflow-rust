#!/usr/bin/env bash
# `/plugins` and `/providers`: the Python-defined metadata through the API child, the pagination
# defaults, the FAB view authorization and the invalid query 422s. Also the plugin-contributed UI
# translations (`ui_translations`) through an isolated reference container with a fixture plugin.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/plugins-fallback.log"
PLUGIN_CTR=""
PLUGINS_TMP=""
cleanup() {
  kill_own target/debug/run-original-stack
  [ -z "$PLUGIN_CTR" ] || docker rm -f "$PLUGIN_CTR" >/dev/null 2>&1 || true
  [ -z "$PLUGINS_TMP" ] || rm -rf "$PLUGINS_TMP"
}
trap cleanup EXIT
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/plugins-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi

sh scripts/run-original-cli.sh users create --username plugin_viewer --firstname Plugin \
  --lastname Viewer --email plugin@example.com --role Viewer --password pluginpw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"plugin_viewer","password":"pluginpw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
REST="$(cat .dev-token)"

call() {
  local label="$1" path="$2" token="${3:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/plugins-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $token" "$BASE$path"
  .venv/bin/python -m json.tool /tmp/plugins-body.json 2>/dev/null || cat /tmp/plugins-body.json
  echo
}

{
  call plugins /api/v2/plugins
  call plugins-limit '/api/v2/plugins?limit=1'
  call plugins-page '/api/v2/plugins?limit=1&offset=1'
  call import-errors /api/v2/plugins/importErrors
  call import-errors-query '/api/v2/plugins/importErrors?limit=1&order_by=nope&unknown=x'
  call providers /api/v2/providers
  call providers-page '/api/v2/providers?limit=2&offset=1'
  call providers-clamped '/api/v2/providers?limit=1000'
  call plugins-viewer /api/v2/plugins "$VIEWER"
  call import-errors-viewer /api/v2/plugins/importErrors "$VIEWER"
  call providers-viewer /api/v2/providers "$VIEWER"
  call plugins-invalid '/api/v2/plugins?limit=-1'
  call providers-invalid '/api/v2/providers?offset=x'
  printf '### no-token\n'
  curl -sS -o /dev/null -w 'status=%{http_code}\n' "$BASE/api/v2/plugins"
  printf '### no-token-import-errors\n'
  curl -sS -o /dev/null -w 'status=%{http_code}\n' "$BASE/api/v2/plugins/importErrors"
} > /tmp/plugins-out.txt
if [ "$MODE" = "--rust" ]; then
  if grep -Eq '^GET /api/v2/plugins/importErrors' "$FALLBACK_LOG"; then
    echo "plugin import errors fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi

# Plugin locale case: an isolated reference container (sqlite metadata DB, plugin fixture mounted)
# so the plugin-contributed languages and merged bundles can be A/B compared without touching the
# shared reference stack. It never publishes 8080 and does not use the airflow-original project.
mkdir -p target
PLUGINS_TMP=$(mktemp -d "$PWD/target/f4-plugins.XXXXXX")
mkdir -p "$PLUGINS_TMP/plugins"
cat > "$PLUGINS_TMP/plugins/f4_translations.py" <<'PY'
from airflow.plugins_manager import AirflowPlugin


class TranslationFixture(AirflowPlugin):
    name = "f4_translations"
    ui_translations = [
        {
            "en": {
                "common": {
                    "allOperators": "Tout",
                    "appearance": {"darkMode": "Sombre"},
                },
                "dags": {"states": {"running": "En cours"}},
            },
            "eo": {"common": {"greeting": "Saluton"}},
            "bad.code": {"common": {"ignored": "route"}},
        }
    ]
PY
chmod -R a+rX "$PLUGINS_TMP"
PLUGIN_CTR="airflow-f4-plugins-$$"
docker rm -f "$PLUGIN_CTR" >/dev/null 2>&1 || true
docker run -d --name "$PLUGIN_CTR" -p 127.0.0.1:18182:8080 \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e AIRFLOW__CORE__PLUGINS_FOLDER=/opt/airflow/plugins \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow.db \
  -e AIRFLOW__API_AUTH__JWT_SECRET=f4-plugin-harness-secret-f4-plugin-harness \
  -e AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE= \
  -e PYTHONDONTWRITEBYTECODE=1 \
  -e AIRFLOW_CONFIG=/tmp/airflow.cfg \
  -v "$PLUGINS_TMP/plugins:/opt/airflow/plugins:ro" \
  -v "$PWD/scripts:/opt/airflow/scripts:ro" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'python3.13 -m airflow db migrate >/tmp/migrate.log 2>&1 && exec python3.13 -m airflow api-server --port 8080 --workers 1' >/dev/null
for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://127.0.0.1:18182/static/i18n/languages.json || true)
  [ "$code" = "200" ] && break
  sleep 1
done
if [ "$code" != "200" ]; then
  echo "the plugin reference did not become healthy" >&2
  docker logs --tail 30 "$PLUGIN_CTR" >&2 || true
  exit 1
fi

PLUGIN_BASE="http://127.0.0.1:18182"
PLUGIN_FALLBACK="$PLUGINS_TMP/fallback"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18181 RUST_FALLBACK_LOG="$PLUGIN_FALLBACK" \
    RUST_API_METADATA_CHILD="docker exec -i $PLUGIN_CTR python3.13 /opt/airflow/scripts/metadata_child.py" \
    RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 18182" \
    sh scripts/run-rust-server.sh > "$PLUGINS_TMP/front.log" 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://127.0.0.1:18181/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  if [ "$code" != "200" ]; then
    echo "the plugin rust front door did not become healthy" >&2
    cat "$PLUGINS_TMP/front.log" >&2 || true
    exit 1
  fi
  PLUGIN_BASE="http://127.0.0.1:18181"
fi

plugin_probe() {
  local label="$1" path="$2"
  local file="$PLUGINS_TMP/body" headers="$PLUGINS_TMP/headers"
  local status cache etag cond etag_flag
  status=$(curl -sS -D "$headers" -o "$file" -w '%{http_code}|%{content_type}' "$PLUGIN_BASE$path")
  cache=$(tr -d '\r' < "$headers" | awk -F': ' 'tolower($1) == "cache-control" { print $2 }')
  etag=$(tr -d '\r' < "$headers" | awk -F': ' 'tolower($1) == "etag" { print $2 }')
  etag_flag="no"
  cond="none"
  if [ -n "$etag" ]; then
    etag_flag="yes"
    cond=$(curl -sS -o "$PLUGINS_TMP/body304" -w '%{http_code}|%{size_download}' \
      -H "If-None-Match: $etag" "$PLUGIN_BASE$path")
  fi
  printf '### plugin-%s\n' "$label"
  printf 'status=%s cache-control=%s etag=%s etag304=%s sha256=%s\n' \
    "$status" "$cache" "$etag_flag" "$cond" "$(shasum -a 256 "$file" | cut -d' ' -f1)"
  head -c 180 "$file"
  echo
}

{
  plugin_probe languages /static/i18n/languages.json
  plugin_probe override-en-common /static/i18n/locales/en/common.json
  plugin_probe override-en-dags /static/i18n/locales/en/dags.json
  plugin_probe bundled-en-tasks /static/i18n/locales/en/tasks.json
  plugin_probe new-language-common /static/i18n/locales/eo/common.json
  plugin_probe new-language-omitted /static/i18n/locales/eo/dags.json
  plugin_probe new-language-bad-namespace /static/i18n/locales/eo/foo.bar.json
  plugin_probe invalid-language-code /static/i18n/locales/bad.code/common.json
  plugin_probe missing-namespace /static/i18n/locales/en/nope.json
} >> /tmp/plugins-out.txt

if [ "$MODE" = "--rust" ]; then
  if grep -Eq '^GET /static/i18n' "$PLUGIN_FALLBACK"; then
    echo "i18n routes fell back to the original:" >&2
    cat "$PLUGIN_FALLBACK" >&2
    exit 1
  fi
fi
cat /tmp/plugins-out.txt
