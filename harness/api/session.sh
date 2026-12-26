#!/usr/bin/env bash
# UI session: `/api/v2/auth/login` and `/api/v2/auth/logout` redirects, the FAB login page
# (CSRF, form errors, flash, cookies, redirects), the native `/auth/static` assets, the login
# `/auth/logout` chain and its invalidation semantics, and the `_token` cookie being accepted as
# an API credential (also by the reference api-server). Every line is A/B identical.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh
if [ -f .env ]; then set -a; . ./.env; set +a; fi

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
FALLBACK_LOG="/tmp/session-fallback.log"
CONFIG_FALLBACK_LOG="/tmp/session-config-fallback.log"
REF_SESSION_PORT=18090
RUST_SESSION_PORT=18088
TMP_CONFIG="$PWD/logs/.session-config-$$"
mkdir -p "$TMP_CONFIG"
REF_CTR=""
INSTALLED_CONFIG=0
CONFIG_PROXY_HEADERS=0

BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  # A four-digit port keeps absolute redirect URLs the same length as :8080 before normalisation.
  (PORT=8088 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/session-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:8088/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:8088"
fi
cleanup() {
  kill_own target/debug/run-original-stack
  [ -z "$REF_CTR" ] || docker rm -f "$REF_CTR" >/dev/null 2>&1 || true
  [ "$INSTALLED_CONFIG" = 0 ] || $COMPOSE exec -T airflow-apiserver rm -f /opt/airflow/webserver_config.py >/dev/null 2>&1 || true
  rm -rf "$TMP_CONFIG"
}
trap cleanup EXIT

# Normalise only the values that are random or host-local between the reference and the front door.
normalise() {
  sed -E \
    -e 's/expires=[^;]+/expires=<date>/Ig' \
    -e 's/(_token=)[A-Za-z0-9._-]+/\1<jwt>/g' \
    -e 's/(session=)[^;[:space:]]+/\1<sid>/g' \
    -e 's#localhost:18090#localhost:<port>#g' \
    -e 's#localhost:18088#localhost:<port>#g' \
    -e 's#localhost:8088#localhost:<port>#g' \
    -e 's#localhost:8080#localhost:<port>#g' \
    -e 's#localhost%3A18088#localhost%3A<port>#g' \
    -e 's#localhost%3A8088#localhost%3A<port>#g' \
    -e 's#localhost%3A8080#localhost%3A<port>#g' \
    -e 's/(etag:[[:space:]]*(w\/)?)"[0-9]+(\.[0-9]+)?-/\1"<mtime>-/' \
    -e 's/^last-modified: [A-Za-z]{3}, [0-9]{2} [A-Za-z]{3} [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} [Gg][Mm][Tt]$/last-modified: <http-date>/'
}

normalise_html() {
  sed -E 's/(name="csrf_token" type="hidden" value=")[^"]+/\1<csrf>/' "$1" | normalise
}

sha_of() { shasum -a 256 | cut -d' ' -f1; }

dump_headers() {
  tr -d '\r' < "$1" \
    | awk 'BEGIN { IGNORECASE=1 }
           /^HTTP\// { print tolower($0); next }
           /^[A-Za-z-]+:/ { print tolower($0) }' \
    | grep -vE '^(date|server):' \
    | normalise \
    | sort
}

next_probe() {
  local label="$1" next="$2" status
  echo "### next $label"
  status="$(curl -sS -o /tmp/session-body.json -D /tmp/session-headers \
    -w '%{http_code}' -G --data-urlencode "next=$next" "$BASE/api/v2/auth/login")"
  tr -d '\r' < /tmp/session-headers | grep -iE '^location:' || true
  printf 'status=%s\n' "$status"
  cat /tmp/session-body.json
  echo
}

wait_http() {
  local url="$1" code=""
  for _ in $(seq 1 120); do
    code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "$url" || true)
    [ "$code" = "200" ] && return 0
    sleep 1
  done
  return 1
}

session_network() {
  local net
  net=$(docker inspect --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' \
    "$($COMPOSE ps -q airflow-apiserver)" 2>/dev/null || true)
  echo "${net:-airflow-original_default}"
}

start_config_ref() {
  local ws_config="${1:-}" extra_name="${2:-}" extra_value="${3:-}" proxy_headers="${4:-0}"
  [ -z "$REF_CTR" ] || docker rm -f "$REF_CTR" >/dev/null 2>&1 || true
  REF_CTR="airflow-session-ref-$$"
  set -- -d --name "$REF_CTR" --network "$(session_network)" \
    -p "127.0.0.1:$REF_SESSION_PORT:8080" \
    -v "$PWD/config:/opt/airflow/config:ro" \
    -e AIRFLOW_CONFIG=/opt/airflow/config/airflow.cfg \
    -e AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@postgres/airflow \
    -e "AIRFLOW__API_AUTH__JWT_SECRET=${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}" \
    -e "AIRFLOW__API_AUTH__JWT_ISSUER=${AIRFLOW__API_AUTH__JWT_ISSUER:-airflow}" \
    -e "AIRFLOW__CORE__FERNET_KEY=${FERNET_KEY:-${AIRFLOW__CORE__FERNET_KEY:-}}" \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
    -e AIRFLOW__CORE__EXECUTOR=CeleryExecutor \
    -e AIRFLOW__CELERY__BROKER_URL=redis://:@redis:6379/0 \
    -e AIRFLOW__CELERY__RESULT_BACKEND=db+postgresql+psycopg://airflow:airflow@postgres/airflow
  [ -z "$ws_config" ] || set -- "$@" -v "$ws_config:/opt/airflow/webserver_config.py:ro"
  [ -z "$extra_name" ] || set -- "$@" -e "$extra_name=$extra_value"
  local command="exec airflow api-server --workers 1"
  [ "$proxy_headers" = 1 ] && command="$command --proxy-headers"
  set -- "$@" --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c "$command"
  docker run "$@" >/dev/null
  if ! wait_http "http://localhost:$REF_SESSION_PORT/api/v2/version"; then
    echo "session config reference failed to start" >&2
    docker logs --tail 30 "$REF_CTR" >&2 || true
    exit 1
  fi
}

start_config_rust() {
  kill_own target/debug/run-original-stack 2>/dev/null || true
  rm -f "$CONFIG_FALLBACK_LOG"
  local rust_args=""
  [ "$CONFIG_PROXY_HEADERS" = 1 ] && rust_args="--proxy-headers"
  (
    env PORT="$RUST_SESSION_PORT" AIRFLOW__RUST_UI__MODE=react \
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:15432/airflow" \
      RUST_FALLBACK_LOG="$CONFIG_FALLBACK_LOG" \
      RUST_ORIGINAL_COMMAND=".venv/bin/python scripts/port-forward.py {port} 127.0.0.1 $REF_SESSION_PORT" \
      "$@" \
      sh scripts/run-rust-server.sh $rust_args > /tmp/session-config-front.log 2>&1 &
  )
  if ! wait_http "http://localhost:$RUST_SESSION_PORT/api/v2/version"; then
    echo "session config front door failed to start" >&2
    cat /tmp/session-config-front.log >&2 || true
    exit 1
  fi
}

install_webserver_config() {
  if ! $COMPOSE exec -T airflow-apiserver sh -c 'cat > /opt/airflow/webserver_config.py' < "$1"; then
    echo "cannot install webserver_config.py in the reference container" >&2
    exit 1
  fi
  INSTALLED_CONFIG=1
}

remove_webserver_config() {
  $COMPOSE exec -T airflow-apiserver rm -f /opt/airflow/webserver_config.py >/dev/null 2>&1 || true
  INSTALLED_CONFIG=0
}

config_probe_trusted() {
  local base="$1" hdr="$TMP_CONFIG/trusted-hdr" body="$TMP_CONFIG/trusted-body" jar="$TMP_CONFIG/trusted-jar"
  echo '### trusted login no slash'
  curl -sS -o /dev/null -D "$hdr" -H 'Host: proxy.example:8443' -H 'X-Forwarded-Proto: https' \
    -H 'X-Forwarded-For: 203.0.113.5' "$base/auth/login?next=%2Fui%2F"
  tr -d '\r' < "$hdr" | grep -iE '^HTTP|^location' | normalise
  echo '### trusted login page'
  rm -f "$jar"
  curl -sS -D "$hdr" -c "$jar" -o "$body" -H 'Host: proxy.example:8443' \
    -H 'X-Forwarded-Proto: https' -H 'X-Forwarded-For: 203.0.113.5' \
    "$base/auth/login/?next=%2Fui%2F"
  dump_headers "$hdr"
  normalise_html "$body" > "$body.norm"
  printf 'html-bytes=%s html-sha256=%s\n' "$(wc -c < "$body.norm" | tr -d ' ')" "$(sha_of < "$body.norm")"
  local csrf
  csrf=$(grep -oE 'name="csrf_token"[^>]*value="[^"]+"' "$body" | head -1 | sed -E 's/.*value="([^"]+)"/\1/')
  echo '### trusted login no referer'
  curl -sS -D "$hdr" -o "$body" -b "$jar" -H 'Host: proxy.example:8443' \
    -H 'X-Forwarded-Proto: https' -H 'X-Forwarded-For: 203.0.113.5' \
    -X POST "$base/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=airflow' \
    --data-urlencode "csrf_token=$csrf"
  dump_headers "$hdr"
  printf 'body=%s\n' "$(cat "$body")"
  echo '### trusted login wrong referer'
  curl -sS -D "$hdr" -o "$body" -b "$jar" -H 'Host: proxy.example:8443' \
    -H 'X-Forwarded-Proto: https' -H 'X-Forwarded-For: 203.0.113.5' \
    -H 'Referer: https://evil.example/' \
    -X POST "$base/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=airflow' \
    --data-urlencode "csrf_token=$csrf"
  dump_headers "$hdr"
  printf 'body=%s\n' "$(cat "$body")"
  echo '### trusted login referer'
  curl -sS -D "$hdr" -o "$body" -b "$jar" -c "$jar" -H 'Host: proxy.example:8443' \
    -H 'X-Forwarded-Proto: https' -H 'X-Forwarded-For: 203.0.113.5' \
    -H 'Referer: https://proxy.example:8443/auth/login/' \
    -X POST "$base/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=airflow' \
    --data-urlencode "csrf_token=$csrf"
  dump_headers "$hdr"
  printf 'body-bytes=%s body-sha256=%s\n' "$(wc -c < "$body" | tr -d ' ')" \
    "$(normalise < "$body" | sha_of)"
  echo '### trusted api logout'
  curl -sS -o /dev/null -D - -H 'Host: proxy.example:8443' -H 'X-Forwarded-Proto: https' \
    -H 'X-Forwarded-For: 203.0.113.5' "$base/api/v2/auth/logout" \
    | grep -iE '^HTTP|^location|^set-cookie' | normalise
  echo '### trusted fab logout'
  curl -sS -o /dev/null -D - -H 'Host: proxy.example:8443' -H 'X-Forwarded-Proto: https' \
    -H 'X-Forwarded-For: 203.0.113.5' "$base/auth/logout" \
    | grep -iE '^HTTP|^location|^set-cookie' | normalise
  echo '### trusted fallback users'
  curl -sS -D "$hdr" -o "$body" -H 'Host: proxy.example:8443' \
    -H 'X-Forwarded-Proto: https' -H 'X-Forwarded-For: 203.0.113.5' \
    "$base/auth/users/list/"
  dump_headers "$hdr"
  printf 'body-bytes=%s body-sha256=%s\n' "$(wc -c < "$body" | tr -d ' ')" \
    "$(normalise < "$body" | sha_of)"
}

config_probe_untrusted() {
  local base="$1" hdr="$TMP_CONFIG/untrusted-hdr" body="$TMP_CONFIG/untrusted-body" jar="$TMP_CONFIG/untrusted-jar"
  echo '### untrusted login no slash'
  curl -sS -o /dev/null -D "$hdr" -H 'Host: proxy.example:8443' -H 'X-Forwarded-Proto: https' \
    -H 'X-Forwarded-For: 203.0.113.5' "$base/auth/login?next=%2Fui%2F"
  tr -d '\r' < "$hdr" | grep -iE '^HTTP|^location' | normalise
  echo '### untrusted api logout'
  curl -sS -o /dev/null -D - -H 'Host: proxy.example:8443' -H 'X-Forwarded-Proto: https' \
    -H 'X-Forwarded-For: 203.0.113.5' "$base/api/v2/auth/logout" \
    | grep -iE '^HTTP|^location|^set-cookie' | normalise
  echo '### untrusted login page'
  rm -f "$jar"
  curl -sS -D "$hdr" -c "$jar" -o "$body" -H 'Host: proxy.example:8443' \
    -H 'X-Forwarded-Proto: https' -H 'X-Forwarded-For: 203.0.113.5' \
    "$base/auth/login/?next=%2Fui%2F"
  dump_headers "$hdr"
  normalise_html "$body" > "$body.norm"
  printf 'html-bytes=%s html-sha256=%s\n' "$(wc -c < "$body.norm" | tr -d ' ')" "$(sha_of < "$body.norm")"
  local csrf
  csrf=$(grep -oE 'name="csrf_token"[^>]*value="[^"]+"' "$body" | head -1 | sed -E 's/.*value="([^"]+)"/\1/')
  echo '### untrusted rate spoof'
  for i in 1 2 3 4 5; do
    code=$(curl -sS -o /dev/null -D "$hdr" -w '%{http_code}' -b "$jar" -c "$jar" \
      -H 'Host: proxy.example:8443' -H 'X-Forwarded-Proto: https' \
      -H "X-Forwarded-For: 198.51.100.$i" \
      -X POST "$base/auth/login/?next=%2Fui%2F" \
      --data-urlencode 'username=airflow' --data-urlencode 'password=wrong' \
      --data-urlencode "csrf_token=$csrf")
    location=$(tr -d '\r' < "$hdr" | grep -iE '^location:' | sed -E 's/^[^:]+:[[:space:]]*//I')
    printf 'attempt%s=%s location=%s\n' "$i" "$code" "$location"
  done
  echo '### untrusted spoof limit'
  curl -sS -D "$hdr" -o "$body" -w 'status=%{http_code}\n' -b "$jar" \
    -H 'Host: proxy.example:8443' -H 'X-Forwarded-Proto: https' \
    -H 'X-Forwarded-For: 203.0.113.99' \
    -X POST "$base/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=wrong' \
    --data-urlencode "csrf_token=$csrf"
  dump_headers "$hdr"
  printf 'body=%s\n' "$(cat "$body")"
}

config_probe_proxyfix() {
  local base="$1" hdr="$TMP_CONFIG/proxyfix-hdr" body="$TMP_CONFIG/proxyfix-body" jar="$TMP_CONFIG/proxyfix-jar"
  echo '### proxyfix login no slash'
  curl -sS -o /dev/null -D "$hdr" -H 'Host: internal:8080' \
    -H 'X-Forwarded-Host: proxy.example' -H 'X-Forwarded-Port: 8443' \
    -H 'X-Forwarded-Proto: https' -H 'X-Forwarded-For: 203.0.113.5' \
    "$base/auth/login?next=%2Fui%2F"
  tr -d '\r' < "$hdr" | grep -iE '^HTTP|^location' | normalise
  echo '### proxyfix host and port only'
  curl -sS -o /dev/null -D "$hdr" -H 'Host: internal:8080' \
    -H 'X-Forwarded-Port: 8443' -H 'X-Forwarded-Proto: https' \
    -H 'X-Forwarded-For: 203.0.113.5' "$base/auth/login?next=%2Fui%2F"
  tr -d '\r' < "$hdr" | grep -iE '^HTTP|^location' | normalise
  echo '### proxyfix login page'
  rm -f "$jar"
  curl -sS -D "$hdr" -c "$jar" -o "$body" -H 'Host: internal:8080' \
    -H 'X-Forwarded-Host: proxy.example' -H 'X-Forwarded-Port: 8443' \
    -H 'X-Forwarded-Proto: https' -H 'X-Forwarded-For: 203.0.113.5' \
    "$base/auth/login/?next=%2Fui%2F"
  dump_headers "$hdr"
  normalise_html "$body" > "$body.norm"
  printf 'html-bytes=%s html-sha256=%s\n' "$(wc -c < "$body.norm" | tr -d ' ')" "$(sha_of < "$body.norm")"
  local csrf
  csrf=$(grep -oE 'name="csrf_token"[^>]*value="[^"]+"' "$body" | head -1 | sed -E 's/.*value="([^"]+)"/\1/')
  echo '### proxyfix login referer'
  curl -sS -D "$hdr" -o "$body" -b "$jar" -c "$jar" -H 'Host: internal:8080' \
    -H 'X-Forwarded-Host: proxy.example' -H 'X-Forwarded-Port: 8443' \
    -H 'X-Forwarded-Proto: https' -H 'X-Forwarded-For: 203.0.113.5' \
    -H 'Referer: https://proxy.example:8443/auth/login/' \
    -X POST "$base/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=airflow' \
    --data-urlencode "csrf_token=$csrf"
  dump_headers "$hdr"
  printf 'body-bytes=%s body-sha256=%s\n' "$(wc -c < "$body" | tr -d ' ')" \
    "$(normalise < "$body" | sha_of)"
}

config_probe_secret() {
  local base="$1" hdr="$TMP_CONFIG/secret-hdr" body="$TMP_CONFIG/secret-body" jar="$TMP_CONFIG/secret-jar"
  echo '### secret login page'
  rm -f "$jar"
  curl -sS -D "$hdr" -c "$jar" -o "$body" "$base/auth/login/?next=%2Fui%2F"
  dump_headers "$hdr"
  normalise_html "$body" > "$body.norm"
  printf 'html-bytes=%s html-sha256=%s\n' "$(wc -c < "$body.norm" | tr -d ' ')" "$(sha_of < "$body.norm")"
  local csrf
  csrf=$(grep -oE 'name="csrf_token"[^>]*value="[^"]+"' "$body" | head -1 | sed -E 's/.*value="([^"]+)"/\1/')
  echo '### secret form login'
  curl -sS -D "$hdr" -o "$body" -b "$jar" -c "$jar" \
    -X POST "$base/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=airflow' \
    --data-urlencode "csrf_token=$csrf"
  dump_headers "$hdr"
  printf 'body-bytes=%s body-sha256=%s\n' "$(wc -c < "$body" | tr -d ' ')" \
    "$(normalise < "$body" | sha_of)"
}

config_case() {
  local label="$1" kind="$2" ws_config="$3" extra_name="$4" extra_value="$5" proxy_headers="$6" probe="$7"
  echo "### config $label"
  start_config_ref "$ws_config" "$extra_name" "$extra_value" "$proxy_headers"
  if [ "$MODE" = "--rust" ]; then
    [ -z "$ws_config" ] || install_webserver_config "$ws_config"
    CONFIG_PROXY_HEADERS="$proxy_headers"
    if [ -n "$extra_name" ]; then
      start_config_rust "$extra_name=$extra_value"
    else
      start_config_rust
    fi
    "$probe" "http://localhost:$RUST_SESSION_PORT"
    case "$kind" in
      fallback)
        if ! grep -Eq '^(GET|POST) /auth/login' "$CONFIG_FALLBACK_LOG" 2>/dev/null; then
          echo "config $label did not fall back to the original" >&2
          cat "$CONFIG_FALLBACK_LOG" >&2 2>/dev/null || true
          exit 1
        fi
        ;;
      native)
        if grep -Eq '^(GET|POST) /auth/login' "$CONFIG_FALLBACK_LOG" 2>/dev/null; then
          echo "config $label unexpectedly fell back" >&2
          cat "$CONFIG_FALLBACK_LOG" >&2
          exit 1
        fi
        ;;
    esac
    remove_webserver_config
    kill_own target/debug/run-original-stack 2>/dev/null || true
  else
    "$probe" "http://localhost:$REF_SESSION_PORT"
  fi
  docker rm -f "$REF_CTR" >/dev/null 2>&1 || true
  REF_CTR=""
  rm -f "$CONFIG_FALLBACK_LOG"
}

metadata_fab_supported() {
  local b64 output
  b64=$(base64 < scripts/metadata_child.py | tr -d '\n')
  if [ -n "${1:-}" ]; then
    output=$(printf '{"mode":"snapshot"}' | $COMPOSE exec -T -e "$1" airflow-apiserver \
      python3 -c "import base64;exec(base64.b64decode('$b64'))" 2>/dev/null | tail -n 1)
  else
    output=$(printf '{"mode":"snapshot"}' | $COMPOSE exec -T airflow-apiserver \
      python3 -c "import base64;exec(base64.b64decode('$b64'))" 2>/dev/null | tail -n 1)
  fi
  printf '%s' "$output" | python3 -c 'import json,sys; d=json.load(sys.stdin); f=d.get("fab_login") or {}; print("true" if f.get("supported") else "false")'
}

metadata_gate_cases() {
  local dir="$TMP_CONFIG" name expected result file
  cat > "$dir/safe.py" <<'PY'
AUTH_TYPE = 1
AUTH_USER_REGISTRATION = False
BABEL_DEFAULT_LOCALE = "en"
WTF_CSRF_TIME_LIMIT = None
SESSION_COOKIE_NAME = "session"
AUTH_RATE_LIMITED = True
AUTH_RATE_LIMIT = "5 per 40 second"
PY
  cat > "$dir/secret.py" <<'PY'
SECRET_KEY = "changed-session-secret"
PY
  cat > "$dir/csrf-secret.py" <<'PY'
WTF_CSRF_SECRET_KEY = "changed-csrf-secret"
PY
  cat > "$dir/ratelimit.py" <<'PY'
RATELIMIT_STORAGE_URI = "redis://redis:6379/0"
RATELIMIT_KEY_FUNC = lambda: "client"
RATELIMIT_KEY_PREFIX = "prefix"
RATELIMIT_STRATEGY = "moving-window"
RATELIMIT_SWALLOW_ERRORS = True
RATELIMIT_DEFAULT = "10 per minute"
RATELIMIT_APPLICATION = "10 per minute"
PY
  cat > "$dir/session.py" <<'PY'
SESSION_COOKIE_DOMAIN = ".example.com"
SESSION_COOKIE_PARTITIONED = True
PY
  cat > "$dir/views.py" <<'PY'
FAB_INDEX_VIEW = "custom.index"
FAB_BASE_TEMPLATE = "custom_base.html"
PY
  cat > "$dir/hooks.py" <<'PY'
from flask import current_app
@current_app.before_request
def custom_before():
    return None
@current_app.after_request
def custom_after(response):
    return response
PY
  cat > "$dir/mutators.py" <<'PY'
from flask import current_app
current_app.jinja_env.filters["custom"] = lambda value: value
current_app.template_folder = "custom_templates"
PY
  for pair in safe:true secret:false csrf-secret:false ratelimit:false session:false views:false hooks:false mutators:false; do
    name=${pair%%:*}
    expected=${pair##*:}
    file="$dir/$name.py"
    install_webserver_config "$file"
    result=$(metadata_fab_supported)
    remove_webserver_config
    echo "### config gate $name supported=$result"
    if [ "$result" != "$expected" ]; then
      echo "config gate $name expected $expected got $result" >&2
      exit 1
    fi
  done
  result=$(metadata_fab_supported "AIRFLOW__FAB__ENABLE_PROXY_FIX=True")
  echo "### config gate enable-proxy-fix supported=$result"
  if [ "$result" != "false" ]; then
    echo "config gate enable-proxy-fix expected false got $result" >&2
    exit 1
  fi
}

sh scripts/db-reset.sh >/dev/null
{
  echo '### login redirect'
  curl -sS -o /dev/null -D - "$BASE/api/v2/auth/login?next=%2Fui%2F" | grep -iE '^HTTP|^location'
  echo '### login redirect without next'
  curl -sS -o /dev/null -D - "$BASE/api/v2/auth/login" | grep -iE '^HTTP|^location'
  echo '### unsafe next'
  curl -sS -o /tmp/session-body.json -w 'status=%{http_code}\n' "$BASE/api/v2/auth/login?next=https%3A%2F%2Fevil.example%2F"
  cat /tmp/session-body.json
  echo
  next_probe double-slash '//evil.example/'
  next_probe triple-slash 'https:///evil.example/'
  next_probe scheme-backslashes 'https:\\evil.example'
  next_probe encoded-authority 'https://requesting_server_base_url.com%5C@evil.example'
  next_probe raw-authority 'https://requesting_server_base_url.com\@evil.example'
  next_probe encoded-triple-slash 'https%3A%2F%2F%2Fevil.example'
  next_probe allowed-backslash '\ui/dags'
  next_probe query-only '?next=/ui/'
  next_probe empty ''
  echo '### logout'
  # Normalise the cookie's expires date; the rest of the header is the contract.
  curl -sS -o /dev/null -D - "$BASE/api/v2/auth/logout" \
    | grep -iE '^HTTP|^location|^set-cookie' | normalise

  echo '### login page'
  rm -f /tmp/session-cookies.txt
  curl -sS -D /tmp/session-headers -c /tmp/session-cookies.txt \
    -o /tmp/session-form.html "$BASE/auth/login/?next=%2Fui%2F"
  dump_headers /tmp/session-headers
  normalise_html /tmp/session-form.html > /tmp/session-form.norm
  printf 'html-bytes=%s html-sha256=%s\n' "$(wc -c < /tmp/session-form.norm | tr -d ' ')" \
    "$(sha_of < /tmp/session-form.norm)"
  CSRF=$(grep -oE 'name="csrf_token"[^>]*value="[^"]+"' /tmp/session-form.html | head -1 | sed -E 's/.*value="([^"]+)"/\1/')
  printf 'csrf=%s loginbox=%s\n' "$([ -n "$CSRF" ] && echo present || echo missing)" \
    "$(grep -q 'id="loginbox"' /tmp/session-form.html && echo present || echo missing)"

  echo '### login csrf missing'
  curl -sS -D /tmp/session-headers -o /tmp/session-body -b /tmp/session-cookies.txt \
    -X POST "$BASE/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=airflow'
  dump_headers /tmp/session-headers
  printf 'body=%s\n' "$(cat /tmp/session-body)"

  echo '### login csrf invalid'
  curl -sS -D /tmp/session-headers -o /tmp/session-body -b /tmp/session-cookies.txt \
    -X POST "$BASE/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=airflow' \
    --data-urlencode 'csrf_token=bad'
  dump_headers /tmp/session-headers
  printf 'body=%s\n' "$(cat /tmp/session-body)"

  echo '### login form errors'
  curl -sS -D /tmp/session-headers -o /tmp/session-errors.html -b /tmp/session-cookies.txt \
    -X POST "$BASE/auth/login/" \
    --data-urlencode 'username=' --data-urlencode 'password=wrong' \
    --data-urlencode "csrf_token=$CSRF"
  dump_headers /tmp/session-headers
  normalise_html /tmp/session-errors.html > /tmp/session-errors.norm
  printf 'html-bytes=%s html-sha256=%s\n' "$(wc -c < /tmp/session-errors.norm | tr -d ' ')" \
    "$(sha_of < /tmp/session-errors.norm)"
  grep -o 'This field is required\.' /tmp/session-errors.html | head -1 || true

  echo '### login wrong password'
  # An unsafe next falls back to the FAB index; the failed login redirects to the login form.
  curl -sS -D /tmp/session-headers -o /tmp/session-body -b /tmp/session-cookies.txt \
    -X POST "$BASE/auth/login/?next=https%3A%2F%2Fevil.example%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=wrong' \
    --data-urlencode "csrf_token=$CSRF"
  dump_headers /tmp/session-headers | normalise
  cat /tmp/session-body
  grep -oE '^location: .*' /tmp/session-headers | tr -d '\r' | normalise
  echo
  curl -sS -D /tmp/session-headers -o /tmp/session-flash.html -b /tmp/session-cookies.txt \
    "$BASE/auth/login/?next=%2Fauth%2F"
  dump_headers /tmp/session-headers
  normalise_html /tmp/session-flash.html > /tmp/session-flash.norm
  printf 'html-bytes=%s html-sha256=%s\n' "$(wc -c < /tmp/session-flash.norm | tr -d ' ')" \
    "$(sha_of < /tmp/session-flash.norm)"
  grep -o 'Invalid login\. Please try again\.' /tmp/session-flash.html | head -1 || true

  echo '### form login'
  curl -sS -b /tmp/session-cookies.txt -c /tmp/session-cookies.txt \
    -o /tmp/session-form2.html "$BASE/auth/login/?next=%2Fui%2F"
  CSRF=$(grep -oE 'name="csrf_token"[^>]*value="[^"]+"' /tmp/session-form2.html | head -1 | sed -E 's/.*value="([^"]+)"/\1/')
  printf 'csrf=%s\n' "$([ -n "$CSRF" ] && echo present || echo missing)"
  curl -sS -D /tmp/session-headers -o /tmp/session-login-body \
    -b /tmp/session-cookies.txt -c /tmp/session-cookies.txt \
    -X POST "$BASE/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=airflow' \
    --data-urlencode "csrf_token=$CSRF" --data-urlencode 'next=/ui/'
  dump_headers /tmp/session-headers
  printf 'body-bytes=%s body-sha256=%s\n' "$(wc -c < /tmp/session-login-body | tr -d ' ')" \
    "$(normalise < /tmp/session-login-body | sha_of)"
  TOKEN=$(grep -oE '_token[[:space:]]+[^[:space:]]+' /tmp/session-cookies.txt | awk '{print $2}')
  SESSION_AFTER_LOGIN=$(grep -oE 'session[[:space:]]+[^[:space:]]+' /tmp/session-cookies.txt | awk '{print $2}')
  echo '### cookie auth'
  printf 'cookie=%s native=%s original=%s\n' "$([ -n "$TOKEN" ] && echo present || echo missing)" \
    "$(curl -sS -o /dev/null -w '%{http_code}' -H "Cookie: _token=$TOKEN" "$BASE/api/v2/version")" \
    "$(curl -sS -o /dev/null -w '%{http_code}' -H "Cookie: _token=$TOKEN" http://localhost:8080/api/v2/version)"
  echo '### me'
  curl -sS -H "Cookie: _token=$TOKEN" "$BASE/ui/auth/me"
  echo
  echo '### menus'
  curl -sS -H "Cookie: _token=$TOKEN" "$BASE/ui/auth/menus" \
    | .venv/bin/python -c 'import json,sys; d=json.load(sys.stdin); print(sorted(d.get("authorized_menu_items", [])), len(d.get("extra_menu_items", [])))'
  echo '### ui token'
  for kind in api cli; do
    printf '%s ' "$kind"
    curl -sS -X POST -H "Cookie: _token=$TOKEN" -H 'Content-Type: application/json' \
      -d "{\"token_type\":\"$kind\"}" "$BASE/ui/auth/token" \
      | .venv/bin/python -c 'import json,sys; d=json.load(sys.stdin); print(d.get("token_type"), d.get("expires_in_seconds"), "token" if d.get("access_token") else "no-token")'
  done

  echo '### authenticated login redirect'
  curl -sS -D /tmp/session-headers -o /tmp/session-body -b /tmp/session-cookies.txt \
    "$BASE/auth/login/?next=%2Fui%2F"
  dump_headers /tmp/session-headers
  printf 'body-bytes=%s body-sha256=%s\n' "$(wc -c < /tmp/session-body | tr -d ' ')" \
    "$(normalise < /tmp/session-body | sha_of)"
  echo '### authenticated unsafe next'
  curl -sS -D /tmp/session-headers -o /tmp/session-body -b /tmp/session-cookies.txt \
    "$BASE/auth/login/?next=https%3A%2F%2Fevil.example%2F"
  dump_headers /tmp/session-headers
  printf 'body-bytes=%s body-sha256=%s\n' "$(wc -c < /tmp/session-body | tr -d ' ')" \
    "$(normalise < /tmp/session-body | sha_of)"

  echo '### fab logout'
  curl -sS -D /tmp/session-headers -o /tmp/session-logout-body -b /tmp/session-cookies.txt \
    -c /tmp/session-cookies.txt "$BASE/auth/logout"
  dump_headers /tmp/session-headers
  printf 'body-bytes=%s\n' "$(wc -c < /tmp/session-logout-body | tr -d ' ')"
  curl -sS -D /tmp/session-headers -o /tmp/session-body -b /tmp/session-cookies.txt \
    -c /tmp/session-cookies.txt "$BASE/auth/logout/"
  dump_headers /tmp/session-headers
  printf 'body-bytes=%s body-sha256=%s\n' "$(wc -c < /tmp/session-body | tr -d ' ')" \
    "$(normalise < /tmp/session-body | sha_of)"
  printf 'jar-token=%s jar-session=%s\n' \
    "$(grep -q '_token' /tmp/session-cookies.txt && echo present || echo absent)" \
    "$(grep -q $'\tsession\t' /tmp/session-cookies.txt && echo present || echo absent)"
  printf 'token-after-fab-logout=%s\n' \
    "$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "$BASE/ui/auth/me")"
  printf 'cookie-after-fab-logout=%s\n' \
    "$(curl -sS -o /dev/null -w '%{http_code}' -b /tmp/session-cookies.txt "$BASE/ui/auth/me")"
  echo '### old session invalidated'
  curl -sS -D /tmp/session-headers -o /tmp/session-old-session.html \
    -H "Cookie: session=$SESSION_AFTER_LOGIN" "$BASE/auth/login/?next=%2Fui%2F"
  head -1 /tmp/session-headers | tr -d '\r' | awk '{ print "status=" $2 }'
  normalise_html /tmp/session-old-session.html > /tmp/session-old-session.norm
  printf 'html-bytes=%s html-sha256=%s\n' "$(wc -c < /tmp/session-old-session.norm | tr -d ' ')" \
    "$(sha_of < /tmp/session-old-session.norm)"

  echo '### fab static assets'
  for path in /auth/static/pin_32.png \
    /auth/static/appbuilder/css/bootstrap.min.css \
    /auth/static/dist/main.a6150ce6ec0f36ec794e.css \
    /auth/static/dist/manifest.json \
    /auth/static/appbuilder/css/webfonts/fa-solid-900.woff2 \
    /auth/static/nope /auth/static/../apache/airflow/config \
    /auth/static/appbuilder/../../__init__.py; do
    curl -sS -D /tmp/session-headers -o /tmp/session-asset \
      "$BASE$path" >/dev/null
    echo "path=$path"
    dump_headers /tmp/session-headers
    printf 'asset-bytes=%s asset-sha256=%s\n' "$(wc -c < /tmp/session-asset | tr -d ' ')" \
      "$(sha_of < /tmp/session-asset)"
  done

  echo '### multipart login'
  rm -f /tmp/session-mp-cookies.txt
  curl -sS -D /tmp/session-headers -c /tmp/session-mp-cookies.txt \
    -o /tmp/session-mp-form.html "$BASE/auth/login/?next=%2Fui%2F"
  MCSRF=$(grep -oE 'name="csrf_token"[^>]*value="[^"]+"' /tmp/session-mp-form.html | head -1 | sed -E 's/.*value="([^"]+)"/\1/')
  curl -sS -D /tmp/session-headers -o /tmp/session-body \
    -b /tmp/session-mp-cookies.txt -c /tmp/session-mp-cookies.txt \
    -X POST "$BASE/auth/login/?next=%2Fui%2F" \
    -F "csrf_token=$MCSRF" -F 'username=airflow' -F 'password=airflow' -F 'next=/ui/'
  dump_headers /tmp/session-headers
  printf 'body-bytes=%s body-sha256=%s\n' "$(wc -c < /tmp/session-body | tr -d ' ')" \
    "$(normalise < /tmp/session-body | sha_of)"
  printf 'token-cookie=%s\n' "$(grep -q '_token' /tmp/session-mp-cookies.txt && echo present || echo missing)"
} > /tmp/session-out.txt

if [ "$MODE" = "--rust" ]; then
  if grep -Eq '^[A-Z]+ /auth/(login|logout|static)' "$FALLBACK_LOG"; then
    echo "FAB login/logout/static routes fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
  kill_own target/debug/run-original-stack
fi

cat > "$TMP_CONFIG/secret-webserver.py" <<'PY'
SECRET_KEY = "changed-session-secret"
PY

{
  metadata_gate_cases
  config_case 'proxy headers trusted' native '' FORWARDED_ALLOW_IPS '*' 1 config_probe_trusted
  config_case 'proxy headers untrusted' native '' FORWARDED_ALLOW_IPS '192.0.2.1' 1 config_probe_untrusted
  config_case 'enable proxy fix' fallback '' AIRFLOW__FAB__ENABLE_PROXY_FIX 'True' 0 config_probe_proxyfix
  config_case 'changed secret key' fallback "$TMP_CONFIG/secret-webserver.py" '' '' 0 config_probe_secret
} >> /tmp/session-out.txt
cat /tmp/session-out.txt
