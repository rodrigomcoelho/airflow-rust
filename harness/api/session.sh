#!/usr/bin/env bash
# UI session: `/api/v2/auth/login` and `/api/v2/auth/logout` redirects, the FAB login page
# (CSRF, form errors, flash, cookies, redirects), the native `/auth/static` assets, the login
# `/auth/logout` chain and its invalidation semantics, and the `_token` cookie being accepted as
# an API credential (also by the reference api-server). Every line is A/B identical.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
FALLBACK_LOG="/tmp/session-fallback.log"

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
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

# Normalise only the values that are random or host-local between the reference and the front door.
normalise() {
  sed -E \
    -e 's/expires=[^;]+/expires=<date>/Ig' \
    -e 's/(_token=)[A-Za-z0-9._-]+/\1<jwt>/g' \
    -e 's/(session=)[^;[:space:]]+/\1<sid>/g' \
    -e 's#localhost:18088#localhost:<port>#g' \
    -e 's#localhost:8088#localhost:<port>#g' \
    -e 's#localhost:8080#localhost:<port>#g' \
    -e 's#localhost%3A18088#localhost%3A<port>#g' \
    -e 's#localhost%3A8088#localhost%3A<port>#g' \
    -e 's#localhost%3A8080#localhost%3A<port>#g'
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
} > /tmp/session-out.txt

if [ "$MODE" = "--rust" ]; then
  if grep -Eq '^[A-Z]+ /auth/(login|logout|static)' "$FALLBACK_LOG"; then
    echo "FAB login/logout/static routes fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi
cat /tmp/session-out.txt
