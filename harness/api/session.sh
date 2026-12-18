#!/usr/bin/env bash
# UI session: `/api/v2/auth/login` and `/api/v2/auth/logout` redirects, the login form, the
# `_token` cookie it sets, and the cookie being accepted as an API credential (also by the
# reference api-server).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/session-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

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
    | grep -iE '^HTTP|^location|^set-cookie' | sed -E 's/expires=[^;]+/expires=<date>/'
  echo '### form login'
  # The login page is FAB's HTML on the reference and ours on the port; only the facts both
  # answer are compared: the form carries a CSRF token, and the cookie it sets authenticates.
  curl -sS -b /tmp/session-cookies.txt -c /tmp/session-cookies.txt \
    -o /tmp/session-form.html "$BASE/auth/login/?next=%2Fui%2F"
  CSRF=$(grep -oE 'name="csrf_token"[^>]*value="[^"]+"' /tmp/session-form.html | head -1 | sed -E 's/.*value="([^"]+)"/\1/')
  printf 'csrf=%s\n' "$([ -n "$CSRF" ] && echo present || echo missing)"
  curl -sS -o /dev/null -b /tmp/session-cookies.txt -c /tmp/session-cookies.txt \
    -X POST "$BASE/auth/login/?next=%2Fui%2F" \
    --data-urlencode 'username=airflow' --data-urlencode 'password=airflow' \
    --data-urlencode "csrf_token=$CSRF" --data-urlencode 'next=/ui/'
  TOKEN=$(grep -oE '_token[[:space:]]+[^[:space:]]+' /tmp/session-cookies.txt | awk '{print $2}')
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
} > /tmp/session-out.txt
cat /tmp/session-out.txt
