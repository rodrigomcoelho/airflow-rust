#!/usr/bin/env bash
# FAB login: the original api-server and the front door must answer the same token request, the
# same failures, the same auth statistics, and the token minted by one must be accepted by the other.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
FALLBACK_LOG="/tmp/auth-fallback.log"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/auth-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() {
  kill_own target/debug/run-original-stack
}
trap cleanup EXIT

login() {
  local label="$1" body="$2"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/auth-body.json -w 'status=%{http_code}\n' -X POST \
    -H 'Content-Type: application/json' -d "$body" "$BASE/auth/token"
  # The token itself is random; compare the claims it carries.
  .venv/bin/python - <<'PY'
import base64, json
try:
    data = json.load(open('/tmp/auth-body.json'))
except Exception:
    print(open('/tmp/auth-body.json').read()[:200])
else:
    token = data.get('access_token')
    if not token:
        print(json.dumps(data, sort_keys=True))
    else:
        payload = token.split('.')[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4)))
        for field in ('jti', 'exp', 'iat', 'nbf'):
            claims.pop(field, None)
        print(json.dumps(claims, sort_keys=True))
PY
}

sh scripts/db-reset.sh >/dev/null
{
  login "username" '{"username":"airflow","password":"airflow"}'
  login "email" '{"username":"airflowadmin@example.com","password":"airflow"}'
  login "wrong" '{"username":"airflow","password":"wrong"}'
  login "missing" '{"username":"airflow"}'
  echo '### stats'
  psql_q "select coalesce(login_count, 0) || '|' || coalesce(fail_login_count, 0)
            from ab_user where username = 'airflow'"
  echo '### interop'
  # The token this side minted must be accepted by the reference api-server.
  TOKEN=$(curl -sS -X POST -H 'Content-Type: application/json' \
    -d '{"username":"airflow","password":"airflow"}' "$BASE/auth/token" \
    | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
  printf 'token-on-original=%s\n' \
    "$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v2/version)"
} > /tmp/auth-out.txt
if [ "$MODE" = "--rust" ] && grep -Eq '^(GET|POST) /auth/token' "$FALLBACK_LOG"; then
  echo "FAB token login fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/auth-out.txt
