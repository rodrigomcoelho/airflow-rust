#!/usr/bin/env bash
# The quick start from README.md, end to end. CI runs it in a fresh temp directory with the image
# built in the same run:
#
#   env QUICKSTART_DIR=/tmp/quickstart AIRFLOW_IMAGE_NAME=rust-airflow:quickstart bash scripts/quickstart.sh
#
# The README shows the same commands.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
COMPOSE_URL="${QUICKSTART_COMPOSE_URL:-https://raw.githubusercontent.com/rodrigomcoelho/airflow-rust/main/docker-compose.yaml}"
CANARY_URL="${QUICKSTART_CANARY_URL:-${COMPOSE_URL%/*}/dags/canary.py}"
WORKDIR="${QUICKSTART_DIR:-$(mktemp -d)}"
mkdir -p "$WORKDIR"
cd "$WORKDIR"

dump_logs() {
  echo "logs from $WORKDIR:" >&2
  docker compose ps >&2 || true
  docker compose logs --no-color >&2 || true
}

fail() {
  echo "$*" >&2
  dump_logs
  exit 1
}

trap 'status=$?; echo "quick start failed (exit $status)" >&2; dump_logs; exit $status' ERR

# 1. Fetch the compose file. Save it as docker-compose.yaml so `docker compose` finds it.
curl -Lfo docker-compose.yaml "$COMPOSE_URL"

# 2. Directories and .env.
mkdir -p ./dags ./logs ./plugins ./config
AIRFLOW_UID="${AIRFLOW_UID:-$(id -u)}"
cat > .env <<EOF
AIRFLOW_UID=$AIRFLOW_UID
FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')
AIRFLOW__API_AUTH__JWT_SECRET=$(openssl rand -hex 32)
AIRFLOW__CORE__LOAD_EXAMPLES=false
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow
EOF

# 3. The example DAG.
curl -Lfo dags/canary.py "$CANARY_URL"

# 4. Database, admin user and config/airflow.cfg.
docker compose up airflow-init
[ -s config/airflow.cfg ] || fail "config/airflow.cfg was not created"

# 5. Start the services and wait for the seven healthchecks.
docker compose up -d
healthy=0
for _ in $(seq 1 180); do
  healthy=$(docker compose ps --format '{{.Service}} {{.Health}}' | grep -c ' healthy' || true)
  healthy="${healthy:-0}"
  [ "$healthy" -eq 7 ] && break
  sleep 5
done
if [ "$healthy" -ne 7 ]; then
  fail "expected 7 healthy services, got $healthy"
fi
docker compose ps

# 6. Public health and a login token.
curl -fsS http://localhost:8080/api/v2/monitor/health >/dev/null
TOKEN=$(curl -fsS -X POST http://localhost:8080/auth/token \
  -H 'Content-Type: application/json' \
  -d '{"username":"airflow","password":"airflow"}' \
  | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
[ -n "$TOKEN" ] || fail "login did not return an access token"

# 7. The canary appears once the dag-processor parses the bundle.
for _ in $(seq 1 60); do
  if curl -fsS -H "Authorization: Bearer $TOKEN" \
    http://localhost:8080/api/v2/dags/canary >/dev/null 2>&1; then
    break
  fi
  sleep 5
done
curl -fsS -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v2/dags/canary >/dev/null

# 8. Unpause the canary and run it.
curl -fsS -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' http://localhost:8080/api/v2/dags/canary >/dev/null
curl -fsS -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"quickstart","logical_date":"2026-11-26T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/canary/dagRuns >/dev/null

state=""
for _ in $(seq 1 120); do
  state=$(curl -fsS -H "Authorization: Bearer $TOKEN" \
    http://localhost:8080/api/v2/dags/canary/dagRuns/quickstart 2>/dev/null \
    | sed -n 's/.*"state":"\([a-z_]*\)".*/\1/p' || true)
  case "$state" in success|failed) break ;; esac
  sleep 5
done
[ "$state" = success ] || fail "canary run ended in state '$state'"

# 9. The browser login flow: FAB page, CSRF, `_token` cookie and the SPA.
UI_NEXT="http://localhost:8080/"
LOGIN_STATUS=$(curl -s -o /dev/null -w '%{http_code}' --get \
  --data-urlencode "next=$UI_NEXT" http://localhost:8080/api/v2/auth/login)
[ "$LOGIN_STATUS" = 307 ] || fail "api login redirect returned $LOGIN_STATUS"
LOGIN_URL=$(curl -s -o /dev/null -w '%{redirect_url}' --get \
  --data-urlencode "next=$UI_NEXT" http://localhost:8080/api/v2/auth/login)
case "$LOGIN_URL" in
  http://localhost:8080/auth/login/?next=*) ;;
  *) fail "api login redirected to '$LOGIN_URL'" ;;
esac

curl -fsS http://localhost:8080/ | grep -q '<div id="root"' || fail "/ did not serve the SPA shell"
curl -fsS http://localhost:8080/static/i18n/languages.json \
  | grep -q '"languages"' || fail "the UI translation languages route is missing"

# `/auth/login` (no slash) must redirect to the form without leaking the fallback's loopback origin.
AUTH_REDIRECT=$(curl -s -o /dev/null -w '%{redirect_url}' http://localhost:8080/auth/login)
case "$AUTH_REDIRECT" in
  http://localhost:8080/auth/login/*) ;;
  *) fail "/auth/login leaked '$AUTH_REDIRECT'" ;;
esac

COOKIES="$WORKDIR/session-cookies.txt"
rm -f "$COOKIES"
FORM=$(curl -fsS -b "$COOKIES" -c "$COOKIES" "$LOGIN_URL")
printf '%s' "$FORM" | grep -q 'id="loginbox"' || fail "login page is not the FAB template"
CSRF=$(printf '%s' "$FORM" | grep -oE 'name="csrf_token"[^>]*value="[^"]+"' | head -1 \
  | sed -E 's/.*value="([^"]+)"/\1/')
[ -n "$CSRF" ] || fail "login page has no CSRF token"

# Like a browser: a 302 after the POST becomes a GET of next and must land on the SPA.
SPA_STATUS=$(curl -s -L -o "$WORKDIR/spa.html" -w '%{http_code}' \
  -b "$COOKIES" -c "$COOKIES" "$LOGIN_URL" \
  --data-urlencode 'username=airflow' --data-urlencode 'password=airflow' \
  --data-urlencode "csrf_token=$CSRF" --data-urlencode "next=$UI_NEXT")
[ "$SPA_STATUS" = 200 ] || fail "login POST follow ended in $SPA_STATUS"
grep -q '<div id="root"' "$WORKDIR/spa.html" || fail "login did not land on the SPA"
grep -q "_token" "$COOKIES" || fail "login did not set the _token cookie"

for path in /ui/auth/menus /api/v2/dags; do
  code=$(curl -s -o /dev/null -w '%{http_code}' -b "$COOKIES" "http://localhost:8080$path")
  [ "$code" = 200 ] || fail "GET $path with the login cookie returned $code"
done
ASSET=$(grep -oE '/static/assets/[^"]+\.js' "$WORKDIR/spa.html" | head -1)
[ -n "$ASSET" ] || fail "SPA html has no main JS asset"
code=$(curl -s -o /dev/null -w '%{http_code}' "http://localhost:8080$ASSET")
[ "$code" = 200 ] || fail "SPA asset $ASSET returned $code"

# 10. Headless browser: the login page renders and the authenticated SPA lists the canary.
if [ "${QUICKSTART_UI_SMOKE:-0}" = "1" ]; then
  node "$SCRIPT_DIR/ui-smoke.mjs" "http://localhost:8080" || fail "headless browser check failed"
fi

# 11. Rust UI mode: the Dioxus namespaces answer and unauthenticated pages redirect to login.
if [ "${QUICKSTART_RUST_UI_SMOKE:-1}" = "1" ]; then
  printf '%s\n' AIRFLOW__RUST_UI__MODE=rust >> .env
  docker compose up -d --force-recreate airflow-apiserver
  healthy=0
  for _ in $(seq 1 60); do
    healthy=$(docker compose ps --format '{{.Service}} {{.Health}}' \
      | grep -c '^airflow-apiserver healthy' || true)
    healthy="${healthy:-0}"
    [ "$healthy" -eq 1 ] && break
    sleep 2
  done
  [ "$healthy" -eq 1 ] || fail "airflow-apiserver did not become healthy in rust mode"
  bash "$SCRIPT_DIR/quickstart-rust-ui.sh" "http://localhost:8080"
fi

# 12. Clean up.
docker compose down -v
echo "quick start passed in $WORKDIR"
