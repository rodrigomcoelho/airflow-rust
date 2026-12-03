#!/usr/bin/env bash
# The quick start from README.md, end to end. CI runs it in a fresh temp directory with the image
# built in the same run:
#
#   QUICKSTART_DIR=/tmp/quickstart AIRFLOW_IMAGE_NAME=rust-airflow:quickstart bash scripts/quickstart.sh
#
# The README shows the same commands.
set -euo pipefail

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

# 9. Clean up.
docker compose down -v
echo "quick start passed in $WORKDIR"
