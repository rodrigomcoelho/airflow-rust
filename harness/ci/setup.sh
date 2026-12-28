#!/usr/bin/env bash
# Prepare a clean Linux machine for the A/B harness: `.env`, `.venv`, `.dev-token`, the reference
# stack and its `seed_template`. The binaries must already be in target/debug. Meant for a
# throwaway CI runner: it refuses to replace an existing `.env`.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

AIRFLOW_VERSION=3.4.1
PYTHON_VERSION=3.13
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

[ ! -e .env ] || { echo ".env already exists; this script is for a clean checkout" >&2; exit 1; }
# The JWT secret is the public development value of the README; the Fernet key is thrown away.
# The API secret key is shared by the apiserver and the triggerer log server (JWT audience
# task-instance-logs): the triggerer comparison runs the native triggerer on the host.
cat > .env <<ENV
AIRFLOW_UID=$(id -u)
FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')
AIRFLOW__API__SECRET_KEY=rust-airflow-dev-api-secret-4f2c8d1a
AIRFLOW__API_AUTH__JWT_SECRET=rust-airflow-dev-jwt-secret-1f4b8c2e
AIRFLOW__API_AUTH__JWT_ISSUER=airflow
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow
ENV
mkdir -p logs config plugins

# The images take about 100 s to arrive; fetch them while pip installs.
$COMPOSE pull --quiet &
pull=$!

"python$PYTHON_VERSION" -m venv .venv
.venv/bin/pip install --quiet --disable-pip-version-check \
  "apache-airflow[celery,fab,postgres,redis,smtp,standard]==$AIRFLOW_VERSION" "psycopg[binary]" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-$AIRFLOW_VERSION/constraints-$PYTHON_VERSION.txt"
bash scripts/mint-dev-token.sh

wait "$pull"

$COMPOSE up -d --wait --wait-timeout 600

# The seed is the database after one full parse: the Dag count must stop growing.
previous=-1
for _ in $(seq 1 60); do
  current=$(psql_q "select count(*) from serialized_dag")
  if [ "$current" -gt 0 ] && [ "$current" = "$previous" ]; then break; fi
  previous=$current
  sleep 10
done
[ "$current" -gt 0 ] && [ "$current" = "$previous" ] || { echo "the first parse did not settle ($current Dags)" >&2; exit 1; }
echo "seed: $current Dags"
# The recorded corpora and harness/execution/secrets.sh expect this variable in the seed.
$COMPOSE exec -T airflow-apiserver airflow variables set canary_encrypted canary-secret-value >/dev/null
bash scripts/make-seed.sh

# The committed report holds a file_token signed with another machine's key: record it again from
# this original stack, so that the canary steps compare with it.
bash harness/canary/run.sh > /tmp/canary-expected.txt
grep -qx 'run_state=success' /tmp/canary-expected.txt || { cat /tmp/canary-expected.txt >&2; exit 1; }
cp /tmp/canary-expected.txt harness/canary/expected.txt
git diff --stat -- harness/canary/expected.txt
