#!/usr/bin/env bash
# Layer B reset: copy the seed template and wait until the API answers with the canary registered.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../../.."
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

sh scripts/db-reset.sh >/dev/null

for _ in $(seq 1 60); do
  code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' http://localhost:8080/api/v2/dags/canary || true)
  if [ "$code" = "200" ] || [ "$code" = "401" ]; then exit 0; fi
  sleep 1
done
echo "api did not answer after reset" >&2
exit 1
