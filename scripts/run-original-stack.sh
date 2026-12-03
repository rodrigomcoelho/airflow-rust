#!/usr/bin/env bash
# Starts the original stack and blocks. The recorder and the front door run this as the server
# command and kill it when they are done.
#
# The stack keeps the original on 8080 (its compose contract). When a port is given ($1 or PORT),
# a forwarder exposes the same server there so the caller can own its own port.
set -euo pipefail
cd "$(dirname "$0")/.."

# No --wait: after a database reset the daemons are briefly unhealthy (their job rows are
# gone), and --wait would block on healthchecks that do not matter for the API port.
docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml up -d

for _ in $(seq 1 60); do
  code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' http://localhost:8080/api/v2/monitor/health || true)
  if [ "$code" = "200" ]; then break; fi
  sleep 1
done

if [ "$code" != "200" ]; then
  echo "original stack did not become healthy" >&2
  exit 1
fi

port="${1:-${PORT:-8080}}"
if [ "$port" != "8080" ]; then
  exec .venv/bin/python scripts/port-forward.py "$port" 127.0.0.1 8080
fi

while :; do sleep 3600; done
