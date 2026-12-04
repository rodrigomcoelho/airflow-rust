#!/usr/bin/env bash
# Bring up postgres, redis and the api-server with the parity fixtures loaded.
#
# The fixture stack has no daemons: the seed owns every row, so both UIs read the same data and
# nothing moves between two page loads.
set -euo pipefail
exec < /dev/null
# shellcheck disable=SC1091
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

ui_parity_compose up -d --wait postgres redis
ui_parity_compose run --rm airflow-init
bash "$HERE/scripts/seed.sh"
ui_parity_compose up -d --no-deps --wait airflow-apiserver

if [ "${UI_PARITY_WITH_RUST:-0}" = "1" ]; then
  ui_parity_compose up -d --no-deps --wait airflow-apiserver-rust
fi

echo "ui-parity stack: react=http://localhost:8080 rust=$([ "${UI_PARITY_WITH_RUST:-0}" = "1" ] && echo http://localhost:8081 || echo off)"
