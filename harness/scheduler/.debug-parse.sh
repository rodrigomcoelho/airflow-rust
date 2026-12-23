#!/usr/bin/env bash
# Temporary: the queued debug job runs the real harness with the stack recreated.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
exec bash harness/scheduler/asset-runs.sh
