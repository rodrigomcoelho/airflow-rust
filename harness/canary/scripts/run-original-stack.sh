#!/usr/bin/env bash
# Canary harness root: the recorder keeps one mode per repository, so layer B lives here.
set -euo pipefail
cd "$(dirname "$0")/../../.."
exec sh scripts/run-original-stack.sh "$@"
