#!/usr/bin/env bash
# CLI harness lives in its own root because the recorder keeps one mode per repository.
# This wrapper runs the real script from the main repo.
set -euo pipefail
cd "$(dirname "$0")/../../.."
exec sh scripts/run-original-cli.sh "$@"
