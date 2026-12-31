#!/usr/bin/env bash
# A real GitDagBundle against a private git server: version pinning, restart, a vanished commit,
# checkout cleanup and (Rust only) a rollback to the reference with pinned runs in flight.
#
#   sh harness/bundle/run.sh original|--rust            # BT_EXECUTOR=LocalExecutor for that mode
#   BT_ROLLBACK=1 sh harness/bundle/run.sh --rust
#
# Own compose project on host port 8080: a running airflow-original stack is stopped and restored.
# Prints one line per fact, the same on both stacks. --rust builds the image unless
# AIRFLOW_IMAGE_NAME or BT_IMAGE (an image already built) is set.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
exec python3 -u harness/bundle/scenario.py "$@"
