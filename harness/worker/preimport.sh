#!/usr/bin/env bash
# The worker zygote pre-imports Airflow's own modules before forking: nothing else may come along.
set -eu
cd "$(dirname "$0")/../.."
docker run --rm -v "$PWD/scripts:/check/scripts:ro" -v "$PWD/harness/worker/fixtures:/check/fixtures:ro" \
  --entrypoint python apache/airflow:3.4.1 /check/fixtures/preimport_check.py /check/scripts/worker_zygote.py
