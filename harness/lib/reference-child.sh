#!/usr/bin/env bash
# `RUST_ORIGINAL_COMMAND` of a harness that needs the original behind the front door to be its
# child: a second reference api-server on port $1, with the settings the front door gives it.
exec docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml \
  run --rm -T --no-deps --name reference-child -p "127.0.0.1:$1:8080" \
  -e AIRFLOW__FAB__CACHE_TTL airflow-apiserver api-server
