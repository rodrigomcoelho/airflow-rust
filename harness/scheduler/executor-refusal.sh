#!/usr/bin/env bash
# WK-12: an executor the native scheduler cannot run stops the start with a message naming it
# and the supported ones; malformed executor lists use the executor_loader texts.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

run_refused() {
  local configured="$1" expected="$2" output status
  set +e
  output="$(AIRFLOW__CORE__EXECUTOR="$configured" sh scripts/run-rust-scheduler.sh --num-runs 1 2>&1)"
  status=$?
  set -e
  if [ "$status" -eq 0 ]; then
    echo "scheduler started with executor=$configured" >&2
    exit 1
  fi
  case "$output" in
    *"$expected"*) ;;
    *)
      echo "missing '$expected' for executor=$configured:" >&2
      printf '%s\n' "$output" >&2
      exit 1
      ;;
  esac
  echo "refused '${configured}': $(printf '%s\n' "$output" | tail -1)"
}

run_refused LocalExecutor "LocalExecutor is not available yet; supported executors: CeleryExecutor"
run_refused "" "The 'executor' key in the 'core' section of the configuration is mandatory and cannot be empty"
run_refused KubernetesExecutor "no native implementation; supported executors: CeleryExecutor"
run_refused "CeleryExecutor,CeleryExecutor" "At least one executor was configured twice"
echo "EXECUTOR REFUSAL MATCHES"
