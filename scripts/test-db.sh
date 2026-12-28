#!/usr/bin/env bash
# Runs the #[ignore] tests that need PostgreSQL or Redis, each in a database of its own.
#
#   TEST_DB_SERVER=postgresql://user:password@localhost:5432 bash scripts/test-db.sh
#
# Needs psql, jq and a throwaway Redis on 16390. Creates and drops databases whose names start with
# "citest_" on that server; point it at a throwaway server only.
set -euo pipefail
cd "$(dirname "$0")/.."

server=${TEST_DB_SERVER:?set TEST_DB_SERVER to a throwaway PostgreSQL server}

# Ignored tests that cannot run here, as "test name|reason". An entry that matches nothing fails.
exceptions=(
  "publish_one_task|needs a live worker"
  "syncs_and_deactivates|needs bundle specs from the reference; run by harness/dagproc/bundles.sh"
  "lists_like_python_child|driven by harness/dagproc/discovery.sh"
  "a_cached_dag_lookup_beats_rebuilding_it_for_every_mapped_row|latency measurement"
  "a_cached_dag_load_beats_a_fresh_load|latency measurement"
  "mutate_call_cost|measurement, needs the Airflow SDK"
  "hook_in_the_configured_plugins_folder|needs the Airflow SDK"
  "a_callback_create_command_runs_in_the_real_runner|needs the Airflow SDK"
  "the_builtin_names_match_the_original|compares with an installed Airflow"
)

admin() { psql "$server/postgres" -X -q -v ON_ERROR_STOP=1 -c "$1"; }

admin "drop database if exists citest_template with (force)"
admin "create database citest_template"
for file in schema.sql stamp.sql; do
  # schema.sql clears search_path for its session.
  { cat "crates/airflow-db/assets/$file"; echo; } |
    psql "$server/citest_template" -X -q -v ON_ERROR_STOP=1 >/dev/null
done

# "package directory <tab> test executable" for every test binary; the UI server half needs its
# feature.
binaries=$(
  for args in "--workspace" "-p airflow-ui --features server"; do
    # shellcheck disable=SC2086
    cargo test $args --locked --no-run --message-format=json |
      jq -r 'select(.reason == "compiler-artifact" and .profile.test and .executable != null)
             | [(.manifest_path | rtrimstr("/Cargo.toml")), .executable] | @tsv'
  done | sort -u
)

# The scheduler starts `airflow-worker` as its local executor.
cargo build -p airflow-worker --locked
PATH="$(cargo metadata --no-deps --format-version 1 | jq -r .target_directory)/debug:$PATH"

# No airflow.cfg of the machine: only what the tests themselves set, plus the JWT signing key.
AIRFLOW_HOME=$(mktemp -d)
export AIRFLOW_HOME AIRFLOW__API__SECRET_KEY=test-only
log=$AIRFLOW_HOME/test.log
trap 'rm -rf "$AIRFLOW_HOME"' EXIT
ran=0 skipped=0 failed=() used=" "
while IFS=$'\t' read -r dir exe; do
  names=$(cd "$dir" && "$exe" --list --ignored 2>/dev/null | sed -n 's/: test$//p')
  for name in $names; do
    for entry in "${exceptions[@]}"; do
      if [[ ${name##*::} == "${entry%%|*}" ]]; then
        echo "skip $name (${entry#*|})"
        skipped=$((skipped + 1))
        used+="${entry%%|*} "
        continue 2
      fi
    done
    admin "drop database if exists citest_run with (force)"
    admin "create database citest_run template citest_template"
    db="$server/citest_run"
    ran=$((ran + 1))
    if (cd "$dir" && env \
      AIRFLOW_ASSETS_DSN="$db" AIRFLOW_CLI_DSN="$db" AIRFLOW_DAGPROC_DSN="$db" AIRFLOW_DAGROW_DSN="$db" \
      AIRFLOW_DAGS_DSN="$db" AIRFLOW_DB_DSN="$db" AIRFLOW_EXECUTION_DSN="$db" \
      AIRFLOW_EXECUTOR_DSN="$db" AIRFLOW_HEALTH_DSN="$db" AIRFLOW_SCHEDULER_DSN="$db" \
      AIRFLOW_TRIGGERER_DSN="$db" AIRFLOW_UI_DSN="$db" AIRFLOW_UPGRADE_DSN="$db" \
      DAGSERIALIZED_DSN="$db" DAGWRITE_DSN="$db" \
      RUST_SCHEDULER_REDIS_URL=redis://localhost:16390/5 \
      AIRFLOW_SCHEDULER_REDIS=redis://localhost:16390/7 \
      RUST_WORKER_REDIS_URL=redis://localhost:16390/5 \
      "$exe" --exact "$name" --ignored --nocapture) >"$log" 2>&1 </dev/null; then
      echo "ok   $name"
    else
      echo "FAIL $name (${dir##*/})"
      grep -v '^ *$' "$log" | grep -B2 -A8 'panicked' | head -30 || tail -20 "$log"
      failed+=("${dir##*/} $name")
    fi
  done
done <<<"$binaries"

admin "drop database if exists citest_run with (force)"
admin "drop database citest_template"

for entry in "${exceptions[@]}"; do
  [[ $used == *" ${entry%%|*} "* ]] || failed+=("exception matches no ignored test: ${entry%%|*}")
done
echo "ran $ran, skipped $skipped, failed ${#failed[@]}"
if ((${#failed[@]})); then
  printf '  %s\n' "${failed[@]}"
  exit 1
fi
