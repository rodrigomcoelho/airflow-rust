#!/usr/bin/env bash
# Load the deterministic fixture rows into the parity stack.
#
# `fixtures/seed.sql` owns entities, DAG rows, runs and task instances. The `serialized_dag` rows
# are produced here by the image's own dag-processor child from `fixtures/dags/*.py`, so the fixture
# never drifts from the 3.4.1 serializer.
set -euo pipefail
exec < /dev/null
# shellcheck disable=SC1091
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(ui_parity_healthy ui_parity_failed ui_parity_states ui_parity_mapped ui_parity_partitioned)
VERSIONS=(
  "00000000-0000-4000-8000-000000000001"
  "00000000-0000-4000-8000-000000000002"
  "00000000-0000-4000-8000-000000000003"
  "00000000-0000-4000-8000-000000000004"
  "00000000-0000-4000-8000-000000000005"
)
SERIALIZED=(
  "10000000-0000-4000-8000-000000000001"
  "10000000-0000-4000-8000-000000000002"
  "10000000-0000-4000-8000-000000000003"
  "10000000-0000-4000-8000-000000000004"
  "10000000-0000-4000-8000-000000000005"
)
FIXED_AT="2026-01-15 11:59:00+00"

ui_parity_psql -f - < "$HERE/fixtures/seed.sql" >/dev/null

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

for index in "${!DAGS[@]}"; do
  dag="${DAGS[$index]}"
  ui_parity_compose run --rm --no-deps -T ui-parity-tools \
    /opt/airflow/scripts/dagproc_child.py \
    --file "/opt/airflow/dags/$dag.py" \
    --bundle-path /opt/airflow/dags \
    --bundle-name ui_parity > "$work/$dag.out" 2> "$work/$dag.err" || {
      echo "seed: dag-processor child failed for $dag" >&2
      cat "$work/$dag.err" >&2
      exit 1
    }

  ui_parity_node "$HERE/scripts/dag-data.mjs" "$dag" < "$work/$dag.out" > "$work/$dag.json"
  data="$(cat "$work/$dag.json")"

  case "$data" in
    *\$ui_parity_data\$*)
      echo "seed: $dag payload contains the dollar-quote tag" >&2
      exit 1
      ;;
  esac
  if command -v shasum >/dev/null 2>&1; then
    hash="$(printf '%s' "$data" | shasum -a 256 | cut -c1-32)"
  else
    hash="$(printf '%s' "$data" | sha256sum | cut -c1-32)"
  fi

  {
    printf "insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated, dag_hash, dag_version_id) values ('%s', '%s', \$ui_parity_data\$" \
      "${SERIALIZED[$index]}" "$dag"
    printf '%s' "$data"
    printf "\$ui_parity_data\$, null, '%s', '%s', '%s', '%s');\n" \
      "$FIXED_AT" "$FIXED_AT" "$hash" "${VERSIONS[$index]}"
  } >> "$work/serialized.sql"

  # The Dag Code tab reads `/dagSources/{dag_id}`: without a `dag_code` row the reference 404s and
  # the parity runner counts that response as an HTTP problem. Store the fixture file itself.
  code="$(cat "$HERE/fixtures/dags/$dag.py")"
  case "$code" in
    *\$dag_code\$*)
      echo "seed: $dag source contains the dollar-quote tag" >&2
      exit 1
      ;;
  esac
  if command -v shasum >/dev/null 2>&1; then
    code_hash="$(printf '%s' "$code" | shasum -a 256 | cut -c1-32)"
  else
    code_hash="$(printf '%s' "$code" | sha256sum | cut -c1-32)"
  fi
  {
    printf "insert into dag_code (id, dag_id, fileloc, created_at, last_updated, source_code, source_code_hash, language, dag_version_id) values ('%s', '%s', '/opt/airflow/dags/%s.py', '%s', '%s', \$dag_code\$" \
      "30000000-0000-4000-8000-00000000000$((index + 1))" "$dag" "$dag" "$FIXED_AT" "$FIXED_AT"
    printf '%s' "$code"
    printf "\$dag_code\$, '%s', 'python', '%s');\n" "$code_hash" "${VERSIONS[$index]}"
  } >> "$work/code.sql"
done

ui_parity_psql -f - < "$work/serialized.sql" >/dev/null
ui_parity_psql -f - < "$work/code.sql" >/dev/null
if [ "${UI_PARITY_TEAMS:-0}" = "1" ]; then
  ui_parity_psql -f - < "$HERE/fixtures/teams.sql" >/dev/null
fi

read -r dags runs instances logs < <(ui_parity_psql -A -t -F ' ' -c "
  select (select count(*) from dag where dag_id like 'ui_parity_%'),
         (select count(*) from dag_run where dag_id like 'ui_parity_%'),
         (select count(*) from task_instance where dag_id like 'ui_parity_%'),
         (select count(*) from log where dag_id like 'ui_parity_%')")

if [ "$dags" != "5" ] || [ "$instances" -lt 25 ] || [ "$runs" != "9" ]; then
  echo "seed: unexpected fixture counts (dags=$dags runs=$runs task_instances=$instances)" >&2
  exit 1
fi

echo "ui-parity fixtures: $dags DAGs, $runs runs, $instances task instances, $logs audit events"
