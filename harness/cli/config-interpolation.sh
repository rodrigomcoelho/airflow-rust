#!/usr/bin/env bash
# airflow.cfg `%` interpolation: `config get-value` of the reference and of the native CLI over one
# file with every form. Prints the exit status of each read and, when it succeeds, the value; the
# error texts differ (the reference prints a traceback) and are not compared.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
CFG=config/interpolation-probe.cfg
trap 'rm -f "$CFG"' EXIT

{
  cat <<'CFG_END'
[DEFAULT]
base = from-default
late = %(local)s

[interp]
local = L
ref = %(local)s/%(base)s
nested = <%(ref)s>
literal = 100%% %%(asctime)s
pct = %%done
via_pct = %(pct)s
CamelName = cc
cased = %(CamelName)s
colon: %(local)s
multi = a
    %(local)s
joined = %(multi)s
bad_case = %(camelname)s
other_section = %(only_other)s
builtin_default = %(dags_folder)s
lone = 50%
trailing = %(local)
bad_type = %(local)d
empty_name = %()s
self = %(self)s
bad_target = %(lone)s
CFG_END
  # ten nested references are accepted, eleven are not
  for i in $(seq 0 9); do echo "ten$i = %(ten$((i + 1)))s"; done
  echo "ten10 = end"
  for i in $(seq 0 10); do echo "eleven$i = %(eleven$((i + 1)))s"; done
  echo "eleven11 = end"
  printf '\n[other]\nonly_other = o\n\n[empty]\n'
} > "$CFG"
chmod 644 "$CFG"

probe() {
  local section="$1" key="$2" out status=0
  if [ "$MODE" = "--rust" ]; then
    out=$(env AIRFLOW_CONFIG="$PWD/$CFG" 'AIRFLOW__INTERP__FROM_ENV=50% %% %(local)s' \
      sh scripts/run-rust-cli.sh config get-value "$section" "$key" 2>/dev/null) || status=$?
  else
    out=$($COMPOSE exec -T -e AIRFLOW_CONFIG=/opt/airflow/config/interpolation-probe.cfg \
      -e 'AIRFLOW__INTERP__FROM_ENV=50% %% %(local)s' \
      airflow-apiserver airflow config get-value "$section" "$key" 2>/dev/null) || status=$?
  fi
  printf '### %s %s exit=%s\n' "$section" "$key" "$status"
  if [ "$status" = 0 ]; then
    # Log lines carry a timestamp: the miss warning, and any start-up warning.
    printf '%s\n' "$out" | sed -E '/^[0-9]{4}-[0-9]{2}-[0-9]{2}T/d'
  fi
}

for key in local ref nested literal pct via_pct CamelName cased colon multi joined base late \
  bad_case other_section builtin_default lone trailing bad_type empty_name self bad_target \
  ten0 eleven0 from_env; do
  probe interp "$key"
done
probe other late
probe empty base
probe absent base
# A built-in default with `%%`, not in the file.
probe logging simple_log_format
