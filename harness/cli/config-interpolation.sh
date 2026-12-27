#!/usr/bin/env bash
# airflow.cfg reading (`%` interpolation, `$VAR` and `~`, refused files): `config get-value` of the reference and of the native CLI over one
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
dollar = $PROBE_VAR/x
braced = ${PROBE_VAR}
unknown = $NOT_SET ${NOT_SET} ${} $ ${x
twice = $PROBE_TWICE
expanded_after = $PROBE_PCT
by_ref = %(dollar)s
tilde = ~/x
tilde_root = ~root/x
tilde_nobody_known = ~no-such-user/x
tilde_inside = a~b
CFG_END
  # ten nested references are accepted, eleven are not
  for i in $(seq 0 9); do echo "ten$i = %(ten$((i + 1)))s"; done
  echo "ten10 = end"
  for i in $(seq 0 10); do echo "eleven$i = %(eleven$((i + 1)))s"; done
  echo "eleven11 = end"
  printf '\n[other]\nonly_other = o\n\n[empty]\n'
} > "$CFG"
chmod 644 "$CFG"

# The home directory differs between the container and the host.
if [ "$MODE" = "--rust" ]; then
  HOME_DIR="$HOME"
else
  HOME_DIR=$($COMPOSE exec -T airflow-apiserver printenv HOME | tr -d '\r')
fi
ENVS=(PROBE_VAR=probe 'PROBE_TWICE=$PROBE_VAR' 'PROBE_PCT=50%'
  'AIRFLOW__INTERP__FROM_ENV=50% %% %(local)s $PROBE_VAR')

probe() {
  local section="$1" key="$2" out status=0
  if [ "$MODE" = "--rust" ]; then
    out=$(env AIRFLOW_CONFIG="$PWD/$CFG" "${ENVS[@]}" \
      sh scripts/run-rust-cli.sh config get-value "$section" "$key" 2>/dev/null) || status=$?
  else
    local args=(-e AIRFLOW_CONFIG=/opt/airflow/config/interpolation-probe.cfg) pair
    for pair in "${ENVS[@]}"; do args+=(-e "$pair"); done
    out=$($COMPOSE exec -T "${args[@]}" \
      airflow-apiserver airflow config get-value "$section" "$key" 2>/dev/null) || status=$?
  fi
  printf '### %s %s exit=%s\n' "$section" "$key" "$status"
  if [ "$status" = 0 ]; then
    # Log lines carry a timestamp: the miss warning, and any start-up warning.
    printf '%s\n' "$out" | sed -E -e '/^[0-9]{4}-[0-9]{2}-[0-9]{2}T/d' -e "s|$HOME_DIR/|<HOME>/|g"
  fi
}

for key in local ref nested literal pct via_pct CamelName cased colon multi joined base late \
  bad_case other_section builtin_default lone trailing bad_type empty_name self bad_target \
  ten0 eleven0 from_env dollar braced unknown twice expanded_after by_ref tilde tilde_root \
  tilde_nobody_known tilde_inside; do
  probe interp "$key"
done
probe other late
probe empty base
probe absent base
# A built-in default with `%%`, not in the file.
probe logging simple_log_format

# Files the reference refuses, and odd ones it accepts.
for body in '[a]\nx=1\nx=2\n' '[a]\nx=1\n[a]\ny=2\n' '[DEFAULT]\ny=1\n[DEFAULT]\ny=2\n[a]\nx=1\n' \
  'x=1\n[a]\n' '[a]\nx=1\njunk\n' '[a]\nx=1\n=1\n' '[]\n[a]\nx=1\n' \
  '[DEFAULT]\ny=1\n[DEFAULT]\nz=2\n[a]\nx=1\n' '[a] tail\nx=1\n' '[a]\nX=2\nx=1\n' \
  '[a]\n  x=1\n  y=2\n' '[a]\nx=1\n  [b]\n' '[a]\nx=1\n\n\n  y\n'; do
  # shellcheck disable=SC2059
  printf "$body" > "$CFG"
  echo "## $body"
  probe a x
done
