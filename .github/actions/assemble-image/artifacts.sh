# shellcheck shell=bash
# Choose which artifact copies belong to the current attempt. Sourced by action.yml with PREFIX,
# started, jobs and artifacts set; test.sh also sources it with saved API answers.

# job_for <artifact>: the build job that uploads it.
job_for() {
  case $1 in
    "$PREFIX-ui") printf 'Build the UI bundle\n' ;;
    "$PREFIX-server-"*) printf 'Build the server binaries (linux/%s)\n' "${1#"$PREFIX-server-"}" ;;
  esac
}

# since_for <artifact>: the attempt start when its build job ran in this attempt, empty otherwise.
# A rerun of one build job keeps the other artifact from an earlier attempt: it must stay valid.
since_for() {
  local job
  job=$(job_for "$1")
  awk -F'|' -v name="$job" -v started="$started" \
    '$1 == name && $2 >= started { print started; exit }' <<< "$jobs"
}

# pick_id <artifact>: the newest id accepted for this attempt, empty when there is none.
pick_id() {
  local name=$1 since
  since=$(since_for "$name")
  awk -F'|' -v name="$name" -v since="$since" \
    '($3 == name) && (since == "" || $2 >= since) { print $1 }' <<< "$artifacts" \
    | sort -n | tail -1
}

# missing <artifact>...: the artifacts without an accepted copy, each preceded by a space.
missing() {
  local name out=""
  for name in "$@"; do [ -n "$(pick_id "$name")" ] || out="$out $name"; done
  printf '%s\n' "$out"
}
