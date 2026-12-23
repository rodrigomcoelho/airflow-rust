# Sourced from the repository root by the harness scripts.
#
# kill_own <pattern>: `pkill -f <pattern>`, limited to processes whose working directory is this
# checkout, so harness runs in other worktrees on the same machine keep their servers.
kill_own() {
  _own_root="$(pwd -P || true)"
  for _own_pid in $(pgrep -f "$1"); do
    # The calling script, or the shell that started it, may carry the pattern in its command line.
    if [ "$_own_pid" = "$$" ] || [ "$_own_pid" = "$PPID" ]; then
      continue
    fi
    if [ -e "/proc/$_own_pid/cwd" ]; then
      _own_cwd="$(readlink "/proc/$_own_pid/cwd" 2>/dev/null || true)"
    else
      _own_cwd="$(lsof -a -p "$_own_pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p' || true)"
    fi
    if [ -z "$_own_cwd" ] && [ -e "/proc/$_own_pid/cwd" ]; then
      # The worker sets PR_SET_DUMPABLE=0, so its user cannot read /proc/<pid>/cwd on Linux;
      # sudo -n can on the hosted runners.
      _own_cwd="$(sudo -n readlink "/proc/$_own_pid/cwd" 2>/dev/null || true)"
    fi
    if [ -z "$_own_cwd" ]; then
      # Never kill a process that cannot be identified: other checkouts share the machine.
      echo "kill_own: cannot tell whose process $_own_pid is; not killing it" >&2
      continue
    fi
    if [ "$_own_cwd" = "$_own_root" ]; then
      kill "$_own_pid" 2>/dev/null || true
    fi
  done
  return 0
}
