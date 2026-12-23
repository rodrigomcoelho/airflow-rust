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
    if [ -L "/proc/$_own_pid/cwd" ]; then
      # A worker hides its cwd from its own user (PR_SET_DUMPABLE=0), and `[ -e ]` follows the
      # link, so only `-L` still sees it; sudo -n reads it on the hosted runners.
      _own_cwd="$(readlink "/proc/$_own_pid/cwd" 2>/dev/null \
        || sudo -n readlink "/proc/$_own_pid/cwd" 2>/dev/null || true)"
    else
      _own_cwd="$(lsof -a -p "$_own_pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p' || true)"
    fi
    # An empty path, a relative one or lsof's error text means the process is unknown.
    case "$_own_cwd" in
      "" | [!/]*) _own_unknown=1 ;;
      *"Permission denied"*) _own_unknown=1 ;;
      *) _own_unknown=0 ;;
    esac
    if [ "$_own_unknown" = 1 ]; then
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
