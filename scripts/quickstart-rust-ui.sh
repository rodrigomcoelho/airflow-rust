#!/usr/bin/env bash
# Rust-mode smoke: boots on an already-running quick start stack and proves the Dioxus integration.
# Unauthenticated page requests and `/ui` redirect to login instead of serving the React shell;
# `/ui/api/*` and `/static/rust-ui/*` are the new namespaces.
#
#   bash scripts/quickstart-rust-ui.sh http://localhost:8080
set -euo pipefail

BASE="${1:-http://localhost:8080}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

fail() {
  echo "rust UI smoke: $*" >&2
  exit 1
}

# Every root page from router.tsx plus one representative URL per nested family.
PAGES=(
  / /home /required_actions /dags /dag_runs /task_instances /assets /configs /settings
  /dag_bundles /deadlines /events /xcoms /variables /pools /providers /plugins
  /connections /jobs /assets/example /dag_bundles/main
  /dags/example /dags/example/runs /dags/example/tasks /dags/example/calendar
  /dags/example/backfills /dags/example/events /dags/example/code /dags/example/versions
  /dags/example/details /dags/example/runs/manual__1
  /dags/example/runs/manual__1/events /dags/example/runs/manual__1/code
  /dags/example/runs/manual__1/details /dags/example/runs/manual__1/asset_events
  /dags/example/runs/manual__1/tasks/consume
  /dags/example/runs/manual__1/tasks/consume/logs
  /dags/example/runs/manual__1/tasks/consume/xcom
  /dags/example/runs/manual__1/tasks/consume/task-state-store
  /dags/example/runs/manual__1/tasks/consume/details
  /dags/example/runs/manual__1/tasks/consume/rendered_templates
  /dags/example/runs/manual__1/tasks/consume/task_instances
  /dags/example/runs/manual__1/tasks/consume/asset_events
  /dags/example/runs/manual__1/tasks/consume/mapped
  /dags/example/runs/manual__1/tasks/consume/mapped/0
  /dags/example/runs/manual__1/tasks/consume/mapped/0/logs
  /dags/example/runs/manual__1/tasks/group/group
  /dags/example/runs/manual__1/tasks/group/group/iterations
  /dags/example/tasks/group/group
  /dags/example/tasks/group/group/task_instances
  /dags/example/tasks/consume
  /dags/example/tasks/consume/task_instances
  /dags/example/tasks/consume/events
  /assets/example/asset-state-store
  /plugin/my-page /security/roles
)

for page in "${PAGES[@]}"; do
  result=$(curl -s -o "$TMP/page.html" -w '%{http_code}|%{redirect_url}' "$BASE$page")
  case "$result" in
    "307|$BASE/api/v2/auth/login?next="*) ;;
    *) fail "GET $page returned ${result%%|*} (${result#*|}) instead of the login redirect" ;;
  esac
done
echo "rust UI smoke: ${#PAGES[@]} pages redirect unauthenticated requests to login"

# The UI BFF keeps precedence over the page fallback (401 unauthenticated, never the SPA).
status=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/ui/config")
[ "$status" = "401" ] || fail "GET /ui/config returned $status instead of 401"
result=$(curl -s -o /dev/null -w '%{http_code}|%{redirect_url}' "$BASE/ui")
case "$result" in
  "307|$BASE/api/v2/auth/login?next=%2Fui"*) ;;
  *) fail "/ui returned ${result%%|*} (${result#*|}) instead of the login redirect" ;;
esac

# Dioxus server functions answer under /ui/api/.
health=$(curl -fsS "$BASE/ui/api/health") || fail "GET /ui/api/health failed"
case "$health" in
  *ok*) ;;
  *) fail "GET /ui/api/health returned '$health'" ;;
esac

# The Dioxus client ships under /static/rust-ui/: read one asset from the built index and fetch it.
index=$(docker compose exec -T airflow-apiserver cat /opt/airflow/ui-rust/index.html) \
  || fail "the image has no /opt/airflow/ui-rust/index.html"
printf '%s' "$index" | grep -q '/static/rust-ui/' \
  || fail "the Dioxus index does not point at /static/rust-ui/"
asset=$(printf '%s' "$index" | grep -oE '/static/rust-ui/[^"[:space:]]+\.js' | head -1 || true)
[ -n "$asset" ] || fail "the Dioxus index has no JS asset"
status=$(curl -s -o /dev/null -w '%{http_code}' "$BASE$asset")
[ "$status" = "200" ] || fail "GET $asset returned $status"

echo "rust UI smoke passed"
