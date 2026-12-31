#!/usr/bin/env bash
# Every golden in one pass. The harnesses share the compose project and the database, so they run
# one at a time; each one resets the DB itself.
#
#   sh harness/all.sh                    # unit goldens only
#   sh harness/all.sh --replay           # also the recorded HTTP and CLI corpora (slow, needs the front door)
#   sh harness/all.sh --only '^api/'     # only the steps matching the regex (dev loop, not the gate)
set -uo pipefail
exec < /dev/null
cd "$(dirname "$0")/.."

WITH_REPLAY=0
ONLY=""
LIST_GROUPS=0
while [ $# -gt 0 ]; do
  case "$1" in
    --replay) WITH_REPLAY=1; shift ;;
    --groups) LIST_GROUPS=1; shift ;;
    --only)
      ONLY="${2:?--only needs a step pattern}"
      shift 2
      ;;
    *) break ;;
  esac
done

# The nightly workflow runs these groups as parallel jobs; it reads the grouping from
# --groups, so a new step below joins one without editing the workflow.
NIGHTLY_GROUPS="${NIGHTLY_GROUPS:-12}"

failures=()
ran=0
names=()
step() {
  local name="$1"
  if [ "$LIST_GROUPS" = "1" ]; then
    # --groups --only narrows the printed groups like a run would.
    if [ -z "$ONLY" ] || printf '%s\n' "$name" | grep -Eq -- "$ONLY"; then
      names+=("$name")
    fi
    return 0
  fi
  if [ -n "$ONLY" ] && ! printf '%s\n' "$name" | grep -Eq -- "$ONLY"; then
    return 0
  fi
  ran=$((ran + 1))
  shift
  local start
  start=$(date +%s)
  printf '%-34s ' "$name"
  if "$@" > "/tmp/suite-${name//\//-}.log" 2>&1; then
    echo "PASS ($(( $(date +%s) - start ))s)"
  else
    echo "FAIL ($(( $(date +%s) - start ))s)"
    failures+=("$name")
  fi
}

canary_diff() {
  sh harness/canary/run.sh http://localhost:8080 > /tmp/suite-canary.txt &&
    diff -q harness/canary/expected.txt /tmp/suite-canary.txt
}
worker_canary() {
  sh harness/worker/run.sh http://localhost:8080 > /tmp/suite-worker-canary.txt &&
    diff -q harness/canary/expected.txt /tmp/suite-worker-canary.txt
}
execution_canary() {
  sh harness/execution/run.sh http://localhost:8080 > /tmp/suite-execution-canary.txt &&
    diff -q harness/canary/expected.txt /tmp/suite-execution-canary.txt
}
triggerer_ab() {
  sh harness/triggerer/run.sh original > /tmp/suite-triggerer-original.txt &&
    sh harness/triggerer/run.sh --rust > /tmp/suite-triggerer-rust.txt &&
    # Two documented differences: the compose stack has one original triggerer, and an SDK call
    # in a trigger's constructor works only on the native side.
    grep -qx 'two-triggerers: a-runs=1 b-runs=1' /tmp/suite-triggerer-rust.txt &&
    grep -qx 'sdk: .* init=yes .*' /tmp/suite-triggerer-rust.txt &&
    diff <(comparable_triggerer /tmp/suite-triggerer-original.txt) \
      <(comparable_triggerer /tmp/suite-triggerer-rust.txt)
}
comparable_triggerer() {
  sed -e '/^two-triggerers: /d' -e '/^sdk: /s/ init=[a-z]*//' "$1"
}
scheduler_canary() {
  sh harness/scheduler/run.sh http://localhost:8080 > /tmp/suite-scheduler-canary.txt &&
    diff -q harness/canary/expected.txt /tmp/suite-scheduler-canary.txt
}
scheduled_run() {
  # Live A/B: the seed's slot moves with the day, so compare the two schedulers, masking dates.
  sh harness/scheduler/scheduled-run.sh > /tmp/suite-scheduled-original.txt &&
    sh harness/scheduler/scheduled-run.sh --rust > /tmp/suite-scheduled-rust.txt &&
    mask_dates /tmp/suite-scheduled-original.txt > /tmp/suite-scheduled-original.masked &&
    mask_dates /tmp/suite-scheduled-rust.txt > /tmp/suite-scheduled-rust.masked &&
    diff -q /tmp/suite-scheduled-original.masked /tmp/suite-scheduled-rust.masked
}
mask_dates() {
  sed -E 's/20[0-9]{2}-[0-9]{2}-[0-9]{2}[T ][0-9:.+]+/<t>/g' "$1"
}
xcom_ab() {
  sh harness/api/xcom.sh original > /tmp/suite-xcom-original.txt &&
    sh harness/api/xcom.sh --rust > /tmp/suite-xcom-rust.txt &&
    diff -q /tmp/suite-xcom-original.txt /tmp/suite-xcom-rust.txt
}
list_filters_ab() {
  sh harness/api/list-filters.sh original > /tmp/suite-list-filters-original.txt &&
    sh harness/api/list-filters.sh --rust > /tmp/suite-list-filters-rust.txt &&
    diff -q /tmp/suite-list-filters-original.txt /tmp/suite-list-filters-rust.txt
}
run_delete_ab() {
  sh harness/api/run-delete.sh original > /tmp/suite-run-delete-original.txt &&
    sh harness/api/run-delete.sh --rust > /tmp/suite-run-delete-rust.txt &&
    diff -q /tmp/suite-run-delete-original.txt /tmp/suite-run-delete-rust.txt
}
mapped_creation_ab() {
  sh harness/api/mapped-creation.sh original > /tmp/suite-mapped-creation-original.txt &&
    sh harness/api/mapped-creation.sh --rust > /tmp/suite-mapped-creation-rust.txt &&
    diff -q /tmp/suite-mapped-creation-original.txt /tmp/suite-mapped-creation-rust.txt
}
mutation_hook_ab() {
  sh harness/api/mutation-hook.sh original > /tmp/suite-mutation-hook-original.txt &&
    sh harness/api/mutation-hook.sh --rust > /tmp/suite-mutation-hook-rust.txt &&
    diff -q /tmp/suite-mutation-hook-original.txt /tmp/suite-mutation-hook-rust.txt
}
updated_at_ab() {
  sh harness/api/updated-at.sh original > /tmp/suite-updated-at-original.txt &&
    sh harness/api/updated-at.sh --rust > /tmp/suite-updated-at-rust.txt &&
    diff -q /tmp/suite-updated-at-original.txt /tmp/suite-updated-at-rust.txt
}
permissions_ab() {
  sh harness/api/permissions.sh original > /tmp/suite-permissions-original.txt &&
    sh harness/api/permissions.sh --rust > /tmp/suite-permissions-rust.txt &&
    diff -q /tmp/suite-permissions-original.txt /tmp/suite-permissions-rust.txt
}
favorites_ab() {
  sh harness/api/favorites.sh original > /tmp/suite-favorites-original.txt &&
    sh harness/api/favorites.sh --rust > /tmp/suite-favorites-rust.txt &&
    diff -q /tmp/suite-favorites-original.txt /tmp/suite-favorites-rust.txt
}
warnings_ab() {
  sh harness/api/dag-warnings.sh original > /tmp/suite-warnings-original.txt &&
    sh harness/api/dag-warnings.sh --rust > /tmp/suite-warnings-rust.txt &&
    diff -q /tmp/suite-warnings-original.txt /tmp/suite-warnings-rust.txt
}
ui_ab() {
  sh harness/api/ui.sh original > /tmp/suite-ui-original.txt &&
    sh harness/api/ui.sh --rust > /tmp/suite-ui-rust.txt &&
    diff -q /tmp/suite-ui-original.txt /tmp/suite-ui-rust.txt
}
session_ab() {
  sh harness/api/session.sh original > /tmp/suite-session-original.txt &&
    sh harness/api/session.sh --rust > /tmp/suite-session-rust.txt &&
    diff -q /tmp/suite-session-original.txt /tmp/suite-session-rust.txt
}
users_ab() {
  sh harness/api/users.sh original > /tmp/suite-users-original.txt &&
    sh harness/api/users.sh --rust > /tmp/suite-users-rust.txt &&
    diff -q /tmp/suite-users-original.txt /tmp/suite-users-rust.txt
}
cli_fallback_ab() {
  sh harness/cli/fallback.sh original > /tmp/suite-cli-fallback-original.txt &&
    sh harness/cli/fallback.sh --rust > /tmp/suite-cli-fallback-rust.txt &&
    diff -q /tmp/suite-cli-fallback-original.txt /tmp/suite-cli-fallback-rust.txt
}
cli_admin_ab() {
  sh harness/cli/admin.sh original > /tmp/suite-cli-admin-original.txt &&
    sh harness/cli/admin.sh --rust > /tmp/suite-cli-admin-rust.txt &&
    diff -q /tmp/suite-cli-admin-original.txt /tmp/suite-cli-admin-rust.txt
}
cli_teams_ab() {
  sh harness/cli/teams.sh original > /tmp/suite-cli-teams-original.txt &&
    sh harness/cli/teams.sh --rust > /tmp/suite-cli-teams-rust.txt &&
    diff /tmp/suite-cli-teams-original.txt /tmp/suite-cli-teams-rust.txt &&
    # Both sides failing every command would compare equal too.
    grep -qx "Team 'team_a' created successfully." /tmp/suite-cli-teams-rust.txt
}
cli_config_interpolation_ab() {
  sh harness/cli/config-interpolation.sh original > /tmp/suite-cli-config-interpolation-original.txt &&
    sh harness/cli/config-interpolation.sh --rust > /tmp/suite-cli-config-interpolation-rust.txt &&
    diff /tmp/suite-cli-config-interpolation-original.txt /tmp/suite-cli-config-interpolation-rust.txt &&
    # Both sides failing every read would compare equal too.
    grep -qx '### interp ten0 exit=0' /tmp/suite-cli-config-interpolation-rust.txt
}
engine_args_ab() {
  sh harness/db/engine-args.sh original > /tmp/suite-engine-args-original.txt &&
    sh harness/db/engine-args.sh --rust > /tmp/suite-engine-args-rust.txt &&
    diff /tmp/suite-engine-args-original.txt /tmp/suite-engine-args-rust.txt
}
cli_db_shell_ab() {
  sh harness/cli/db-shell.sh original > /tmp/suite-cli-db-shell-original.txt &&
    sh harness/cli/db-shell.sh --rust > /tmp/suite-cli-db-shell-rust.txt &&
    diff -q /tmp/suite-cli-db-shell-original.txt /tmp/suite-cli-db-shell-rust.txt
}
auth_ab() {
  sh harness/api/auth.sh original > /tmp/suite-auth-original.txt &&
    sh harness/api/auth.sh --rust > /tmp/suite-auth-rust.txt &&
    diff -q /tmp/suite-auth-original.txt /tmp/suite-auth-rust.txt
}
writes_ab() {
  sh harness/api/writes.sh original > /tmp/suite-writes-original.txt &&
    sh harness/api/writes.sh --rust > /tmp/suite-writes-rust.txt &&
    diff -q /tmp/suite-writes-original.txt /tmp/suite-writes-rust.txt
}
native_writes_ab() {
  sh harness/api/native-writes.sh original > /tmp/suite-native-writes-original.txt &&
    sh harness/api/native-writes.sh --rust > /tmp/suite-native-writes-rust.txt &&
    diff -q /tmp/suite-native-writes-original.txt /tmp/suite-native-writes-rust.txt
}
hitl_ab() {
  sh harness/execution/hitl.sh original > /tmp/suite-hitl-original.txt &&
    sh harness/execution/hitl.sh --rust > /tmp/suite-hitl-rust.txt &&
    diff -q /tmp/suite-hitl-original.txt /tmp/suite-hitl-rust.txt
}
hitl_details_ab() {
  sh harness/api/hitl-details.sh original > /tmp/suite-hitl-details-original.txt &&
    sh harness/api/hitl-details.sh --rust > /tmp/suite-hitl-details-rust.txt &&
    diff -q /tmp/suite-hitl-details-original.txt /tmp/suite-hitl-details-rust.txt
}
task_state_store_ab() {
  sh harness/api/task-state-store.sh original > /tmp/suite-task-state-store-original.txt &&
    sh harness/api/task-state-store.sh --rust > /tmp/suite-task-state-store-rust.txt &&
    diff -q /tmp/suite-task-state-store-original.txt /tmp/suite-task-state-store-rust.txt
}
logs_ab() {
  sh harness/api/logs.sh original > /tmp/suite-logs-original.txt &&
    sh harness/api/logs.sh --rust > /tmp/suite-logs-rust.txt &&
    diff -q /tmp/suite-logs-original.txt /tmp/suite-logs-rust.txt
}
dependencies_ab() {
  sh harness/api/dependencies.sh original > /tmp/suite-dependencies-original.txt &&
    sh harness/api/dependencies.sh --rust > /tmp/suite-dependencies-rust.txt &&
    diff -q /tmp/suite-dependencies-original.txt /tmp/suite-dependencies-rust.txt
}
parse_ab() {
  sh harness/api/parse.sh original > /tmp/suite-parse-original.txt &&
    sh harness/api/parse.sh --rust > /tmp/suite-parse-rust.txt &&
    diff -q /tmp/suite-parse-original.txt /tmp/suite-parse-rust.txt
}
materialize_ab() {
  sh harness/api/materialize.sh original > /tmp/suite-materialize-original.txt &&
    sh harness/api/materialize.sh --rust > /tmp/suite-materialize-rust.txt &&
    diff -q /tmp/suite-materialize-original.txt /tmp/suite-materialize-rust.txt
}
trigger_params_ab() {
  sh harness/api/trigger-params.sh original > /tmp/suite-trigger-params-original.txt &&
    sh harness/api/trigger-params.sh --rust > /tmp/suite-trigger-params-rust.txt &&
    diff -q /tmp/suite-trigger-params-original.txt /tmp/suite-trigger-params-rust.txt
}
list_mapped_ab() {
  sh harness/api/list-mapped.sh original > /tmp/suite-list-mapped-original.txt &&
    sh harness/api/list-mapped.sh --rust > /tmp/suite-list-mapped-rust.txt &&
    diff -q /tmp/suite-list-mapped-original.txt /tmp/suite-list-mapped-rust.txt
}
upstream_events_ab() {
  sh harness/api/upstream-events.sh original > /tmp/suite-upstream-events-original.txt &&
    sh harness/api/upstream-events.sh --rust > /tmp/suite-upstream-events-rust.txt &&
    diff -q /tmp/suite-upstream-events-original.txt /tmp/suite-upstream-events-rust.txt
}
ops_reads_ab() {
  sh harness/api/ops-reads.sh original > /tmp/suite-ops-reads-original.txt &&
    sh harness/api/ops-reads.sh --rust > /tmp/suite-ops-reads-rust.txt &&
    diff -q /tmp/suite-ops-reads-original.txt /tmp/suite-ops-reads-rust.txt
}
event_logs_cursor_ab() {
  sh harness/api/event-logs-cursor.sh original > /tmp/suite-event-logs-cursor-original.txt &&
    sh harness/api/event-logs-cursor.sh --rust > /tmp/suite-event-logs-cursor-rust.txt &&
    diff -q /tmp/suite-event-logs-cursor-original.txt /tmp/suite-event-logs-cursor-rust.txt
}
clear_run_ab() {
  sh harness/api/clear-run.sh original > /tmp/suite-clear-run-original.txt &&
    sh harness/api/clear-run.sh --rust > /tmp/suite-clear-run-rust.txt &&
    diff -q /tmp/suite-clear-run-original.txt /tmp/suite-clear-run-rust.txt
}
dag_version_diff_ab() {
  sh harness/api/dag-version-diff.sh original > /tmp/suite-dag-version-diff-original.txt &&
    sh harness/api/dag-version-diff.sh --rust > /tmp/suite-dag-version-diff-rust.txt &&
    diff -q /tmp/suite-dag-version-diff-original.txt /tmp/suite-dag-version-diff-rust.txt
}
extra_links_ab() {
  sh harness/api/extra-links.sh original > /tmp/suite-extra-links-original.txt &&
    sh harness/api/extra-links.sh --rust > /tmp/suite-extra-links-rust.txt &&
    diff -q /tmp/suite-extra-links-original.txt /tmp/suite-extra-links-rust.txt
}
bulk_transactions_ab() {
  sh harness/api/bulk-transactions.sh original > /tmp/suite-bulk-transactions-original.txt &&
    sh harness/api/bulk-transactions.sh --rust > /tmp/suite-bulk-transactions-rust.txt &&
    diff /tmp/suite-bulk-transactions-original.txt /tmp/suite-bulk-transactions-rust.txt
}
clear_partitions_ab() {
  sh harness/api/clear-partitions.sh original > /tmp/suite-clear-partitions-original.txt &&
    sh harness/api/clear-partitions.sh --rust > /tmp/suite-clear-partitions-rust.txt &&
    diff -q /tmp/suite-clear-partitions-original.txt /tmp/suite-clear-partitions-rust.txt
}
bulk_clear_ab() {
  sh harness/api/bulk-clear.sh original > /tmp/suite-bulk-clear-original.txt &&
    sh harness/api/bulk-clear.sh --rust > /tmp/suite-bulk-clear-rust.txt &&
    diff -q /tmp/suite-bulk-clear-original.txt /tmp/suite-bulk-clear-rust.txt
}
plugins_ab() {
  sh harness/api/plugins.sh original > /tmp/suite-plugins-original.txt &&
    sh harness/api/plugins.sh --rust > /tmp/suite-plugins-rust.txt &&
    diff -q /tmp/suite-plugins-original.txt /tmp/suite-plugins-rust.txt
}
deadlines_ab() {
  sh harness/api/deadlines.sh original > /tmp/suite-deadlines-original.txt &&
    sh harness/api/deadlines.sh --rust > /tmp/suite-deadlines-rust.txt &&
    diff -q /tmp/suite-deadlines-original.txt /tmp/suite-deadlines-rust.txt
}
scheduler_deadlines_ab() {
  sh harness/scheduler/deadlines.sh original > /tmp/suite-scheduler-deadlines-original.txt &&
    sh harness/scheduler/deadlines.sh --rust > /tmp/suite-scheduler-deadlines-rust.txt &&
    diff -q /tmp/suite-scheduler-deadlines-original.txt /tmp/suite-scheduler-deadlines-rust.txt
}
backfills_create_ab() {
  sh harness/api/backfills-create.sh original > /tmp/suite-backfills-create-original.txt &&
    sh harness/api/backfills-create.sh --rust > /tmp/suite-backfills-create-rust.txt &&
    diff -q /tmp/suite-backfills-create-original.txt /tmp/suite-backfills-create-rust.txt
}
backfills_ab() {
  sh harness/api/backfills.sh original > /tmp/suite-backfills-original.txt &&
    sh harness/api/backfills.sh --rust > /tmp/suite-backfills-rust.txt &&
    diff -q /tmp/suite-backfills-original.txt /tmp/suite-backfills-rust.txt
}
asset_state_store_ab() {
  sh harness/api/asset-state-store.sh original > /tmp/suite-asset-state-store-original.txt &&
    sh harness/api/asset-state-store.sh --rust > /tmp/suite-asset-state-store-rust.txt &&
    diff -q /tmp/suite-asset-state-store-original.txt /tmp/suite-asset-state-store-rust.txt
}
reschedule_ab() {
  sh harness/scheduler/reschedule.sh original > /tmp/suite-reschedule-original.txt &&
    sh harness/scheduler/reschedule.sh --rust > /tmp/suite-reschedule-rust.txt &&
    diff -q /tmp/suite-reschedule-original.txt /tmp/suite-reschedule-rust.txt
}
start_from_trigger_ab() {
  sh harness/scheduler/start-from-trigger.sh original > /tmp/suite-start-from-trigger-original.txt &&
    sh harness/scheduler/start-from-trigger.sh --rust > /tmp/suite-start-from-trigger-rust.txt &&
    diff /tmp/suite-start-from-trigger-original.txt /tmp/suite-start-from-trigger-rust.txt
}
heartbeat_ab() {
  sh harness/scheduler/heartbeat.sh original >/dev/null 2>&1 &&
    sh harness/scheduler/heartbeat.sh --rust >/dev/null 2>&1 &&
    diff -q /tmp/heartbeat-original.txt /tmp/heartbeat---rust.txt
}
executors_ab() {
  sh harness/scheduler/executors.sh original > /tmp/suite-executors-original.txt &&
    sh harness/scheduler/executors.sh --rust > /tmp/suite-executors-rust.txt &&
    diff -q /tmp/suite-executors-original.txt /tmp/suite-executors-rust.txt &&
    sh harness/scheduler/executor-refusal.sh
}
local_executor_ab() {
  sh harness/scheduler/local-executor.sh original > /tmp/suite-local-executor-original.txt &&
    sh harness/scheduler/local-executor.sh --rust > /tmp/suite-local-executor-rust.txt &&
    diff -q /tmp/suite-local-executor-original.txt /tmp/suite-local-executor-rust.txt
}
task_instance_dry_run_ab() {
  sh harness/api/task-instance-dry-run.sh original > /tmp/suite-task-instance-dry-run-original.txt &&
    sh harness/api/task-instance-dry-run.sh --rust > /tmp/suite-task-instance-dry-run-rust.txt &&
    diff -q /tmp/suite-task-instance-dry-run-original.txt /tmp/suite-task-instance-dry-run-rust.txt
}
dag_run_wait_ab() {
  sh harness/api/dag-run-wait.sh original > /tmp/suite-dag-run-wait-original.txt &&
    sh harness/api/dag-run-wait.sh --rust > /tmp/suite-dag-run-wait-rust.txt &&
    diff -q /tmp/suite-dag-run-wait-original.txt /tmp/suite-dag-run-wait-rust.txt
}
task_group_patch_ab() {
  sh harness/api/task-group-patch.sh original > /tmp/suite-task-group-patch-original.txt &&
    sh harness/api/task-group-patch.sh --rust > /tmp/suite-task-group-patch-rust.txt &&
    diff -q /tmp/suite-task-group-patch-original.txt /tmp/suite-task-group-patch-rust.txt
}
tasks_ab() {
  sh harness/api/tasks.sh original > /tmp/suite-tasks-original.txt &&
    sh harness/api/tasks.sh --rust > /tmp/suite-tasks-rust.txt &&
    diff -q /tmp/suite-tasks-original.txt /tmp/suite-tasks-rust.txt
}
task_instance_settings_ab() {
  sh harness/api/task-instance-settings.sh original > /tmp/suite-task-instance-settings-original.txt &&
    sh harness/api/task-instance-settings.sh --rust > /tmp/suite-task-instance-settings-rust.txt &&
    diff -q /tmp/suite-task-instance-settings-original.txt /tmp/suite-task-instance-settings-rust.txt
}
compressed_dags_ab() {
  sh harness/api/compressed-dags.sh original > /tmp/suite-compressed-dags-original.txt &&
    sh harness/api/compressed-dags.sh --rust > /tmp/suite-compressed-dags-rust.txt &&
    diff -q /tmp/suite-compressed-dags-original.txt /tmp/suite-compressed-dags-rust.txt
}
all_native() {
  sh harness/canary/all-native.sh http://localhost:8080 > /tmp/suite-all-native.txt &&
    diff -q harness/canary/expected.txt /tmp/suite-all-native.txt
}
http_replay() {
  app replay harness/fixtures --build "sh $PWD/scripts/run-rust-server.sh"
}
cli_replay() {
  app replay harness/cli --build "sh $PWD/scripts/run-rust-cli.sh"
}

step "dagproc/parse" sh harness/dagproc/parse.sh
step "dagproc/serializer" sh harness/dagproc/serializer.sh
step "dagproc/pool" sh harness/dagproc/pool.sh
step "dagproc/next-run" sh harness/dagproc/next-run.sh
step "dagproc/bundles" sh harness/dagproc/bundles.sh
step "dagproc/bundle-daemon" sh harness/dagproc/bundle-daemon.sh
step "dagproc/discovery" sh harness/dagproc/discovery.sh
step "dagproc/discovery-gap" sh harness/dagproc/discovery_gap.sh
step "dagproc/write" sh harness/dagproc/write.sh
step "dagproc/watchers" sh harness/dagproc/watchers.sh
step "dagproc/daemon" sh harness/dagproc/daemon.sh
callbacks_ab() {
  sh harness/dagproc/callbacks.sh original > /tmp/suite-callbacks-original.txt &&
    sh harness/dagproc/callbacks.sh --rust > /tmp/suite-callbacks-rust.txt &&
    diff -q /tmp/suite-callbacks-original.txt /tmp/suite-callbacks-rust.txt
}
scheduler_stuck_queued_ab() {
  sh harness/scheduler/stuck-queued.sh original > /tmp/suite-scheduler-stuck-queued-original.txt &&
    sh harness/scheduler/stuck-queued.sh --rust > /tmp/suite-scheduler-stuck-queued-rust.txt &&
    diff /tmp/suite-scheduler-stuck-queued-original.txt /tmp/suite-scheduler-stuck-queued-rust.txt
}
scheduler_task_callbacks_ab() {
  sh harness/scheduler/task-callbacks.sh original > /tmp/suite-scheduler-task-callbacks-original.txt &&
    sh harness/scheduler/task-callbacks.sh --rust > /tmp/suite-scheduler-task-callbacks-rust.txt &&
    diff -q /tmp/suite-scheduler-task-callbacks-original.txt /tmp/suite-scheduler-task-callbacks-rust.txt
}
scheduler_mapped_ab() {
  sh harness/scheduler/mapped.sh > /tmp/suite-scheduler-mapped-original.txt &&
    sh harness/scheduler/mapped.sh --rust > /tmp/suite-scheduler-mapped-rust.txt &&
    diff -q /tmp/suite-scheduler-mapped-original.txt /tmp/suite-scheduler-mapped-rust.txt
}
scheduler_backfills_ab() {
  sh harness/scheduler/backfills.sh original > /tmp/suite-scheduler-backfills-original.txt &&
    sh harness/scheduler/backfills.sh --rust > /tmp/suite-scheduler-backfills-rust.txt &&
    diff -q /tmp/suite-scheduler-backfills-original.txt /tmp/suite-scheduler-backfills-rust.txt
}
scheduler_callbacks_ab() {
  sh harness/scheduler/callbacks.sh original > /tmp/suite-scheduler-callbacks-original.txt &&
    sh harness/scheduler/callbacks.sh --rust > /tmp/suite-scheduler-callbacks-rust.txt &&
    diff -q /tmp/suite-scheduler-callbacks-original.txt /tmp/suite-scheduler-callbacks-rust.txt
}
priority_ab() {
  sh harness/dagproc/priority.sh original > /tmp/suite-priority-original.txt &&
    sh harness/dagproc/priority.sh --rust > /tmp/suite-priority-rust.txt &&
    diff -q /tmp/suite-priority-original.txt /tmp/suite-priority-rust.txt
}
step "dagproc/errors" sh harness/dagproc/errors.sh
step "dagproc/write-errors" sh harness/dagproc/write-errors.sh
step "dagproc/priority" priority_ab
step "dagproc/callbacks" callbacks_ab
step "dagproc/incremental" sh harness/dagproc/incremental.sh
step "dagproc/config-options" sh harness/dagproc/config-options.sh
step "scheduler/callbacks" scheduler_callbacks_ab
step "scheduler/backfills" scheduler_backfills_ab
step "scheduler/deadlines" scheduler_deadlines_ab
step "scheduler/task-callbacks" scheduler_task_callbacks_ab
step "scheduler/stuck-queued" scheduler_stuck_queued_ab
step "scheduler/mapped" scheduler_mapped_ab
step "auth" cargo test --manifest-path crates/airflow-auth/Cargo.toml
step "daghash" cargo test --manifest-path crates/airflow-daghash/Cargo.toml
step "dagproc/serialized" sh harness/dagproc/serialized.sh
step "dags/manual-interval" sh harness/dags/manual-interval.sh
step "canary" canary_diff
step "execution/canary" execution_canary
step "execution/access-rule" sh harness/execution/access-rule.sh
step "execution/small-differences" sh harness/execution/small-differences.sh
step "execution/secrets" sh harness/execution/secrets.sh
step "execution/version-kwargs" sh harness/execution/version-kwargs.sh
step "execution/resume" sh harness/execution/resume.sh
step "execution/deferral" sh harness/execution/deferral.sh
[ -x harness/execution/routes.sh ] && step "execution/routes" sh harness/execution/routes.sh
[ -x harness/execution/missing-routes.sh ] && step "execution/missing-routes" sh harness/execution/missing-routes.sh
step "execution/trigger" sh harness/execution/trigger.sh
step "execution/state-store" sh harness/execution/state-store.sh
step "execution/asset-state-store" sh harness/execution/asset-state-store.sh
step "execution/assets" sh harness/execution/assets.sh
step "execution/asset-events" sh harness/execution/asset-events.sh
step "execution/asset-changes" sh harness/execution/asset-changes.sh
step "execution/dag-runs" sh harness/execution/dag-runs.sh
step "execution/reschedules" sh harness/execution/reschedules.sh
step "execution/supervisor-states" sh harness/execution/supervisor-states.sh
step "execution/hitl" hitl_ab
step "api/hitl-details" hitl_details_ab
step "api/task-state-store" task_state_store_ab
step "api/logs" logs_ab
step "api/dependencies" dependencies_ab
step "api/asset-state-store" asset_state_store_ab
step "api/parse" parse_ab
step "api/materialize" materialize_ab
step "api/trigger-params" trigger_params_ab
step "api/list-mapped" list_mapped_ab
step "api/upstream-events" upstream_events_ab
step "api/ops-reads" ops_reads_ab
step "api/event-logs-cursor" event_logs_cursor_ab
step "api/clear-run" clear_run_ab
step "api/bulk-clear" bulk_clear_ab
step "api/bulk-transactions" bulk_transactions_ab
step "api/clear-partitions" clear_partitions_ab
step "api/dag-version-diff" dag_version_diff_ab
step "api/extra-links" extra_links_ab
step "api/backfills" backfills_ab
step "api/backfills-create" backfills_create_ab
step "api/plugins" plugins_ab
step "api/docs-pages" bash harness/api/docs-pages.sh
step "api/deadlines" deadlines_ab
step "api/xcom" xcom_ab
step "api/list-filters" list_filters_ab
step "api/fab-manager" bash harness/api/fab-manager.sh
step "api/default-connections" bash harness/api/default-connections.sh
step "api/batch-lists" bash harness/api/batch-lists.sh
step "api/run-delete" run_delete_ab
step "api/mapped-creation" mapped_creation_ab
step "api/mutation-hook" mutation_hook_ab
step "api/updated-at" updated_at_ab
step "api/permissions" permissions_ab
step "api/warnings" warnings_ab
step "api/favorites" favorites_ab
step "api/ui" ui_ab
step "api/dag-details" bash harness/api/dag-details.sh
step "api/session" session_ab
step "api/users" users_ab
step "cli/fallback" cli_fallback_ab
step "cli/admin" cli_admin_ab
step "cli/db-shell" cli_db_shell_ab
step "cli/teams" cli_teams_ab
step "cli/config-interpolation" cli_config_interpolation_ab
step "db/engine-args" engine_args_ab
step "api/auth" auth_ab
step "api/token" bash harness/api/token.sh
step "api/writes" writes_ab
step "api/native-writes" native_writes_ab
step api/listeners bash harness/api/listeners.sh
# Multi-team (their own PostgreSQL and reference api-server): each script compares by itself.
step "api/teams-writes-admin" sh harness/api/teams-writes-admin.sh
step "api/teams-writes-bulk" sh harness/api/teams-writes-bulk.sh
step "api/teams-writes-ui" sh harness/api/teams-writes-ui.sh
step "api/connection-test" bash harness/api/connection-test.sh
step "api/metadata" sh harness/api/metadata.sh
step "api/task-instance-dry-run" task_instance_dry_run_ab
step "api/dag-run-wait" dag_run_wait_ab
step "api/task-group-patch" task_group_patch_ab
step "api/tasks" tasks_ab
step "api/task-instance-settings" task_instance_settings_ab
step "api/compressed-dags" compressed_dags_ab
step "api/compressed-dags-scale" sh harness/api/compressed-dags.sh --scale
step "worker/redis-tls" sh harness/worker/redis-tls.sh
step "worker/pidbox" sh harness/worker/pidbox.sh
step "worker/preimport" sh harness/worker/preimport.sh
step "worker/canary" worker_canary
step "worker/local" sh harness/worker/local.sh
step "worker/concurrency" sh harness/worker/concurrency.sh
step "worker/bridge" sh harness/worker/bridge.sh
step "worker/secrets" sh harness/worker/secrets.sh
step "worker/hardening" sh harness/worker/hardening.sh
step "worker/queues" sh harness/worker/queues.sh
step "worker/mixed_queue" bash harness/worker/mixed_queue.sh
step "worker/late_ack" sh harness/worker/late_ack.sh
step "worker/results" sh harness/worker/results.sh
step "worker/executor_events" sh harness/worker/executor_events.sh
step "worker/warm_shutdown" sh harness/worker/warm_shutdown.sh
step "triggerer/run" triggerer_ab
step "scheduler/canary" scheduler_canary
step "scheduler/config-options" sh harness/scheduler/config-options.sh
step "scheduler/auto-pause" sh harness/scheduler/auto-pause.sh
step "scheduler/dag-changed" sh harness/scheduler/dag-changed.sh
step "scheduler/core-state" sh harness/scheduler/core-state.sh
step "scheduler/task-limits" sh harness/scheduler/task-limits.sh
step "scheduler/scheduled-run" scheduled_run
step "scheduler/plugin-timetable" bash harness/scheduler/plugin-timetable.sh
step "scheduler/run-listeners" bash harness/scheduler/run-listeners.sh
step "scheduler/drain" sh harness/scheduler/drain.sh --rust
step "scheduler/heartbeat" heartbeat_ab
step "scheduler/start-from-trigger" start_from_trigger_ab
step "scheduler/executors" executors_ab
step "scheduler/local-executor" local_executor_ab
step "scheduler/reschedule" reschedule_ab
step "scheduler/asset-runs" sh harness/scheduler/asset-runs.sh
step "triggerer/deadline-callback" sh scripts/deadline_trigger_probe.sh
step "scheduler/executor-callback" sh scripts/executor_trigger_probe.sh
step "canary/all-native" all_native
step "no-python/inventory" bash harness/no-python/run.sh
step "schema-parity" bash scripts/check-schema-parity.sh
if [ "$WITH_REPLAY" = "1" ]; then
  step "http-replay" http_replay
  step "cli-replay" cli_replay
fi

if [ "$LIST_GROUPS" = "1" ]; then
  # One line per group: the steps it runs, in declaration order. Longest step first into the
  # lightest group, by the seconds of harness/step-seconds.txt; a step not listed there counts
  # as 120 s.
  grouped=()
  while IFS= read -r line; do
    grouped+=("$line")
  done < <(
    printf '%s\n' ${names[@]+"${names[@]}"} |
      awk 'FILENAME != "-" { seconds[$1] = $2; next }
        NF { print (($1 in seconds) ? seconds[$1] : 120), FNR, $1 }' harness/step-seconds.txt - |
      sort -k1,1nr -k2,2n |
      awk -v n="$NIGHTLY_GROUPS" '{
        best = 0
        for (g = 1; g < n; g++) if (load[g] + 0 < load[best] + 0) best = g
        load[best] += $1
        print best, $2, $3
      }' |
      sort -k1,1n -k2,2n |
      awk -v n="$NIGHTLY_GROUPS" '{ line[$1] = line[$1] (line[$1] == "" ? "" : " ") $3 }
        END { for (g = 0; g < n; g++) print line[g] }'
  )
  # Every step exactly once: together the groups are the whole list, none twice.
  for line in "${grouped[@]}"; do
    printf '%s\n' "$line" | tr ' ' '\n' | grep -v '^$'
  done | sort > /tmp/harness-groups.txt
  printf '%s\n' ${names[@]+"${names[@]}"} | sort > /tmp/harness-steps.txt
  if ! cmp -s /tmp/harness-groups.txt /tmp/harness-steps.txt; then
    echo "the groups do not cover the step list exactly once" >&2
    diff /tmp/harness-steps.txt /tmp/harness-groups.txt >&2 || true
    exit 1
  fi
  printf '%s\n' "${grouped[@]}"
  exit 0
fi

echo
if [ "${#failures[@]}" -eq 0 ]; then
  if [ -n "$ONLY" ]; then
    [ "$ran" -eq 0 ] && { echo "NO STEP MATCHED: $ONLY"; exit 1; }
    echo "SELECTED GOLDENS PASS ($ran steps, filter: $ONLY)"
  else
    echo "ALL GOLDENS PASS"
  fi
  exit 0
fi
printf 'FAILED: %s\n' "${failures[*]}"
echo "logs: /tmp/suite-*.log"
exit 1
