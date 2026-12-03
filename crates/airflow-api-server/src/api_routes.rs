//! The `paths` of the recorded 3.4.0 OpenAPI (94 entries). The front
//! door uses it to answer the reference's GET catch-all without the original
//! (`core_api/app.py:221-224`): a path that matches no route here is the `404` the original returns,
//! while a matched one still proxies until its unit is ported. The six `{name:path}` routes are
//! marked by hand: FastAPI strips the converter from the OpenAPI path (`xcom.py:97`, `variables.py:56`,
//! `connections.py`, `pools.py:55`, `asset_state_store.py:124`, `task_state_store.py:232`).

pub const PATHS: &[&str] = &[
    "/api/v2/assets",
    "/api/v2/assets/aliases",
    "/api/v2/assets/aliases/{asset_alias_id}",
    "/api/v2/assets/events",
    "/api/v2/assets/{asset_id}",
    "/api/v2/assets/{asset_id}/materialize",
    "/api/v2/assets/{asset_id}/queuedEvents",
    "/api/v2/assets/{asset_id}/state-store",
    "/api/v2/assets/{asset_id}/state-store/{key:path}",
    "/api/v2/auth/login",
    "/api/v2/auth/logout",
    "/api/v2/backfills",
    "/api/v2/backfills/dry_run",
    "/api/v2/backfills/{backfill_id}",
    "/api/v2/backfills/{backfill_id}/cancel",
    "/api/v2/backfills/{backfill_id}/dag_runs",
    "/api/v2/backfills/{backfill_id}/pause",
    "/api/v2/backfills/{backfill_id}/unpause",
    "/api/v2/config",
    "/api/v2/config/section/{section}/option/{option}",
    "/api/v2/connections",
    "/api/v2/connections/defaults",
    "/api/v2/connections/enqueue-test",
    "/api/v2/connections/test",
    "/api/v2/connections/{connection_id:path}",
    "/api/v2/dagBundles",
    "/api/v2/dagBundles/{bundle_name}",
    "/api/v2/dagBundles/{bundle_name}/files",
    "/api/v2/dagSources/{dag_id}",
    "/api/v2/dagStats",
    "/api/v2/dagTags",
    "/api/v2/dagWarnings",
    "/api/v2/dags",
    "/api/v2/dags/bulk",
    "/api/v2/dags/{dag_id}",
    "/api/v2/dags/{dag_id}/assets/queuedEvents",
    "/api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents",
    "/api/v2/dags/{dag_id}/clearDagRuns",
    "/api/v2/dags/{dag_id}/clearPartitions",
    "/api/v2/dags/{dag_id}/clearTaskInstances",
    "/api/v2/dags/{dag_id}/dagRuns",
    "/api/v2/dags/{dag_id}/dagRuns/list",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/list",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{key:path}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{xcom_key:path}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries/{task_try_number}",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents",
    "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait",
    "/api/v2/dags/{dag_id}/dagVersions",
    "/api/v2/dags/{dag_id}/dagVersions/diff",
    "/api/v2/dags/{dag_id}/dagVersions/{version_number}",
    "/api/v2/dags/{dag_id}/details",
    "/api/v2/dags/{dag_id}/favorite",
    "/api/v2/dags/{dag_id}/tasks",
    "/api/v2/dags/{dag_id}/tasks/{task_id}",
    "/api/v2/dags/{dag_id}/unfavorite",
    "/api/v2/eventLogs",
    "/api/v2/eventLogs/{event_log_id}",
    "/api/v2/importErrors",
    "/api/v2/importErrors/{import_error_id}",
    "/api/v2/jobs",
    "/api/v2/monitor/health",
    "/api/v2/parseDagFile/{file_token}",
    "/api/v2/plugins",
    "/api/v2/plugins/importErrors",
    "/api/v2/pools",
    "/api/v2/pools/{pool_name:path}",
    "/api/v2/providers",
    "/api/v2/variables",
    "/api/v2/variables/{variable_key:path}",
    "/api/v2/version",
];

/// Whether an already percent-encoded URI path names one of the reference API routes.
pub fn known(path: &str) -> bool {
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    PATHS.iter().any(|pattern| path_matches(pattern, &segments))
}

fn path_matches(pattern: &str, segments: &[&str]) -> bool {
    let pattern: Vec<&str> = pattern.trim_start_matches('/').split('/').collect();
    match_from(&pattern, segments)
}

fn match_from(pattern: &[&str], segments: &[&str]) -> bool {
    let Some((head, rest)) = pattern.split_first() else {
        return segments.is_empty();
    };
    // A `{name:path}` parameter swallows the remaining (non-empty) segments and is always last.
    if head.ends_with(":path}") {
        return rest.is_empty()
            && !segments.is_empty()
            && segments.iter().all(|segment| !segment.is_empty());
    }
    let Some((segment, tail)) = segments.split_first() else {
        return false;
    };
    if head.starts_with('{') {
        !segment.is_empty() && match_from(rest, tail)
    } else {
        *head == *segment && match_from(rest, tail)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_static_and_parameterized_routes() {
        assert!(known("/api/v2/version"));
        assert!(known("/api/v2/dags/canary/dagRuns/canary_manual_1"));
        assert!(known(
            "/api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances/bash/xcomEntries/a/b"
        ));
        assert!(known("/api/v2/dags"));
        assert!(!known("/api/v2/dags/"));
        assert!(!known("/api/v2/stra%C3%9Fe"));
        assert!(!known("/api/v2/config/section/core/option/"));
        assert!(!known("/api/v2//health"));
        assert!(!known("/api/v2"));
    }
}
