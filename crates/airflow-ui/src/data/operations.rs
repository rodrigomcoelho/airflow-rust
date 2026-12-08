//! The operations the data layer keys by.
//!
//! Names match the generated TanStack key constants, so invalidation and cache keys read the same
//! as the upstream pages: `usePoolServiceGetPoolsKey` is `"PoolServiceGetPools"`
//! (`openapi-gen/queries/common.ts:368,910,1036`).
//!
//! The constants and key functions are one per line and alphabetical: a unit inserts its own
//! entries in their slot instead of appending at the end.

use crate::data::key::QueryKey;

pub const ASSET_LIST: &str = "AssetServiceGetAssetsUi";
pub const BUNDLE_DETAIL: &str = "DagBundleServiceGetDagBundle";
pub const BUNDLE_FILES: &str = "DagBundleServiceGetDagBundleFiles";
pub const BUNDLE_LIST: &str = "DagBundleServiceGetDagBundles";
pub const CONFIG: &str = "ConfigServiceGetConfigs";
pub const CONNECTION_HOOK_META: &str = "ConnectionServiceHookMetaData";
pub const CONNECTION_LIST: &str = "ConnectionServiceGetConnections";
pub const DAG_FOLDERS: &str = "DagServiceGetDagFolders";
pub const DAG_LIST: &str = "DagServiceGetDagsUi";
pub const DAG_RECENT_TASK_STATE_COUNTS: &str = "DagServiceGetRecentTaskInstanceStateCountsUi";
pub const DAG_RUN_STATE_COUNTS: &str = "DagServiceGetDagRunStateCountsUi";
pub const DEADLINE_LIST: &str = "DeadlineServiceGetDeadlines";
pub const EVENT_LOG_LIST: &str = "EventLogServiceGetEventLogs";
pub const HITL_DETAIL_LIST: &str = "TaskInstanceServiceGetHitlDetails";
pub const POOL_LIST: &str = "PoolServiceGetPools";
pub const VARIABLE_LIST: &str = "VariableServiceGetVariables";

/// `useConfigServiceGetConfigsKey` (`queries/useConfig.tsx:18-24`).
pub fn config_key() -> QueryKey {
    QueryKey::new(CONFIG)
}

/// `usePoolServiceGetPoolsKey`: the operation plus the canonical query the page sends.
pub fn pool_list_key(params: &airflow_ui_api::QueryParams) -> QueryKey {
    QueryKey::new(POOL_LIST).params(
        params
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string())),
    )
}

/// `useVariableServiceGetVariablesKey` with no filters; pages add their table parameters once the
/// native BFF applies them (RT-25).
pub fn variable_list_key() -> QueryKey {
    QueryKey::new(VARIABLE_LIST)
}
