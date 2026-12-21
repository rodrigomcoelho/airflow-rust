//! `/ui/api/*` server functions, one module per page unit.
//!
//! ADR-118: server functions never call the Python fallback; they call `airflow-api-core`
//! in-process. Auth: every function resolves the caller from the request cookie/Bearer and
//! enforces the same FAB permission as the REST route; mutations also run the same-origin check
//! from `docs/research/ui-dioxus-fullstack.md` §2.4.
//!
//! Success responses are always HTTP 200 with the JSON entity; a non-2xx is carried by
//! `ServerFnError.code`, which the Dioxus client decodes into `QueryError`. That is a server
//! function contract, not the REST contract: the REST routes keep their exact 201/204 statuses.
//!
//! A unit owns its file: add `pub(crate) mod <unit>;` in the sorted list below, then re-export its
//! functions and body types here. The facade keeps `crate::data::server_fns::<fn>` call sites
//! unchanged, so a new unit never edits another unit's registrations.

pub(crate) mod asset;
pub(crate) mod assets;
pub(crate) mod backfills;
pub(crate) mod browse;
pub(crate) mod bundles;
pub(crate) mod calendar;
pub(crate) mod common;
pub(crate) mod connections;
pub(crate) mod dag;
pub(crate) mod dag_code;
pub(crate) mod pools;
pub(crate) mod required_actions;
pub(crate) mod run;
pub(crate) mod shell;
pub(crate) mod task_instance;
pub(crate) mod task_pages;
pub(crate) mod variables;

pub use assets::{assets, create_asset_event, materialize_asset};
pub use backfills::{
    backfill, backfill_dag_runs, backfills, cancel_backfill, create_backfill, dry_run_backfill,
    pause_backfill, unpause_backfill,
};
pub use browse::{deadlines, event_logs};
pub use bundles::{dag_bundle, dag_bundle_files, dag_bundles};
pub use calendar::{
    CALENDAR, CALENDAR_DEADLINES, calendar, calendar_deadlines, calendar_key, deadlines_key,
};
#[cfg(feature = "server")]
pub(crate) use common::{api_error, internal_error};
pub use connections::{
    BulkDeleteBody, BulkDeleteError, BulkDeleteFields, BulkDeleteResponse, BulkDeleteResult,
    ConnectionBody, ConnectionUpdateBody, bulk_delete_connections, connection_hook_meta,
    connections, create_connection, delete_connection, test_connection, update_connection,
};
pub use dag::{
    ASSET_EVENTS, AssetEventCollection, AssetEventDagRun, AssetEventRow, DAG_RUNS,
    DAG_TASK_INSTANCES, DAG_TASKS, TaskCollection, TaskInstanceCollection, TaskInstanceRow,
    TaskRow, asset_events, asset_events_key, dag_runs_key, task_instances, task_instances_key,
    tasks, tasks_key,
};
pub use dag_code::{
    DAG_SOURCE, DAG_VERSION_DIFF, DAG_VERSIONS, DagSourceRow, DagVersionCollection, DagVersionDiff,
    DagVersionDiffChange, SerializerVersions, dag_source, dag_source_key, dag_version_diff,
    dag_version_diff_key, dag_versions, dag_versions_key,
};
pub use pools::{PoolBody, PoolUpdate, create_pool, delete_pool, pools, update_pool};
pub use required_actions::{required_actions, required_actions_scoped, respond_required_action};
pub use run::{
    CallbackLogs, DagRunStats, DurationStats, callback_logs, callback_logs_key, dag_run_stats,
    dag_run_stats_key, upstream_asset_events, upstream_asset_events_key,
};
pub use run::{dag_run as dag_run_detail, dag_run_key as dag_run_detail_key};
pub use shell::{GenerateTokenResponse, config, generate_token, shell};
pub use task_instance::{
    TASK_INSTANCE, TASK_INSTANCE_DEPENDENCIES, TASK_INSTANCE_HITL, TASK_INSTANCE_LINKS,
    TASK_INSTANCE_LOGS, TASK_INSTANCE_TRIES, TASK_INSTANCE_TRY, TaskDependencies, TaskDependency,
    TaskLinks, TaskTry, TaskTryCollection, dependencies_key, hitl_key, links_key, logs_key,
    task_instance, task_instance_dependencies, task_instance_hitl, task_instance_key,
    task_instance_links, task_instance_logs, task_instance_tries, task_instance_try, tries_key,
    try_key,
};
pub use task_pages::{
    TASK_HITL, TASK_INSTANCES, TaskHitl, task_hitl, task_hitl_key,
    task_instances as task_instances_scoped, task_instances_key as task_instances_scoped_key,
};
pub use variables::{
    BulkOnExistence, BulkOnNonExistence, VariableBody, VariableBulkAction, VariableBulkBody,
    VariableBulkError, VariableBulkResponse, VariableBulkResult, VariableUpdate, bulk_variables,
    create_variable, delete_variable, update_variable, variables,
};
