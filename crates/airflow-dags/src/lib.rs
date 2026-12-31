//! Dag families served from the metadata database.
#![recursion_limit = "256"]

pub mod api_error;
pub mod batch;
pub mod bulk;
pub mod bundle_links;
pub mod calendar_planned;
pub mod clear;
mod clear_api;
mod cursor;
pub mod dag_delete;
pub mod dag_details;
pub mod dag_exists;
pub mod dag_favorite;
pub mod dag_list;
pub mod dag_run_patch;
pub mod dag_runs;
pub mod dag_sources;
pub mod dag_stats;
pub mod dag_version_diff;
pub mod dag_versions;
pub mod dag_warnings;
pub mod dags_write;
pub mod deadlines;
pub mod dependencies;
pub mod executor_config;
pub mod extra_links;
pub mod hitl;
pub mod hitl_params;
pub mod log_template;
pub mod logs;
pub mod metadata;
mod one_shot_child;
pub mod params;
pub mod parse;
pub mod port;
pub mod query;
mod served_logs;
pub mod stringify;
pub mod task_carrier;
pub mod task_coordinates;
pub mod task_instance_history;
pub mod task_instance_patch;
pub mod task_instances;
pub mod task_log_path;
pub mod task_scope;
pub mod task_settings;
pub mod task_state_store;
pub mod tasks;
pub mod ti_mutation;
pub mod timetable_child;
pub mod verify_integrity;
pub mod xcom_write;
pub mod xcoms;

pub use api_error::ApiError;
pub use calendar_planned::{MAX_PLANNED_RUNS, PlannedGranularity, planned_runs};
pub use clear::{
    BackfillReprocess, BulkClear, ClearError, apply_backfill_reprocess, bulk_clear,
    bulk_clear_body_parse_failed, bulk_clear_entities, bulk_clear_needs_proxy, clear_partitions,
    clear_partitions_needs_proxy, clear_run, clear_run_needs_proxy, clear_task_instances,
    clear_task_instances_needs_proxy, parse_bulk_clear, prepare_backfill_reprocess,
    validate_bulk_clear,
};
pub use clear_api::supersede_restarting_attempt;
pub use dag_delete::{DeleteDagError, delete_dag};
pub use dag_details::{dag_details, details, has_serialized_dag};
pub use dag_favorite::{FavoriteError, set_favorite};
pub use dag_list::{
    DagCollection, ListError, ListParams, get_dag, list, list_dags, list_dags_scoped,
    needs_reference, parse_params,
};
pub use dag_run_patch::patch_dag_run;
pub use dag_runs::{
    DagRunCollection, DagRunListParams, DeleteRunError, WaitLine, dag_run, dag_runs,
    dag_runs_scoped, delete_run, parse_run_params, parse_run_params_unchecked, wait_line,
};
pub use dag_sources::{Accept, dag_source, negotiate};
pub use dag_stats::{DagStatsCollection, dag_stats, parse_stats_params};
pub use dag_version_diff::{DEFAULT_MAX_CHANGES, DiffError, diff};
pub use dag_versions::{
    DagVersionCollection, dag_version, dag_versions, dag_versions_scoped, parse_version_params,
};
pub use dag_warnings::{
    DagWarningCollection, WarningError, WarningParams, parse_warning_params, warnings,
    warnings_scoped,
};
pub use dags_write::{
    CreateTaskInstancesError, create_task_instances, dag_has_unsupported_executor_config,
};
pub use dags_write::{RunKind, TriggeredBy, create_dag_run, patch_dag};
pub use deadlines::create_for_run as create_run_deadlines;
pub use extra_links::{
    extra_links, native as extra_links_native, parse_query as parse_extra_links_query,
};
pub use metadata::{
    fab_login_config, fetch as fetch_metadata, fetch_plugins as fetch_plugins_metadata,
    native as metadata_native, ui_translations,
};
pub use port::{
    DagBundle, TAG_APPLIED_KEYS, TagCollection, TagParams, bundle_collection, bundles, dag_tags,
    dag_tags_query, dag_tags_query_scoped, dag_tags_scoped, parse_tag_params, tags, tags_scoped,
};
pub use task_coordinates::resolve_scope;
pub use task_instance_history::{task_instance_tries, task_instance_try};
pub use task_instance_patch::{patch_needs_proxy, patch_task_group, patch_task_instance};
pub use task_instances::{
    TaskInstanceCollection, TaskInstanceListParams, delete_task_instance_attempts,
    mapped_task_instances, parse_mapped_list_params, parse_ti_list_params,
    parse_ti_list_params_unchecked, parse_ti_params, task_instances, task_instances_for,
    task_instances_for_scoped,
};
pub use tasks::{TaskCollection, dag_task, dag_tasks};
pub use xcoms::{
    XcomCollection, XcomDetail, XcomDetailOptions, XcomListParams, parse_xcom_params, xcom_detail,
    xcom_detail_scoped, xcom_entries, xcom_entries_scoped,
};

/// `_create_orm_dagrun`: the Dag row's bundle version, unless the Dag disables versioning.
pub fn resolved_bundle_version(
    serialized: &serde_json::Value,
    dag_bundle_version: Option<&str>,
) -> Option<String> {
    if serialized["disable_bundle_versioning"].as_bool() == Some(true) {
        None
    } else {
        dag_bundle_version.map(str::to_string)
    }
}
