//! Pure projection of `serialized_dag.data` onto the static columns of the `dag` row.
//!
//! The dag-processor's `DagModelOperation.update_dags`
//! (`reference/airflow/airflow-core/src/airflow/dag_processing/collection.py:758-849`) copies a
//! fixed set of attributes from a `LazyDeserializedDAG` into `DagModel`. This crate reproduces the
//! part that depends only on the serialized document. [`project`] takes the inner `data` object of
//! a `serialized_dag` row (`{"__version__": 3, "dag": {...}}`) and returns a [`DagRow`] whose field
//! names and JSON shapes are the `dag` columns.
//!
//! Per-column source:
//!
//! | column | source |
//! |--------|--------|
//! | `description` | `dag.description` |
//! | `owners` | `LazyDeserializedDAG.owner` (`", ".join` of the non-empty task owners) or the `[operators] default_owner` fallback (`"airflow"`) |
//! | `dag_display_name` | `dag.dag_display_name` when it differs from `dag_id`, else `NULL` |
//! | `timetable_type` | class name for core/SDK timetables, full import path for plugins |
//! | `timetable_summary` | the timetable's `summary` property |
//! | `timetable_description` | the timetable's `description` property (the cron descriptor is ported only for the shapes listed in [`port`]) |
//! | `timetable_partitioned` | `timetable.partitioned` |
//! | `timetable_periodic` | `timetable.periodic` |
//! | `timetable_asset_gated` | `timetable.asset_gated` |
//! | `partition_mapper_info` | `PartitionedAssetTimetable.partition_mapper_info` |
//! | `asset_expression` | `timetable.asset_condition.as_expression()`, without ORM asset ids |
//! | `deadline` | the inline deadline-alert definitions, when the document still carries them |
//! | `max_active_tasks` | `dag.max_active_tasks`, defaulting to `[core] max_active_tasks_per_dag` (16) |
//! | `max_active_runs` | `dag.max_active_runs`, defaulting to `[core] max_active_runs_per_dag` (16) |
//! | `max_consecutive_failed_dag_runs` | `dag.max_consecutive_failed_dag_runs`, defaulting to `[core] max_consecutive_failed_dag_runs_per_dag` (0) |
//! | `has_task_concurrency_limits` | `LazyDeserializedDAG.has_task_concurrency_limits` |
//! | `fail_fast` | `dag.fail_fast`, defaulting to `false` |
//! | `allowed_run_types` | sorted `dag.allowed_run_types`, `NULL` when empty |
//!
//! Out of scope: the runtime/state columns, which are written from the parse session, the bundle,
//! or the scheduler and are not a function of `data`: `dag_id` (the caller's input), `is_paused`,
//! `is_draining`, `is_stale`, `exceeds_max_non_backfill`, `last_parsed_time`,
//! `last_parse_duration`, `last_expired`, `fileloc`, `relative_fileloc`, `bundle_name`,
//! `bundle_version`, `has_import_errors`, `next_dagrun`, `next_dagrun_data_interval_start`,
//! `next_dagrun_data_interval_end`, `next_dagrun_partition_key`, `next_dagrun_partition_date` and
//! `next_dagrun_create_after`. Timestamps and `next_dagrun*` stay in Python per ADR-033/036.
//!
//! Documented gaps (also reported per row in [`Gaps`]):
//!
//! * `deadline`: `SerializedDagModel` rewrites the definition list to `deadline_alert` UUIDs before
//!   writing `serialized_dag`, while the `dag` row keeps the definition objects (the
//!   `DagModel.deadline` setter passes dict items through). Rebuilding the definitions needs the
//!   `deadline_alert` table, so a UUID list projects to `None` ([`Gaps::deadline_unresolved`]).
//! * `asset_expression`: `update_dag_asset_expression` injects `asset.id` from the `asset` table
//!   after `update_dags`. The pure shape is kept and the ids are omitted
//!   ([`Gaps::asset_expression_ids_missing`]).
//! * Custom timetable: only the stored `__var` is available, so `summary`, `description` and
//!   `periodic` fall back to the protocol defaults ([`Gaps::timetable_assumed`]).
//! * A cron shape outside the ported descriptor returns `None` for the description
//!   ([`Gaps::timetable_unresolved`]).
//! * More than one distinct task owner: Python joins a `set`, whose iteration order is not
//!   reproducible ([`Gaps::owners_order_undefined`]).
//! * A custom partition mapper: `is_rollup` is a class attribute, assumed `false`
//!   ([`Gaps::partition_mapper_rollup_assumed`]).

#![deny(unsafe_code)]
//!
//! [`port`] is pure; [`write`] adds the `dag`/`dag_tag` upsert.

pub mod assets;
pub mod port;
pub mod write;

pub use port::{
    DagRow, Gaps, PartitionMapperInfo, ProjectError, project, to_json, validate_config,
};
pub use write::{Facts, NextRun, WriteError, sync_owner_links_many, sync_tags_many, upsert_dag};
