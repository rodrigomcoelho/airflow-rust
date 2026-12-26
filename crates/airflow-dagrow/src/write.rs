//! `DagModelOperation.add_dags` + `update_dags` for the `dag` and `dag_tag` tables.
//!
//! Sources: `dag_processing/collection.py:89-106` (`_create_orm_dags`: `is_paused` only on insert),
//! `:758-849` (`update_dags`: every other column), `:210-215` (`_update_dag_tags`), and
//! `models/dag.py:326-330` (column defaults: `is_paused_at_creation`, `is_stale`).
//!
//! Runtime facts that the serialized document cannot supply arrive in [`Facts`]: the bundle and
//! file coordinates, the parse duration, import-error/stale state, `exceeds_max_non_backfill` and
//! the next slot the timetable computed (ADR-033). The projection itself is [`crate::project`].

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Postgres, Transaction};

use crate::DagRow;

/// The next slot, as the dag-processor computes it (`collection.py:833-835`, `models/dag.py:851-895`).
#[derive(Debug, Default, Clone)]
pub struct NextRun {
    pub logical_date: Option<DateTime<Utc>>,
    pub data_interval_start: Option<DateTime<Utc>>,
    pub data_interval_end: Option<DateTime<Utc>>,
    pub create_after: Option<DateTime<Utc>>,
    pub partition_key: Option<String>,
    pub partition_date: Option<DateTime<Utc>>,
}

/// Everything `update_dags` writes that is not a function of the serialized document.
#[derive(Debug, Clone)]
pub struct Facts {
    pub bundle_name: String,
    pub bundle_version: Option<String>,
    pub fileloc: String,
    pub relative_fileloc: Option<String>,
    pub last_parse_duration: Option<f64>,
    pub has_import_errors: bool,
    pub exceeds_max_non_backfill: bool,
    /// `[core] dags_are_paused_at_creation`, used only when the DAG does not decide.
    pub is_paused_at_creation: bool,
    /// `dag.is_paused_upon_creation`, null when the DAG leaves it to the deployment.
    pub is_paused_upon_creation: Option<bool>,
    pub next: Option<NextRun>,
}

#[derive(Debug)]
pub enum WriteError {
    Serialize(serde_json::Error),
    Database(sqlx::Error),
    /// A serialized document could not be projected (asset references, asset expression).
    Project(crate::ProjectError),
    /// An asset reference names an asset that was not collected in the same batch.
    MissingAsset(String),
    /// A watcher trigger's kwargs could not be encrypted with `[core] fernet_key`.
    Encrypt(String),
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WriteError::Serialize(err) => write!(formatter, "cannot serialise a dag column: {err}"),
            WriteError::Database(err) => write!(formatter, "database error: {err}"),
            WriteError::Project(err) => write!(formatter, "cannot read asset data: {err}"),
            WriteError::MissingAsset(name) => write!(formatter, "asset {name} was not collected"),
            WriteError::Encrypt(detail) => {
                write!(formatter, "cannot encrypt the trigger kwargs: {detail}")
            }
        }
    }
}

impl std::error::Error for WriteError {}

impl From<sqlx::Error> for WriteError {
    fn from(err: sqlx::Error) -> Self {
        WriteError::Database(err)
    }
}

impl From<crate::ProjectError> for WriteError {
    fn from(err: crate::ProjectError) -> Self {
        WriteError::Project(err)
    }
}

impl From<serde_json::Error> for WriteError {
    fn from(err: serde_json::Error) -> Self {
        WriteError::Serialize(err)
    }
}

/// Insert or update one `dag` row. `is_paused` is written on insert only; a deployment sets it
/// once and the UI owns it afterwards (`_create_orm_dags` vs `update_dags`).
pub async fn upsert_dag(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    row: &DagRow,
    facts: &Facts,
) -> Result<(), WriteError> {
    let next = facts.next.clone().unwrap_or_default();
    let is_paused = facts
        .is_paused_upon_creation
        .unwrap_or(facts.is_paused_at_creation);
    sqlx::query(
        r#"
        insert into dag (
            dag_id, is_paused, is_stale, exceeds_max_non_backfill, last_parsed_time,
            last_parse_duration, fileloc, relative_fileloc, bundle_name, bundle_version, owners,
            dag_display_name, description, timetable_type, timetable_summary,
            timetable_description, timetable_partitioned, timetable_periodic,
            timetable_asset_gated, partition_mapper_info, asset_expression, deadline,
            max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
            has_task_concurrency_limits, has_import_errors, fail_fast, allowed_run_types,
            next_dagrun, next_dagrun_data_interval_start, next_dagrun_data_interval_end,
            next_dagrun_partition_key, next_dagrun_partition_date, next_dagrun_create_after
        )
        values ($1, $2, false, $3, now(), $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                $16, $17, $18::json, $19::json, $20::json, $21, $22, $23, $24, $25, $26,
                $27::json, $28, $29, $30, $31, $32, $33)
        on conflict (dag_id) do update set
            is_stale = false,
            exceeds_max_non_backfill = excluded.exceeds_max_non_backfill,
            last_parsed_time = excluded.last_parsed_time,
            last_parse_duration = excluded.last_parse_duration,
            fileloc = excluded.fileloc,
            relative_fileloc = excluded.relative_fileloc,
            bundle_name = excluded.bundle_name,
            bundle_version = excluded.bundle_version,
            owners = excluded.owners,
            dag_display_name = excluded.dag_display_name,
            description = excluded.description,
            timetable_type = excluded.timetable_type,
            timetable_summary = excluded.timetable_summary,
            timetable_description = excluded.timetable_description,
            timetable_partitioned = excluded.timetable_partitioned,
            timetable_periodic = excluded.timetable_periodic,
            timetable_asset_gated = excluded.timetable_asset_gated,
            partition_mapper_info = excluded.partition_mapper_info,
            asset_expression = excluded.asset_expression,
            -- The projection cannot rebuild a deadline that is already a UUID list (it needs the
            -- `deadline_alert` table), so never replace an existing definition with NULL.
            deadline = coalesce(excluded.deadline, dag.deadline),
            max_active_tasks = excluded.max_active_tasks,
            max_active_runs = excluded.max_active_runs,
            max_consecutive_failed_dag_runs = excluded.max_consecutive_failed_dag_runs,
            has_task_concurrency_limits = excluded.has_task_concurrency_limits,
            has_import_errors = excluded.has_import_errors,
            fail_fast = excluded.fail_fast,
            allowed_run_types = excluded.allowed_run_types,
            next_dagrun = excluded.next_dagrun,
            next_dagrun_data_interval_start = excluded.next_dagrun_data_interval_start,
            next_dagrun_data_interval_end = excluded.next_dagrun_data_interval_end,
            next_dagrun_partition_key = excluded.next_dagrun_partition_key,
            next_dagrun_partition_date = excluded.next_dagrun_partition_date,
            next_dagrun_create_after = excluded.next_dagrun_create_after
        "#,
    )
    .bind(dag_id)
    .bind(is_paused)
    .bind(facts.exceeds_max_non_backfill)
    .bind(facts.last_parse_duration)
    .bind(&facts.fileloc)
    .bind(&facts.relative_fileloc)
    .bind(&facts.bundle_name)
    .bind(&facts.bundle_version)
    .bind(&row.owners)
    .bind(&row.dag_display_name)
    .bind(&row.description)
    .bind(&row.timetable_type)
    .bind(&row.timetable_summary)
    .bind(&row.timetable_description)
    .bind(row.timetable_partitioned)
    .bind(row.timetable_periodic)
    .bind(row.timetable_asset_gated)
    .bind(serde_json::to_value(&row.partition_mapper_info)?)
    .bind(&row.asset_expression)
    .bind(&row.deadline)
    .bind(i32::try_from(row.max_active_tasks).unwrap_or(i32::MAX))
    .bind(i32::try_from(row.max_active_runs).unwrap_or(i32::MAX))
    .bind(i32::try_from(row.max_consecutive_failed_dag_runs).unwrap_or(i32::MAX))
    .bind(row.has_task_concurrency_limits)
    .bind(facts.has_import_errors)
    .bind(row.fail_fast)
    .bind(row.allowed_run_types.as_ref().map(|types| {
        Value::Array(
            types
                .iter()
                .map(|value| Value::String(value.clone()))
                .collect(),
        )
    }))
    .bind(next.logical_date)
    .bind(next.data_interval_start)
    .bind(next.data_interval_end)
    .bind(&next.partition_key)
    .bind(next.partition_date)
    .bind(next.create_after)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `_update_dag_tags` (`collection.py:210-222`): add what is missing, drop what is gone, for
/// every Dag of one file: two statements instead of two per Dag.
pub async fn sync_tags_many(
    tx: &mut Transaction<'_, Postgres>,
    rows: &[(String, Vec<String>)],
) -> Result<(), WriteError> {
    if rows.is_empty() {
        return Ok(());
    }
    let dag_ids: Vec<&str> = rows.iter().map(|(dag_id, _)| dag_id.as_str()).collect();
    let mut kept_dags: Vec<&str> = Vec::new();
    let mut names: Vec<&str> = Vec::new();
    for (dag_id, tags) in rows {
        for tag in tags {
            kept_dags.push(dag_id);
            names.push(tag);
        }
    }
    sqlx::query(
        r#"
        delete from dag_tag t
         where t.dag_id = any($1)
           and not exists (
             select 1 from unnest($2::varchar[], $3::varchar[]) as keep(dag_id, name)
              where keep.dag_id = t.dag_id and keep.name = t.name)
        "#,
    )
    .bind(&dag_ids)
    .bind(&kept_dags)
    .bind(&names)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "insert into dag_tag (name, dag_id) \
         select v.name, v.dag_id from unnest($1::varchar[], $2::varchar[]) as v(name, dag_id) \
         on conflict do nothing",
    )
    .bind(&names)
    .bind(&kept_dags)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `_update_dag_owner_links` (`collection.py:239-253`) for every Dag of one file: one statement
/// deletes removed owners, updates changed links and inserts new ones, so a Dag whose links did
/// not change is not touched.
pub async fn sync_owner_links_many(
    tx: &mut Transaction<'_, Postgres>,
    rows: &[(String, Vec<(String, String)>)],
) -> Result<(), WriteError> {
    if rows.is_empty() {
        return Ok(());
    }
    let dag_ids: Vec<&str> = rows.iter().map(|(dag_id, _)| dag_id.as_str()).collect();
    let mut link_dags: Vec<&str> = Vec::new();
    let mut owners: Vec<&str> = Vec::new();
    let mut links: Vec<&str> = Vec::new();
    for (dag_id, dag_links) in rows {
        for (owner, link) in dag_links {
            link_dags.push(dag_id);
            owners.push(owner);
            links.push(link);
        }
    }
    sqlx::query(
        r#"
        with incoming(dag_id, owner, link) as (
            select * from unnest($2::varchar[], $3::varchar[], $4::varchar[])
        ),
        removed as (
            delete from dag_owner_attributes d
             where d.dag_id = any($1)
               and not exists (
                   select 1 from incoming i where i.dag_id = d.dag_id and i.owner = d.owner)
        ),
        changed as (
            update dag_owner_attributes d set link = i.link
              from incoming i
             where d.dag_id = i.dag_id and d.owner = i.owner and d.link <> i.link
        )
        insert into dag_owner_attributes (dag_id, owner, link)
        select i.dag_id, i.owner, i.link from incoming i
         where not exists (
             select 1 from dag_owner_attributes d where d.dag_id = i.dag_id and d.owner = i.owner)
        on conflict (dag_id, owner) do nothing
        "#,
    )
    .bind(&dag_ids)
    .bind(&link_dags)
    .bind(&owners)
    .bind(&links)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
