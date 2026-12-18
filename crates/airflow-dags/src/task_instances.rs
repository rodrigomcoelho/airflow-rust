//! `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` and
//! `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}`.
//!
//! Source: `core_api/datamodels/task_instances.py:60-120` (fields and aliases),
//! `core_api/routes/public/task_instances.py:162-202` (single route: `working_set` rows, the
//! `region_index` filter for a `map_index`, its 404) and `:240-300` (ordering allow-list). Most
//! values are columns of `task_instance`; the run-level dates come from `dag_run` and the display
//! name from `dag` (hybrid property with a `dag_id` fallback).
//!
//! Known gaps, marked at the field:
//! - `executor_config` is a dill-pickled dict; the API renders `str(value)`. A missing value is
//!   `"None"` and the empty dict is `"{}"`; other dicts are not decoded.
//!   shortcut: non-empty pickled configs render as `"{}"`, upgrade when such rows reach the API.
//! - `in_loop`/`loop_iteration` come from the serialized Dag's loop tree and `dynamic_region`
//!   ancestry; `trigger`/`triggerer_job` are answered with the values the reference produces for
//!   a completed, non-deferred task.
//! - The single route's "Task instance is mapped, add the map_index value to the URL" needs the
//!   serialized Dag; here a row is selected by `region_index` alone.
//!
//! The list applies the UI's hot-path filters (`state`, `task_id`, `map_index`, the
//! `run_after`/`logical_date`/`start_date`/`end_date`/`duration` ranges and `pool`/`queue`/
//! `executor`); any other query key makes the front door answer with the reference api-server.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::api_error::ApiError;
use crate::dag_list::{
    Bind, Clause, ListError, ListParams, bind_all, bind_all_scalar, clause, parse_datetime,
    parse_params_query, parse_params_with, render, validation_error,
};
use crate::dag_versions::DagVersion;
use crate::query::{datetime_from_date_parsing, float_parsing, int_parsing};

const ORDER_FIELDS: [&str; 13] = [
    "id",
    "state",
    "duration",
    "start_date",
    "end_date",
    "map_index",
    "try_number",
    "logical_date",
    "run_after",
    "data_interval_start",
    "data_interval_end",
    "rendered_map_index",
    "operator",
];

/// The query keys the native task-instance list applies; anything else defers to the reference.
/// The filter set is `get_task_instances`'s, restricted to the ones the UI sends on hot paths
/// (`routes/public/task_instances.py:555-680`).
pub(crate) const APPLIED_KEYS: &[&str] = &[
    "limit",
    "offset",
    "order_by",
    "state",
    "task_id",
    "map_index",
    "run_after_gte",
    "run_after_gt",
    "run_after_lte",
    "run_after_lt",
    "logical_date_gte",
    "logical_date_gt",
    "logical_date_lte",
    "logical_date_lt",
    "start_date_gte",
    "start_date_gt",
    "start_date_lte",
    "start_date_lt",
    "end_date_gte",
    "end_date_gt",
    "end_date_lte",
    "end_date_lt",
    "duration_gte",
    "duration_gt",
    "duration_lte",
    "duration_lt",
    "pool",
    "queue",
    "executor",
    "teams",
    "task_group_id",
];

#[derive(Debug)]
pub struct TaskInstanceListParams {
    pub list: ListParams,
    clauses: Vec<Clause>,
    /// `QueryTaskInstanceTaskGroupFilter`: last value wins, including an empty group id.
    pub task_group_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TaskInstance {
    pub id: String,
    pub task_id: String,
    pub dag_id: String,
    pub dag_run_id: String,
    pub map_index: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region_index: Option<i32>,
    pub in_loop: bool,
    pub loop_iteration: Option<crate::task_coordinates::LoopIteration>,
    #[serde(skip)]
    pub(crate) dag_version_id: Option<Uuid>,
    pub logical_date: Option<String>,
    pub run_after: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub duration: Option<f64>,
    pub state: Option<String>,
    pub try_number: i32,
    pub max_tries: i32,
    pub task_display_name: String,
    pub dag_display_name: String,
    pub hostname: Option<String>,
    pub unixname: Option<String>,
    pub pool: String,
    pub pool_slots: i32,
    pub queue: Option<String>,
    pub priority_weight: i32,
    pub operator: Option<String>,
    pub operator_name: Option<String>,
    pub queued_when: Option<String>,
    pub scheduled_when: Option<String>,
    pub pid: Option<i32>,
    pub executor: Option<String>,
    pub executor_config: String,
    pub note: Option<String>,
    pub rendered_map_index: Option<String>,
    pub rendered_fields: Option<serde_json::Value>,
    pub trigger: Option<serde_json::Value>,
    pub triggerer_job: Option<serde_json::Value>,
    pub dag_version: Option<DagVersion>,
    pub team_name: Option<String>,
    pub state_reason: Option<String>,
    pub retry_at: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TaskInstanceCollection {
    pub task_instances: Vec<TaskInstance>,
    pub total_entries: i64,
    pub total_entries_limit: Option<i64>,
    pub next_cursor: Option<String>,
    pub previous_cursor: Option<String>,
}

impl TaskInstance {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TaskInstance always serialises")
    }
}

impl TaskInstanceCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TaskInstanceCollection always serialises")
    }
}

pub fn parse_ti_params(query: &str) -> Result<ListParams, ListError> {
    parse_params_with(query, &ORDER_FIELDS, &[])
}

/// The task-instance list's filters, converted and validated as the route's FastAPI dependencies
/// do (`routes/public/task_instances.py:555-680`, `common/parameters/{filter,range,task_instance}.py`).
pub fn parse_ti_list_params(query: &str) -> Result<TaskInstanceListParams, ListError> {
    let parsed = parse_params_query(query, &ORDER_FIELDS, APPLIED_KEYS)?;
    let filters = &parsed.params.filters;
    validate_state(filters)?;
    let last = |name: &str| {
        filters
            .iter()
            .rev()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    };
    let mut errors = Vec::new();

    // FastAPI declaration order: the date ranges, the duration range, map_index (a list whose
    // errors carry the occurrence index), then limit/offset.
    for name in ["run_after", "logical_date", "start_date", "end_date"] {
        for suffix in ["gte", "gt", "lte", "lt"] {
            let key = format!("{name}_{suffix}");
            let Some(raw) = last(&key) else { continue };
            if parse_datetime(raw).is_none() {
                errors.push(datetime_from_date_parsing(&key, raw));
            }
        }
    }
    for suffix in ["gte", "gt", "lte", "lt"] {
        let key = format!("duration_{suffix}");
        let Some(raw) = last(&key) else { continue };
        if raw.parse::<f64>().is_err() {
            errors.push(float_parsing(&key, raw));
        }
    }
    for (index, value) in filters
        .iter()
        .filter(|(key, _)| key == "map_index")
        .map(|(_, value)| value.as_str())
        .enumerate()
    {
        if value.parse::<i32>().is_err() {
            errors.push(int_parsing("map_index", value).at_index(index));
        }
    }
    errors.extend(parsed.validation);
    if !errors.is_empty() {
        return Err(validation_error(errors));
    }
    if let Some(name) = parsed.order_error {
        return Err(ListError::Disallowed(name));
    }
    let clauses = filter_clauses(filters);
    let task_group_id = last("task_group_id").map(str::to_string);
    Ok(TaskInstanceListParams {
        list: parsed.params,
        clauses,
        task_group_id,
    })
}

/// `QueryTIStateFilter`'s transform raises an HTTPException detail string inside its dependency,
/// before pydantic reports the accumulated query errors.
fn validate_state(filters: &[(String, String)]) -> Result<(), ListError> {
    for state in filters
        .iter()
        .filter(|(key, _)| key == "state")
        .map(|(_, value)| value.as_str())
    {
        if !matches!(state, "none" | "no_status") && !crate::hitl::STATE_VALUES.contains(&state) {
            return Err(ListError::Message(format!(
                "Invalid value for state. Valid values are {}",
                crate::hitl::STATE_VALUES.join(", ")
            )));
        }
    }
    Ok(())
}

fn filter_clauses(filters: &[(String, String)]) -> Vec<Clause> {
    let last = |name: &str| {
        filters
            .iter()
            .rev()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    };
    let mut clauses = Vec::new();

    let states: Vec<&str> = filters
        .iter()
        .filter(|(key, _)| key == "state")
        .map(|(_, value)| value.as_str())
        .collect();
    if !states.is_empty() {
        let mut null = false;
        let mut values = Vec::new();
        for state in states {
            match state {
                "none" | "no_status" => null = true,
                state if crate::hitl::STATE_VALUES.contains(&state) => {
                    values.push(state.to_string())
                }
                _ => {}
            }
        }
        let sql = match (null, values.is_empty()) {
            (true, true) => "ti.state is null".to_string(),
            (true, false) => "(ti.state is null or ti.state = any(?))".to_string(),
            (false, _) => "ti.state = any(?)".to_string(),
        };
        let binds = if values.is_empty() {
            Vec::new()
        } else {
            vec![Bind::Texts(values)]
        };
        clauses.push(clause(sql, binds));
    }

    // `FilterParam(TI.task_id, str)` is one value: FastAPI keeps the last occurrence, and an
    // empty value is skipped by `FilterParam.to_orm`.
    if let Some(task_id) = last("task_id").filter(|value| !value.is_empty()) {
        clauses.push(clause(
            "ti.task_id = ?",
            vec![Bind::Text(task_id.to_string())],
        ));
    }

    let mut map_indexes = Vec::new();
    for (_, value) in filters.iter().filter(|(key, _)| key == "map_index") {
        let Ok(index) = value.parse::<i32>() else {
            continue;
        };
        map_indexes.push(index);
    }
    if !map_indexes.is_empty() {
        clauses.push(clause(
            format!("{} = any(?)", crate::hitl::PUBLIC_MAP_INDEX),
            vec![Bind::Ints(map_indexes)],
        ));
    }

    // `datetime_range_filter_factory` + `NullableDatetimeRangeFilter`; task-instance dates come
    // from the run for `run_after`/`logical_date` and from the instance for the rest.
    for (name, column, nullable, end_date_null) in [
        ("run_after", "dr.run_after", false, false),
        ("logical_date", "dr.logical_date", false, false),
        ("start_date", "ti.start_date", true, true),
        ("end_date", "ti.end_date", true, false),
    ] {
        for (suffix, comparison) in [("gte", ">="), ("gt", ">"), ("lte", "<="), ("lt", "<")] {
            let key = format!("{name}_{suffix}");
            let Some(raw) = last(&key) else { continue };
            let Some(value) = parse_datetime(raw) else {
                continue;
            };
            let open_run = if end_date_null {
                " and ti.end_date is null"
            } else {
                ""
            };
            let sql = match (nullable, suffix) {
                (false, _) => format!("{column} {comparison} ?"),
                (true, "gte" | "gt") => {
                    format!("({column} {comparison} ? or ({column} is null{open_run}))")
                }
                (true, _) => format!(
                    "({column} {comparison} ? or ({column} is null and now() {comparison} ?))"
                ),
            };
            let mut binds = vec![Bind::Timestamp(value)];
            if nullable && matches!(suffix, "lte" | "lt") {
                binds.push(Bind::Timestamp(value));
            }
            clauses.push(clause(sql, binds));
        }
    }

    // `RangeFilter` only applies a bound when it is truthy; Python's `0.0` is falsy, so a
    // `duration_*` bound of zero is dropped exactly like the reference.
    for (suffix, comparison) in [("gte", ">="), ("gt", ">"), ("lte", "<="), ("lt", "<")] {
        let key = format!("duration_{suffix}");
        let Some(raw) = last(&key) else { continue };
        let Ok(value) = raw.parse::<f64>() else {
            continue;
        };
        if value == 0.0 {
            continue;
        }
        clauses.push(clause(
            format!("ti.duration {comparison} ?"),
            vec![Bind::Float(value)],
        ));
    }

    // `QueryTI{Pool,Queue,Executor}Filter`: repeated values are `ANY_EQUAL`.
    for (key, column) in [
        ("pool", "ti.pool"),
        ("queue", "ti.queue"),
        ("executor", "ti.executor"),
    ] {
        let values: Vec<String> = filters
            .iter()
            .filter(|(name, _)| name == key)
            .map(|(_, value)| value.clone())
            .collect();
        if !values.is_empty() {
            clauses.push(clause(
                format!("{column} = any(?)"),
                vec![Bind::Texts(values)],
            ));
        }
    }

    let teams: Vec<String> = filters
        .iter()
        .filter(|(key, _)| key == "teams")
        .map(|(_, value)| value.clone())
        .collect();
    if !teams.is_empty() {
        clauses.push(clause(
            "ti.dag_id in (select d.dag_id from dag d \
             join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
             where bt.team_name = any(?))",
            vec![Bind::Texts(teams)],
        ));
    }

    clauses
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    crate::dag_list::isoformat_z(value)
}

/// `Annotated[str, BeforeValidator(str)]` over the pickled `executor_config` column.
pub fn executor_config_str(pickled: Option<&[u8]>) -> String {
    match pickled {
        Some(_) => "{}".to_string(),
        None => "None".to_string(),
    }
}

/// `TaskInstance.operator_name`: the custom operator name, else the operator class.
pub(crate) fn operator_name(
    custom_operator_name: Option<String>,
    operator: Option<String>,
) -> Option<String> {
    custom_operator_name
        .filter(|name| !name.is_empty())
        .or(operator)
}

const TI_FROM: &str = r#"
        select ti.id::text as id, ti.task_id, ti.dag_id, ti.run_id,
               (case when ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid
                     or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id)
                     then ti.region_index else -1 end) as map_index,
               ti.region_index as raw_region_index,
               ti.region_id::text as region_id,
               coalesce(ti.task_display_name, ti.task_id) as task_display_name,
               dr.logical_date, dr.run_after, ti.start_date, ti.end_date, ti.duration, ti.state,
               ti.try_number, ti.max_tries, ti.hostname, ti.unixname,
               ti.pool, ti.pool_slots, ti.queue, ti.priority_weight, ti.operator,
               ti.custom_operator_name as operator_name, ti.queued_dttm, ti.scheduled_dttm, ti.pid,
               ti.executor, ti.executor_config, ti.retry_reason, ti.retry_at,
               case when ti.rendered_map_index is not null then ti.rendered_map_index
                    when (case when ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid
                         or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id)
                         then ti.region_index else -1 end) >= 0
                    then ti.region_index::text else null end as rendered_map_index,
               ti.dag_version_id::text as dag_version_id,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               bt.team_name as team_name,
               (select n.content from task_instance_note n where n.ti_id = ti.id
                order by n.updated_at desc limit 1) as note,
               (select r.rendered_fields from rtif_v2 r where r.task_instance_id = ti.id) as rendered_fields
        from task_instance ti
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
        join dag d on d.dag_id = ti.dag_id
        left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
"#;

async fn row_to_ti(
    pool: &PgPool,
    row: &sqlx::postgres::PgRow,
) -> Result<TaskInstance, sqlx::Error> {
    let dag_version_id: Option<String> = row.try_get("dag_version_id")?;
    let raw_dag_version_id = dag_version_id
        .as_deref()
        .and_then(|id| Uuid::parse_str(id).ok());
    let dag_version = match dag_version_id {
        Some(id) => version_by_id(pool, &id).await?,
        None => None,
    };
    let executor_config: Option<Vec<u8>> = row.try_get("executor_config")?;
    let region_id: String = row.try_get("region_id")?;
    let map_index: i32 = row.try_get("map_index")?;
    let raw_region_index: i32 = row.try_get("raw_region_index")?;
    let (region_id, region_index) = if region_id == "00000000-0000-0000-0000-000000000000" {
        (None, None)
    } else {
        (Some(region_id), Some(raw_region_index))
    };
    let operator: Option<String> = row.try_get("operator")?;
    let custom_operator_name: Option<String> = row.try_get("operator_name")?;
    Ok(TaskInstance {
        id: row.try_get("id")?,
        task_id: row.try_get("task_id")?,
        dag_id: row.try_get("dag_id")?,
        dag_run_id: row.try_get("run_id")?,
        map_index,
        region_id,
        region_index,
        in_loop: false,
        loop_iteration: None,
        dag_version_id: raw_dag_version_id,
        logical_date: isoformat_z(row.try_get("logical_date")?),
        run_after: isoformat_z(row.try_get("run_after")?),
        start_date: isoformat_z(row.try_get("start_date")?),
        end_date: isoformat_z(row.try_get("end_date")?),
        duration: row.try_get("duration")?,
        state: row.try_get("state")?,
        try_number: row.try_get("try_number")?,
        max_tries: row.try_get("max_tries")?,
        task_display_name: row.try_get("task_display_name")?,
        dag_display_name: row.try_get("dag_display_name")?,
        hostname: row.try_get("hostname")?,
        unixname: row.try_get("unixname")?,
        pool: row.try_get("pool")?,
        pool_slots: row.try_get("pool_slots")?,
        queue: row.try_get("queue")?,
        priority_weight: row.try_get("priority_weight")?,
        operator_name: operator_name(custom_operator_name, operator.clone()),
        operator,
        queued_when: isoformat_z(row.try_get("queued_dttm")?),
        scheduled_when: isoformat_z(row.try_get("scheduled_dttm")?),
        pid: row.try_get("pid")?,
        executor: row.try_get("executor")?,
        executor_config: executor_config_str(executor_config.as_deref()),
        note: row.try_get("note")?,
        rendered_map_index: row.try_get("rendered_map_index")?,
        rendered_fields: Some(
            row.try_get::<Option<serde_json::Value>, _>("rendered_fields")?
                .unwrap_or_else(|| serde_json::json!({})),
        ),
        // shortcut: deferred tasks need the trigger payload; a completed task answers null.
        trigger: None,
        triggerer_job: None,
        dag_version,
        team_name: if airflow_config::multi_team() {
            row.try_get("team_name")?
        } else {
            None
        },
        state_reason: row.try_get("retry_reason")?,
        retry_at: isoformat_z(row.try_get("retry_at")?),
    })
}

async fn enrich(pool: &PgPool, instances: &mut [TaskInstance]) -> Result<(), sqlx::Error> {
    let rows: Vec<crate::task_coordinates::LoopRow> = instances
        .iter()
        .map(|instance| {
            crate::task_coordinates::LoopRow::new(
                &instance.dag_id,
                &instance.dag_run_id,
                &instance.task_id,
                instance.dag_version_id,
                instance.region_id.as_deref(),
                instance.region_index,
            )
        })
        .collect();
    let iterations = crate::task_coordinates::resolve_loop_iterations(pool, &rows).await?;
    for (instance, iteration) in instances.iter_mut().zip(iterations) {
        instance.in_loop = iteration.is_some();
        instance.loop_iteration = iteration;
    }
    Ok(())
}

/// The order of `listMapped`: the public map index is the default, and the expressions the
/// reference replaces (`task_instances.py:244-281`).
fn mapped_order_clause(params: &ListParams) -> String {
    let mut clauses: Vec<String> = if params.order.is_empty() {
        vec![format!("{} asc", crate::hitl::PUBLIC_MAP_INDEX)]
    } else {
        params
            .order
            .iter()
            .map(|(name, descending)| {
                let column = match name.as_str() {
                    "map_index" => crate::hitl::PUBLIC_MAP_INDEX.to_string(),
                    "rendered_map_index" => crate::hitl::RENDERED_MAP_INDEX.to_string(),
                    "logical_date" => "dr.logical_date".to_string(),
                    "run_after" => "dr.run_after".to_string(),
                    "data_interval_start" => "dr.data_interval_start".to_string(),
                    "data_interval_end" => "dr.data_interval_end".to_string(),
                    other => format!("ti.{other}"),
                };
                format!("{column} {}", if *descending { "desc" } else { "asc" })
            })
            .collect()
    };
    if !params.order.iter().any(|(name, _)| name == "id") {
        let descending = params
            .order
            .first()
            .is_some_and(|(_, descending)| *descending);
        clauses.push(format!("ti.id {}", if descending { "desc" } else { "asc" }));
    }
    clauses.join(", ")
}

/// Whether the task exists in the run's serialized Dag and expands; `None` = task not found.
async fn task_needs_expansion(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
) -> Result<Option<bool>, sqlx::Error> {
    let version: Option<String> = sqlx::query_scalar(
        "select created_dag_version_id::text from dag_run where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await?
    .flatten();
    let data: Option<serde_json::Value> = match version {
        Some(version) => {
            sqlx::query_scalar(
                "select data from serialized_dag where dag_version_id = $1::uuid limit 1",
            )
            .bind(version)
            .fetch_optional(pool)
            .await?
        }
        None => None,
    };
    let data = match data {
        Some(data) => Some(data),
        None => {
            sqlx::query_scalar(
                "select data from serialized_dag where dag_id = $1 order by id desc limit 1",
            )
            .bind(dag_id)
            .fetch_optional(pool)
            .await?
        }
    };
    let Some(data) = data else { return Ok(None) };
    let task = data
        .get("dag")
        .and_then(|dag| dag.get("tasks"))
        .and_then(serde_json::Value::as_array)
        .and_then(|tasks| {
            tasks.iter().find_map(|task| {
                task.get("__var").filter(|var| {
                    var.get("task_id").and_then(serde_json::Value::as_str) == Some(task_id)
                })
            })
        });
    Ok(task.map(|task| {
        task.get("_needs_expansion")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    }))
}

/// `GET …/taskInstances/{task_id}/listMapped` (`task_instances.py:205-360`): the task's own
/// expansion rows (`public_map_index >= 0`), with the map-index ordering by default.
pub async fn mapped_task_instances(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    params: &ListParams,
) -> Result<TaskInstanceCollection, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let mapped = |count: i64| {
        let total_entries = count;
        TaskInstanceCollection {
            task_instances: Vec::new(),
            total_entries,
            total_entries_limit: None,
            next_cursor: None,
            previous_cursor: None,
        }
    };
    let total: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select count(*) from task_instance ti where ti.dag_id = $1 and ti.run_id = $2 \
         and ti.task_id = $3 and {} >= 0",
        crate::hitl::PUBLIC_MAP_INDEX
    )))
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .fetch_one(pool)
    .await
    .map_err(|err| ApiError::Internal(err.to_string()))?;
    if total == 0 {
        return match task_needs_expansion(pool, dag_id, run_id, task_id)
            .await
            .map_err(|err| ApiError::Internal(err.to_string()))?
        {
            None => Err(ApiError::NotFound(format!("Task id {task_id} not found"))),
            Some(false) => Err(ApiError::NotFound(format!(
                "Task id {task_id} is not mapped"
            ))),
            Some(true) => Ok(mapped(0)),
        };
    }
    let sql = format!(
        "{TI_FROM} where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 \
         and {} >= 0 order by {} limit $4 offset $5",
        crate::hitl::PUBLIC_MAP_INDEX,
        mapped_order_clause(params)
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    let mut task_instances = Vec::with_capacity(rows.len());
    for row in &rows {
        task_instances.push(
            row_to_ti(pool, row)
                .await
                .map_err(|err| ApiError::Internal(err.to_string()))?,
        );
    }
    enrich(pool, &mut task_instances)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    Ok(TaskInstanceCollection {
        task_instances,
        total_entries: total,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    })
}

/// One task instance by id, archived attempts included (HITL details hang off the attempt row).
pub(crate) async fn by_id(pool: &PgPool, id: &str) -> Result<Option<TaskInstance>, sqlx::Error> {
    let sql = format!("{TI_FROM} where ti.id = $1::uuid");
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(pool)
        .await?;
    match row {
        Some(row) => {
            let mut instance = row_to_ti(pool, &row).await?;
            enrich(pool, std::slice::from_mut(&mut instance)).await?;
            Ok(Some(instance))
        }
        None => Ok(None),
    }
}

/// Task instances by id, in id order: the shape `/clearTaskInstances` answers.
pub async fn by_ids(pool: &PgPool, ids: &[String]) -> Result<TaskInstanceCollection, sqlx::Error> {
    if ids.is_empty() {
        return Ok(TaskInstanceCollection {
            task_instances: Vec::new(),
            total_entries: 0,
            total_entries_limit: None,
            next_cursor: None,
            previous_cursor: None,
        });
    }
    let sql = format!("{TI_FROM} where ti.id = any($1::uuid[]) and ti.working_set order by ti.id");
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .fetch_all(pool)
        .await?;
    let mut task_instances = Vec::with_capacity(rows.len());
    for row in &rows {
        task_instances.push(row_to_ti(pool, row).await?);
    }
    enrich(pool, &mut task_instances).await?;
    let total = task_instances.len() as i64;
    Ok(TaskInstanceCollection {
        task_instances,
        total_entries: total,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    })
}

/// `~` is the match-all alias: omit that scope from the query. The task-instance list's own
/// filters are appended by `task_instances`.
fn task_instance_scope(dag_id: &str, run_id: &str) -> Vec<Clause> {
    let mut clauses = vec![clause("ti.working_set", Vec::new())];
    for (column, value) in [
        ("ti.dag_id", (dag_id != "~").then_some(dag_id)),
        ("ti.run_id", (run_id != "~").then_some(run_id)),
    ] {
        if let Some(value) = value {
            clauses.push(clause(
                format!("{column} = ?"),
                vec![Bind::Text(value.to_string())],
            ));
        }
    }
    clauses
}

pub async fn task_instances(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    params: &TaskInstanceListParams,
) -> Result<TaskInstanceCollection, ApiError> {
    task_instances_scoped(pool, dag_id, run_id, params, None).await
}

pub async fn task_instances_scoped(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    params: &TaskInstanceListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<TaskInstanceCollection, ApiError> {
    let mut clauses = task_instance_scope(dag_id, run_id);
    clauses.extend(params.clauses.clone());
    if let Some(group_id) = &params.task_group_id {
        let task_ids = task_group_filter_ids(pool, dag_id, run_id, group_id).await?;
        clauses.push(clause("ti.task_id = any(?)", vec![Bind::Texts(task_ids)]));
    }
    if let Some(readable) = readable_dags {
        clauses.push(clause(
            "ti.dag_id = any(?)",
            vec![Bind::Texts(readable.iter().cloned().collect())],
        ));
    }
    task_instances_page(pool, clauses, &params.list)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))
}

async fn task_instances_page(
    pool: &PgPool,
    clauses: Vec<Clause>,
    list: &ListParams,
) -> Result<TaskInstanceCollection, sqlx::Error> {
    let (where_clause, binds) = render(clauses);
    let count_sql = format!(
        "select count(*) from task_instance ti \
         join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id{where_clause}"
    );
    let total_entries: i64 =
        bind_all_scalar(sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql)), &binds)
            .fetch_one(pool)
            .await?;

    let order = if list.order.is_empty() {
        "order by ti.id".to_string()
    } else {
        // The reference's `SortParam(to_replace=...)` also maps the run columns and the public map
        // index for this route; `ti.{name}` would name columns that do not exist.
        format!("order by {}", mapped_order_clause(list))
    };

    let sql = format!(
        "{TI_FROM} {where_clause} {order} limit ${} offset ${}",
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(list.limit)
        .bind(list.offset)
        .fetch_all(pool)
        .await?;

    let mut task_instances = Vec::with_capacity(rows.len());
    for row in &rows {
        task_instances.push(row_to_ti(pool, row).await?);
    }
    enrich(pool, &mut task_instances).await?;

    Ok(TaskInstanceCollection {
        task_instances,
        total_entries,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    })
}

/// `QueryTaskInstanceTaskGroupFilter`: the group's task ids from the run's serialized Dag version
/// (or the latest version when the Dag has only the `~` run scope).
async fn task_group_filter_ids(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    group_id: &str,
) -> Result<Vec<String>, ApiError> {
    if dag_id == "~" {
        return Err(ApiError::Internal(
            "Dag must be set before to_orm".to_string(),
        ));
    }
    let Some(serialized) = dag_for_run_or_latest(pool, dag_id, run_id)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?
    else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
    crate::task_instance_patch::group_task_ids(&serialized, group_id).ok_or_else(|| {
        ApiError::NotFoundValue(serde_json::json!({
            "reason": "not_found",
            "message": format!("Task group {group_id} not found"),
        }))
    })
}

/// `get_dag_for_run_or_latest_version` (`common/dagbag.py:84-108`).
async fn dag_for_run_or_latest(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Option<serde_json::Value>, sqlx::Error> {
    if run_id != "~" {
        let row: Option<(Option<String>, Option<String>)> = sqlx::query_as(
            "select created_dag_version_id::text, bundle_version from dag_run \
             where dag_id = $1 and run_id = $2",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(pool)
        .await?;
        if let Some((version_id, bundle_version)) = row {
            if let Some(version_id) = version_id.as_deref() {
                let dag: Option<serde_json::Value> = sqlx::query_scalar(
                    "select s.data->'dag' from dag_version v \
                     join serialized_dag s on s.dag_version_id = v.id \
                     where v.id = $1::uuid limit 1",
                )
                .bind(version_id)
                .fetch_optional(pool)
                .await?;
                if dag.is_some() {
                    return Ok(dag);
                }
            }
            if version_id.is_none() || bundle_version.as_deref().is_none_or(str::is_empty) {
                return crate::task_instance_patch::latest_dag(pool, dag_id).await;
            }
            return Ok(None);
        }
    }
    crate::task_instance_patch::latest_dag(pool, dag_id).await
}

pub(crate) async fn version_by_id(
    pool: &PgPool,
    id: &str,
) -> Result<Option<DagVersion>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select v.id::text as id, v.version_number, v.dag_id, v.bundle_name, v.bundle_version,
               v.created_at, coalesce(d.dag_display_name, d.dag_id) as dag_display_name
        from dag_version v
        join dag d on d.dag_id = v.dag_id
        where v.id = $1::uuid
        "#,
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(crate::dag_versions::from_row).transpose()
}

/// `map_index` addresses one expansion row; without it the query takes whichever row the task has.
/// `region_id` narrows the row to one region.
const TI_BY_ID_FILTER: &str = "where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 \
    and ti.working_set and ($4::int is null or ti.region_index = $4) \
    and ($5::uuid is null or ti.region_id = $5::uuid)";

/// One task instance of a run, or `None` (the route answers 404).
pub async fn task_instance(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: Option<i32>,
    region_id: Option<Uuid>,
) -> Result<Option<TaskInstance>, sqlx::Error> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("{TI_FROM} {TI_BY_ID_FILTER}")))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(map_index)
        .bind(region_id.map(|id| id.to_string()))
        .fetch_optional(pool)
        .await?;
    let Some(row) = row else { return Ok(None) };
    let mut instance = row_to_ti(pool, &row).await?;
    enrich(pool, std::slice::from_mut(&mut instance)).await?;
    Ok(Some(instance))
}

/// The task ids of a task group in the Dag's latest serialized version.
///
/// `QueryTaskInstanceTaskGroupFilter.to_orm` expands a `task_group_id` the same way; the list
/// reader takes the ids because its SQL lives in `airflow-api-core`.
pub async fn task_group_task_ids(
    dag_id: &str,
    group_id: &str,
) -> Result<Option<Vec<String>>, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let Some(serialized) = crate::task_instance_patch::latest_dag(pool, dag_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
    else {
        return Err(ApiError::NotFound(format!("Dag {dag_id} not found")));
    };
    Ok(crate::task_instance_patch::group_task_ids(
        &serialized,
        group_id,
    ))
}

pub async fn task_instances_for(
    dag_id: &str,
    run_id: &str,
    params: &TaskInstanceListParams,
) -> Result<TaskInstanceCollection, ApiError> {
    task_instances_for_scoped(dag_id, run_id, params, None).await
}

pub async fn task_instances_for_scoped(
    dag_id: &str,
    run_id: &str,
    params: &TaskInstanceListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<TaskInstanceCollection, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    task_instances_scoped(pool, dag_id, run_id, params, readable_dags).await
}

pub async fn dag_task_instance(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: Option<i32>,
    region_id: Option<Uuid>,
) -> Result<Option<TaskInstance>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    task_instance(pool, dag_id, run_id, task_id, map_index, region_id)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn executor_config_and_operator_name_match_python_str() {
        assert_eq!(executor_config_str(None), "None");
        assert_eq!(executor_config_str(Some(&[1, 2, 3])), "{}");
        assert_eq!(
            operator_name(None, Some("EmptyOperator".into())),
            Some("EmptyOperator".into())
        );
        assert_eq!(
            operator_name(Some(String::new()), Some("EmptyOperator".into())),
            Some("EmptyOperator".into())
        );
        assert_eq!(
            operator_name(Some("@task".into()), Some("PythonOperator".into())),
            Some("@task".into())
        );
        assert_eq!(operator_name(None, None), None);
    }

    #[test]
    fn invalid_filters_are_all_listed_in_declaration_order() {
        let err =
            parse_ti_list_params("limit=-1&offset=x&map_index=y&duration_gt=z&run_after_gte=bad")
                .expect_err("invalid");
        assert_eq!(err.status(), 422);
        let body: serde_json::Value =
            serde_json::from_str(&err.body()).expect("the error body is valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        let locs: Vec<&serde_json::Value> = detail.iter().map(|error| &error["loc"][1]).collect();
        assert_eq!(
            locs,
            vec![
                &serde_json::json!("run_after_gte"),
                &serde_json::json!("duration_gt"),
                &serde_json::json!("map_index"),
                &serde_json::json!("limit"),
                &serde_json::json!("offset"),
            ]
        );
        assert_eq!(
            detail[2]["loc"],
            serde_json::json!(["query", "map_index", 0])
        );
        assert_eq!(detail[0]["ctx"]["error"], "input is too short");
    }

    #[test]
    fn map_index_errors_carry_the_occurrence_index() {
        let err = parse_ti_list_params("map_index=x&map_index=1&map_index=y").expect_err("invalid");
        let body: serde_json::Value =
            serde_json::from_str(&err.body()).expect("the error body is valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        assert_eq!(detail.len(), 2);
        assert_eq!(
            detail[0]["loc"],
            serde_json::json!(["query", "map_index", 0])
        );
        assert_eq!(
            detail[1]["loc"],
            serde_json::json!(["query", "map_index", 2])
        );
    }

    #[test]
    fn state_transform_error_beats_pydantic_query_errors() {
        let err = parse_ti_list_params("state=bogus&limit=-1&run_after_gte=x&order_by=nope")
            .expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("Invalid value for state."));
        assert!(!err.body().contains("\"detail\":["));
    }

    #[test]
    fn wildcard_scope_drops_the_dag_and_run_filters() {
        let clauses = task_instance_scope("~", "~");
        assert_eq!(clauses, vec![clause("ti.working_set", Vec::new())]);

        let clauses = task_instance_scope("canary", "~");
        assert!(clauses.iter().any(|clause| clause.sql == "ti.dag_id = ?"));
        assert!(
            !clauses
                .iter()
                .any(|clause| clause.sql.starts_with("ti.run_id"))
        );
        assert_eq!(clauses[1].binds, vec![Bind::Text("canary".into())]);
    }

    #[test]
    fn repeated_states_are_any_equal_and_none_is_the_null_column() {
        let params = parse_ti_list_params("state=failed&state=upstream_failed").expect("valid");
        assert_eq!(
            params.clauses[0].binds,
            vec![Bind::Texts(vec!["failed".into(), "upstream_failed".into()])]
        );

        let params = parse_ti_list_params("state=none&state=no_status").expect("valid");
        assert_eq!(params.clauses[0].sql, "ti.state is null");
        assert!(params.clauses[0].binds.is_empty());
    }

    #[test]
    fn an_invalid_state_is_the_route_422_message() {
        let err = parse_ti_list_params("state=bogus").expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains(
            "Invalid value for state. Valid values are removed, scheduled, queued, running, success, restarting, failed, up_for_retry, up_for_reschedule, upstream_failed, skipped, deferred, awaiting_input"
        ));
    }

    #[test]
    fn the_task_filter_set_covers_the_issue_table() {
        let params = parse_ti_list_params(
            "task_id=does_not_exist&pool=does_not_exist&queue=default&executor=LocalExecutor\
             &duration_gte=100&map_index=-1&run_after_gte=2026-11-27T00:00:00Z\
             &logical_date_lte=2026-12-01&start_date_gt=2026-11-01T00:00:00Z\
             &end_date_lt=2026-12-31T00:00:00Z",
        )
        .expect("valid");
        let sql: Vec<&str> = params
            .clauses
            .iter()
            .map(|clause| clause.sql.as_str())
            .collect();
        assert!(sql.contains(&"ti.task_id = ?"));
        assert!(sql.contains(&"ti.pool = any(?)"));
        assert!(sql.contains(&"ti.queue = any(?)"));
        assert!(sql.contains(&"ti.executor = any(?)"));
        assert!(sql.contains(&"ti.duration >= ?"));
        assert!(sql.contains(&format!("{} = any(?)", crate::hitl::PUBLIC_MAP_INDEX).as_str()));
        assert!(sql.contains(&"dr.run_after >= ?"));
        assert!(sql.contains(&"dr.logical_date <= ?"));
        assert!(
            sql.contains(&"(ti.start_date > ? or (ti.start_date is null and ti.end_date is null))")
        );
        assert!(sql.contains(&"(ti.end_date < ? or (ti.end_date is null and now() < ?))"));
    }

    #[test]
    fn a_zero_duration_bound_is_dropped_like_python_truthiness() {
        let params = parse_ti_list_params("duration_gte=0&duration_gt=0.5").expect("valid");
        assert_eq!(params.clauses.len(), 1);
        assert_eq!(params.clauses[0].sql, "ti.duration > ?");
        assert_eq!(params.clauses[0].binds, vec![Bind::Float(0.5)]);

        let params = parse_ti_list_params("duration_lte=0").expect("valid");
        assert!(params.clauses.is_empty());
    }

    #[test]
    fn an_empty_task_id_is_skipped_and_map_index_must_parse() {
        let params = parse_ti_list_params("task_id=&map_index=2&map_index=-1").expect("valid");
        assert!(
            !params
                .clauses
                .iter()
                .any(|clause| clause.sql == "ti.task_id = ?")
        );
        assert_eq!(params.clauses[0].binds, vec![Bind::Ints(vec![2, -1])]);

        let err = parse_ti_list_params("map_index=x").expect_err("invalid");
        assert_eq!(err.status(), 422);
    }

    #[test]
    fn rendered_filters_number_the_binds_after_the_scope() {
        let params = parse_ti_list_params(
            "state=upstream_failed&map_index=-1&duration_gte=100&pool=default_pool",
        )
        .expect("valid");
        let mut clauses = task_instance_scope("canary", "~");
        clauses.extend(params.clauses);
        let (sql, binds) = render(clauses);
        assert!(sql.contains("ti.dag_id = $1"), "{sql}");
        assert!(sql.contains("ti.state = any($2)"), "{sql}");
        assert!(
            sql.contains(&format!("{} = any($3)", crate::hitl::PUBLIC_MAP_INDEX)),
            "{sql}"
        );
        assert!(sql.contains("ti.duration >= $4"), "{sql}");
        assert!(sql.contains("ti.pool = any($5)"), "{sql}");
        assert_eq!(binds.len(), 5);
    }

    #[test]
    fn every_declared_filter_key_produces_a_clause() {
        let samples = [
            ("state", "failed"),
            ("task_id", "bash"),
            ("map_index", "0"),
            ("run_after_gte", "2026-12-01T00:00:00Z"),
            ("run_after_gt", "2026-12-01T00:00:00Z"),
            ("run_after_lte", "2026-12-01T00:00:00Z"),
            ("run_after_lt", "2026-12-01T00:00:00Z"),
            ("logical_date_gte", "2026-12-01T00:00:00Z"),
            ("logical_date_gt", "2026-12-01T00:00:00Z"),
            ("logical_date_lte", "2026-12-01T00:00:00Z"),
            ("logical_date_lt", "2026-12-01T00:00:00Z"),
            ("start_date_gte", "2026-12-01T00:00:00Z"),
            ("start_date_gt", "2026-12-01T00:00:00Z"),
            ("start_date_lte", "2026-12-01T00:00:00Z"),
            ("start_date_lt", "2026-12-01T00:00:00Z"),
            ("end_date_gte", "2026-12-01T00:00:00Z"),
            ("end_date_gt", "2026-12-01T00:00:00Z"),
            ("end_date_lte", "2026-12-01T00:00:00Z"),
            ("end_date_lt", "2026-12-01T00:00:00Z"),
            ("duration_gte", "1"),
            ("duration_gt", "1"),
            ("duration_lte", "1"),
            ("duration_lt", "1"),
            ("pool", "default_pool"),
            ("queue", "default"),
            ("executor", "LocalExecutor"),
            ("teams", "team_a"),
        ];
        assert_eq!(samples.len(), APPLIED_KEYS.len() - 4);
        for (key, value) in samples {
            let params = parse_ti_list_params(&format!("{key}={value}")).expect("valid");
            assert_eq!(
                params.clauses.len(),
                1,
                "{key} was declared but not applied"
            );
        }
        let group = parse_ti_list_params("task_group_id=group_a").expect("group filter parses");
        assert_eq!(group.task_group_id.as_deref(), Some("group_a"));
        assert!(group.clauses.is_empty());
        let last_wins = parse_ti_list_params("task_group_id=first&task_group_id=")
            .expect("last empty group is kept");
        assert_eq!(last_wins.task_group_id.as_deref(), Some(""));
    }

    #[test]
    fn filters_the_native_list_does_not_apply_are_unsupported() {
        for key in [
            "task_display_name_pattern",
            "try_number",
            "operator",
            "version_number",
            "rendered_map_index_pattern",
        ] {
            let err = parse_ti_list_params(&format!("{key}=x")).expect_err("unsupported");
            assert_eq!(err, ListError::Unsupported(key.to_string()));
        }
    }

    #[test]
    fn order_allow_list() {
        assert!(parse_ti_params("order_by=map_index").is_ok());
        assert!(parse_ti_params("order_by=task_id").is_err());
    }

    #[test]
    fn task_instances_serialize_the_public_map_index() {
        let normalized = |sql: &str| sql.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(normalized(TI_FROM).contains(&normalized(crate::hitl::PUBLIC_MAP_INDEX)));
        assert!(TI_FROM.contains("ti.region_index as raw_region_index"));
    }

    #[test]
    fn the_single_row_query_narrows_only_by_the_given_coordinates() {
        assert!(TI_BY_ID_FILTER.contains("and ti.working_set "));
        assert!(TI_BY_ID_FILTER.contains("($4::int is null or ti.region_index = $4)"));
        assert!(TI_BY_ID_FILTER.contains("($5::uuid is null or ti.region_id = $5::uuid)"));
    }

    #[test]
    fn the_mapped_default_order_is_the_public_map_index_then_id() {
        let clause = mapped_order_clause(&ListParams::default());
        assert!(clause.contains(crate::hitl::PUBLIC_MAP_INDEX));
        assert!(clause.ends_with("ti.id asc"));
        let params = ListParams {
            order: vec![("map_index".to_string(), true)],
            ..ListParams::default()
        };
        let clause = mapped_order_clause(&params);
        assert!(clause.starts_with(crate::hitl::PUBLIC_MAP_INDEX));
        assert!(clause.contains("desc"));
        assert!(clause.ends_with("ti.id desc"));
    }

    #[test]
    fn explicit_order_uses_the_run_columns_not_task_instance_ones() {
        let params = parse_ti_params("order_by=logical_date&order_by=-map_index").expect("allowed");
        let clause = mapped_order_clause(&params);
        assert!(
            clause.starts_with("dr.logical_date asc, (case when"),
            "{clause}"
        );
        assert!(!clause.contains("ti.logical_date"), "{clause}");
        assert!(
            clause.contains("then ti.region_index else -1 end) desc"),
            "{clause}"
        );
        assert!(clause.ends_with("ti.id asc"), "{clause}");
    }

    #[test]
    fn empty_envelope_key_order() {
        let body = TaskInstanceCollection {
            task_instances: Vec::new(),
            total_entries: 0,
            total_entries_limit: None,
            next_cursor: None,
            previous_cursor: None,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"task_instances":[],"total_entries":0,"total_entries_limit":null,"next_cursor":null,"previous_cursor":null}"#
        );
    }
}
