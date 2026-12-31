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
//! - `executor_config` is a dill-pickled dict; the API renders `str(value)`. Plain values written
//!   by this stack or the reference decode strictly; rows with object pickles (datetime,
//!   timezone, old raw `V1Pod`) keep the previous `"{}"` output until a follow-up row.
//! - `in_loop`/`loop_iteration` come from the serialized Dag's loop tree and `dynamic_region`
//!   ancestry.
//! - The single route's "Task instance is mapped, add the map_index value to the URL" needs the
//!   serialized Dag; here a row is selected by `region_index` alone.
//!
//! The list applies the UI's hot-path filters (`state`, `task_id`, `map_index`, the
//! `run_after`/`logical_date`/`start_date`/`end_date`/`duration` ranges and `pool`/`queue`/
//! `executor`); any other query key makes the front door answer with the reference api-server.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::api_error::ApiError;
use crate::cursor::{self, CursorValue, EXACT_COUNT_LIMIT, SortColumn, SortKind};
use crate::dag_list::{
    Bind, Clause, ListError, ListParams, bind_all, bind_all_scalar, check_order, clause,
    int_list_values, int_param, order_api_error, parse_params_query_lenient, parse_params_with,
    prefix_clause, push_datetime_ranges, push_float_ranges, render, search_clause, uuid_value,
    validation_error,
};
use crate::dag_versions::DagVersion;
use crate::query::{self, QueryParamError};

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

/// The 3.4.1 query keys the native task-instance list applies.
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
    "updated_at_gte",
    "updated_at_gt",
    "updated_at_lte",
    "updated_at_lt",
    "duration_gte",
    "duration_gt",
    "duration_lte",
    "duration_lt",
    "task_display_name_pattern",
    "task_display_name_prefix_pattern",
    "task_group_id",
    "dag_id_pattern",
    "dag_id_prefix_pattern",
    "run_id_pattern",
    "run_id_prefix_pattern",
    "pool",
    "pool_name_pattern",
    "pool_name_prefix_pattern",
    "queue",
    "queue_name_pattern",
    "queue_name_prefix_pattern",
    "executor",
    "version_number",
    "teams",
    "try_number",
    "operator",
    "operator_name_pattern",
    "operator_name_prefix_pattern",
    "rendered_map_index_pattern",
    "rendered_map_index_prefix_pattern",
    "region_id",
    "region_index",
    "loop_id",
    "iteration",
    "cursor",
];

/// The query keys the 3.4.1 `listMapped` route exposes (no cursor, teams, task/group or id patterns).
pub(crate) const MAPPED_APPLIED_KEYS: &[&str] = &[
    "limit",
    "offset",
    "order_by",
    "state",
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
    "updated_at_gte",
    "updated_at_gt",
    "updated_at_lte",
    "updated_at_lt",
    "duration_gte",
    "duration_gt",
    "duration_lte",
    "duration_lt",
    "pool",
    "pool_name_pattern",
    "pool_name_prefix_pattern",
    "queue",
    "queue_name_pattern",
    "queue_name_prefix_pattern",
    "executor",
    "version_number",
    "try_number",
    "operator",
    "operator_name_pattern",
    "operator_name_prefix_pattern",
    "rendered_map_index_pattern",
    "rendered_map_index_prefix_pattern",
    "region_id",
    "region_index",
];

#[derive(Debug)]
pub struct TaskInstanceListParams {
    pub list: ListParams,
    clauses: Vec<Clause>,
    /// `QueryTaskInstanceTaskGroupFilter`: last value wins, including an empty group id.
    pub task_group_id: Option<String>,
    pub region_id: Option<Uuid>,
    pub region_index: Option<i32>,
    pub loop_id: Option<String>,
    pub iteration: Option<i32>,
    order_error: Option<String>,
    order_values: Vec<String>,
}

impl TaskInstanceListParams {
    /// The parameters `POST taskInstances/list` builds from its body.
    pub(crate) fn batch(list: ListParams, clauses: Vec<Clause>, order: Option<String>) -> Self {
        Self {
            list,
            clauses,
            task_group_id: None,
            region_id: None,
            region_index: None,
            loop_id: None,
            iteration: None,
            order_values: order.clone().into_iter().collect(),
            order_error: order,
        }
    }

    pub fn check_order(&self) -> Result<(), ListError> {
        check_order(self.order_error.clone(), &self.order_values)
    }

    pub fn order_api_error(&self) -> Option<ApiError> {
        self.check_order().err().map(order_api_error)
    }
}

/// Shared filter validation + clause construction for the task-instance list and `listMapped`.
struct ParsedTi {
    clauses: Vec<Clause>,
    task_group_id: Option<String>,
    region_id: Option<Uuid>,
    region_index: Option<i32>,
    loop_id: Option<String>,
    iteration: Option<i32>,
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

fn parse_ti_params_inner(query: &str, mapped: bool) -> Result<TaskInstanceListParams, ListError> {
    let keys: &[&str] = if mapped {
        MAPPED_APPLIED_KEYS
    } else {
        APPLIED_KEYS
    };
    let parsed = parse_params_query_lenient(query, &ORDER_FIELDS, keys)?;
    let filters = &parsed.params.filters;
    validate_state(filters)?;
    let built = validate_and_build_ti_filters(filters, mapped, parsed.validation)?;
    Ok(TaskInstanceListParams {
        list: parsed.params,
        clauses: built.clauses,
        task_group_id: built.task_group_id,
        region_id: built.region_id,
        region_index: built.region_index,
        loop_id: built.loop_id,
        iteration: built.iteration,
        order_error: parsed.order_error,
        order_values: parsed.order_values,
    })
}

/// The task-instance list's filters, converted and validated as the route's FastAPI dependencies
/// do (`routes/public/task_instances.py:555-680`, `common/parameters/{filter,range,task_instance}.py`).
pub fn parse_ti_list_params(query: &str) -> Result<TaskInstanceListParams, ListError> {
    let params = parse_ti_params_inner(query, false)?;
    params.check_order()?;
    Ok(params)
}

/// The REST handler parses first and resolves `order_by` after its Dag/region/loop body checks.
pub fn parse_ti_list_params_unchecked(query: &str) -> Result<TaskInstanceListParams, ListError> {
    parse_ti_params_inner(query, false)
}

/// `GET …/taskInstances/{task_id}/listMapped`: the same validators without the list-only keys.
pub fn parse_mapped_list_params(query: &str) -> Result<TaskInstanceListParams, ListError> {
    parse_ti_params_inner(query, true)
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

fn validate_and_build_ti_filters(
    filters: &[(String, String)],
    mapped: bool,
    parsed_validation: Vec<QueryParamError>,
) -> Result<ParsedTi, ListError> {
    let last = |name: &str| query::last(filters, name);
    let mut errors = Vec::new();

    // Range filters in route declaration order. Their clauses are kept in the list's SQL order.
    let mut range_clauses = Vec::new();
    push_datetime_ranges(
        filters,
        &mut errors,
        "run_after",
        "dr.run_after",
        false,
        None,
        &mut range_clauses,
    );
    push_datetime_ranges(
        filters,
        &mut errors,
        "logical_date",
        "dr.logical_date",
        false,
        None,
        &mut range_clauses,
    );
    push_datetime_ranges(
        filters,
        &mut errors,
        "start_date",
        "ti.start_date",
        true,
        Some("ti.end_date"),
        &mut range_clauses,
    );
    push_datetime_ranges(
        filters,
        &mut errors,
        "end_date",
        "ti.end_date",
        true,
        None,
        &mut range_clauses,
    );
    push_datetime_ranges(
        filters,
        &mut errors,
        "updated_at",
        "ti.updated_at",
        false,
        None,
        &mut range_clauses,
    );
    push_float_ranges(
        filters,
        &mut errors,
        "duration",
        "ti.duration",
        &mut range_clauses,
    );

    let version_numbers = int_list_values(filters, &mut errors, "version_number");
    let try_numbers = int_list_values(filters, &mut errors, "try_number");
    let map_indexes = int_list_values(filters, &mut errors, "map_index");
    errors.extend(parsed_validation);

    let mut region_id = None;
    if let Some(raw) = last("region_id") {
        match uuid_value("region_id", raw) {
            Ok(id) => region_id = Some(id),
            Err(error) => errors.push(error),
        }
    }
    let mut region_index = None;
    if let Some(raw) = last("region_index") {
        match int_param("region_index", raw, Some(-1)) {
            Ok(value) => region_index = Some(i32::try_from(value).unwrap_or(i32::MAX)),
            Err(error) => errors.push(error),
        }
    }
    let loop_id = if mapped {
        None
    } else {
        last("loop_id").map(str::to_string)
    };
    let mut iteration = None;
    if !mapped && let Some(raw) = last("iteration") {
        match int_param("iteration", raw, Some(1)) {
            Ok(value) => iteration = Some(i32::try_from(value).unwrap_or(i32::MAX)),
            Err(error) => errors.push(error),
        }
    }
    if !errors.is_empty() {
        return Err(validation_error(errors));
    }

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

    if !mapped && let Some(task_id) = last("task_id").filter(|value| !value.is_empty()) {
        clauses.push(clause(
            "ti.task_id = ?",
            vec![Bind::Text(task_id.to_string())],
        ));
    }

    if !map_indexes.is_empty() {
        clauses.push(clause(
            format!("{} = any(?)", crate::hitl::PUBLIC_MAP_INDEX),
            vec![Bind::Ints(map_indexes)],
        ));
    }
    clauses.extend(range_clauses);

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

    let task_display_name = "coalesce(ti.task_display_name, ti.task_id)";
    if !mapped {
        for (key, column) in [
            ("task_display_name_pattern", task_display_name),
            ("task_display_name_prefix_pattern", task_display_name),
            ("dag_id_pattern", "ti.dag_id"),
            ("dag_id_prefix_pattern", "ti.dag_id"),
            ("run_id_pattern", "ti.run_id"),
            ("run_id_prefix_pattern", "ti.run_id"),
        ] {
            if let Some(value) = last(key) {
                clauses.push(if key.ends_with("_prefix_pattern") {
                    prefix_clause(column, value, true)
                } else {
                    search_clause(column, value, true)
                });
            }
        }
    }
    for (key, column) in [
        ("pool_name_pattern", "ti.pool"),
        ("pool_name_prefix_pattern", "ti.pool"),
        ("queue_name_pattern", "ti.queue"),
        ("queue_name_prefix_pattern", "ti.queue"),
        ("operator_name_pattern", "ti.custom_operator_name"),
        ("operator_name_prefix_pattern", "ti.custom_operator_name"),
        (
            "rendered_map_index_pattern",
            crate::hitl::RENDERED_MAP_INDEX,
        ),
        (
            "rendered_map_index_prefix_pattern",
            crate::hitl::RENDERED_MAP_INDEX,
        ),
    ] {
        if let Some(value) = last(key) {
            clauses.push(if key.ends_with("_prefix_pattern") {
                prefix_clause(column, value, true)
            } else {
                search_clause(column, value, true)
            });
        }
    }

    if !version_numbers.is_empty() {
        clauses.push(clause(
            "exists (select 1 from dag_version dv where dv.id = ti.dag_version_id \
             and dv.version_number = any(?))",
            vec![Bind::Ints(version_numbers)],
        ));
    }
    if !try_numbers.is_empty() {
        clauses.push(clause(
            "ti.try_number = any(?)",
            vec![Bind::Ints(try_numbers)],
        ));
    }
    let operators: Vec<String> = filters
        .iter()
        .filter(|(key, _)| key == "operator")
        .map(|(_, value)| value.clone())
        .collect();
    if !operators.is_empty() {
        clauses.push(clause("ti.operator = any(?)", vec![Bind::Texts(operators)]));
    }

    if !mapped {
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
    }

    if let Some(id) = region_id {
        clauses.push(clause(
            "ti.region_id = ?::uuid",
            vec![Bind::Text(id.to_string())],
        ));
    }
    if let Some(index) = region_index {
        clauses.push(clause("ti.region_index = ?", vec![Bind::Int(index)]));
    }

    let task_group_id = if mapped {
        None
    } else {
        last("task_group_id").map(str::to_string)
    };
    Ok(ParsedTi {
        clauses,
        task_group_id,
        region_id,
        region_index,
        loop_id,
        iteration,
    })
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    crate::dag_list::isoformat_z(value)
}

/// `Annotated[str, BeforeValidator(str)]` over the pickled `executor_config` column.
pub fn executor_config_str(pickled: Option<&[u8]>) -> String {
    crate::executor_config::str_from_pickle(pickled)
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
               ti.rendered_map_index as raw_rendered_map_index,
               coalesce(ti.task_display_name, ti.task_id) as task_display_name,
               dr.logical_date, dr.run_after, ti.start_date, ti.end_date, ti.duration, ti.state,
               ti.try_number, ti.max_tries, ti.hostname, ti.unixname,
               ti.pool, ti.pool_slots, ti.queue, ti.priority_weight, ti.operator,
               ti.custom_operator_name as operator_name, ti.queued_dttm, ti.scheduled_dttm, ti.pid,
               ti.executor, ti.executor_config, ti.retry_reason, ti.retry_at, ti.trigger_id,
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

/// `TriggerResponse` and, when a triggerer holds the trigger, its `JobResponse`. The reference
/// always answers empty `kwargs`: they may hold secrets.
async fn trigger_and_job(
    pool: &PgPool,
    id: i32,
) -> Result<(Option<serde_json::Value>, Option<serde_json::Value>), sqlx::Error> {
    let Some(row) = sqlx::query(
        r#"
        select t.classpath, t.created_date, t.queue as trigger_queue, t.triggerer_id,
               j.id as job_id, j.dag_id, j.state, j.job_type, j.start_date, j.end_date,
               j.latest_heartbeat, j.executor_class, j.hostname, j.unixname, j.bundle_names,
               array(select jt.team_name from job_team jt where jt.job_id = j.id order by 1) as team_names,
               (select coalesce(d.dag_display_name, d.dag_id) from dag d where d.dag_id = j.dag_id)
                   as dag_display_name
        from trigger t
        left join job j on j.id = t.triggerer_id
        where t.id = $1
        "#,
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok((None, None));
    };
    let trigger = serde_json::json!({
        "id": id,
        "classpath": row.try_get::<String, _>("classpath")?,
        "kwargs": "{}",
        "created_date": isoformat_z(row.try_get("created_date")?),
        "queue": row.try_get::<Option<String>, _>("trigger_queue")?,
        "triggerer_id": row.try_get::<Option<i32>, _>("triggerer_id")?,
    });
    let job = match row.try_get::<Option<i32>, _>("job_id")? {
        None => None,
        Some(job_id) => Some(serde_json::json!({
            "id": job_id,
            "dag_id": row.try_get::<Option<String>, _>("dag_id")?,
            "state": row.try_get::<Option<String>, _>("state")?,
            "job_type": row.try_get::<Option<String>, _>("job_type")?,
            "start_date": isoformat_z(row.try_get("start_date")?),
            "end_date": isoformat_z(row.try_get("end_date")?),
            "latest_heartbeat": isoformat_z(row.try_get("latest_heartbeat")?),
            "executor_class": row.try_get::<Option<String>, _>("executor_class")?,
            "hostname": row.try_get::<Option<String>, _>("hostname")?,
            "unixname": row.try_get::<Option<String>, _>("unixname")?,
            "team_names": row.try_get::<Vec<String>, _>("team_names")?,
            "bundle_names": row.try_get::<Option<serde_json::Value>, _>("bundle_names")?,
            "dag_display_name": row.try_get::<Option<String>, _>("dag_display_name")?,
        })),
    };
    Ok((Some(trigger), job))
}

/// The Dag versions already read for this answer: the rows of a page mostly share one.
type Versions = HashMap<String, Option<DagVersion>>;

async fn row_to_ti(
    pool: &PgPool,
    row: &sqlx::postgres::PgRow,
    versions: &mut Versions,
) -> Result<TaskInstance, sqlx::Error> {
    let dag_version_id: Option<String> = row.try_get("dag_version_id")?;
    let raw_dag_version_id = dag_version_id
        .as_deref()
        .and_then(|id| Uuid::parse_str(id).ok());
    let dag_version = match dag_version_id {
        Some(id) => match versions.get(&id) {
            Some(version) => version.clone(),
            None => {
                let version = version_by_id(pool, &id).await?;
                versions.insert(id, version.clone());
                version
            }
        },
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
    let (trigger, triggerer_job) = match row.try_get::<Option<i32>, _>("trigger_id")? {
        Some(id) => trigger_and_job(pool, id).await?,
        None => (None, None),
    };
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
        trigger,
        triggerer_job,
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

/// The resolved `SortParam` columns of the task-instance list and `listMapped`: the public map
/// index is the default; `rendered_map_index` expands to its compound raw-label + map-index
/// sort; the primary key `id` is appended with the first term's direction when absent
/// (`common/parameters/sort.py:59-133`, `routes/public/task_instances.py:244-281`).
fn ti_order_columns(order: &[(String, bool)]) -> Result<Vec<SortColumn>, ApiError> {
    let requested: Vec<(String, bool)> = if order.is_empty() {
        vec![("map_index".to_string(), false)]
    } else {
        order.to_vec()
    };
    let mut columns = Vec::with_capacity(requested.len() + 1);
    for (name, descending) in &requested {
        match name.as_str() {
            "id" => columns.push(SortColumn {
                attr: "id".to_string(),
                sql: "ti.id".to_string(),
                desc: *descending,
                kind: SortKind::Uuid,
            }),
            "state" => columns.push(SortColumn {
                attr: "state".to_string(),
                sql: "ti.state".to_string(),
                desc: *descending,
                kind: SortKind::Text,
            }),
            "duration" => columns.push(SortColumn {
                attr: "duration".to_string(),
                sql: "ti.duration".to_string(),
                desc: *descending,
                kind: SortKind::Float,
            }),
            "start_date" => columns.push(SortColumn {
                attr: "start_date".to_string(),
                sql: "ti.start_date".to_string(),
                desc: *descending,
                kind: SortKind::Timestamp,
            }),
            "end_date" => columns.push(SortColumn {
                attr: "end_date".to_string(),
                sql: "ti.end_date".to_string(),
                desc: *descending,
                kind: SortKind::Timestamp,
            }),
            "map_index" => columns.push(SortColumn {
                attr: "map_index".to_string(),
                sql: crate::hitl::PUBLIC_MAP_INDEX.to_string(),
                desc: *descending,
                kind: SortKind::Int,
            }),
            "try_number" => columns.push(SortColumn {
                attr: "try_number".to_string(),
                sql: "ti.try_number".to_string(),
                desc: *descending,
                kind: SortKind::Int,
            }),
            "logical_date" => columns.push(SortColumn {
                attr: "logical_date".to_string(),
                sql: "dr.logical_date".to_string(),
                desc: *descending,
                kind: SortKind::Timestamp,
            }),
            "run_after" => columns.push(SortColumn {
                attr: "run_after".to_string(),
                sql: "dr.run_after".to_string(),
                desc: *descending,
                kind: SortKind::Timestamp,
            }),
            "data_interval_start" => columns.push(SortColumn {
                attr: "data_interval_start".to_string(),
                sql: "dr.data_interval_start".to_string(),
                desc: *descending,
                kind: SortKind::Timestamp,
            }),
            "data_interval_end" => columns.push(SortColumn {
                attr: "data_interval_end".to_string(),
                sql: "dr.data_interval_end".to_string(),
                desc: *descending,
                kind: SortKind::Timestamp,
            }),
            "rendered_map_index" => {
                columns.push(SortColumn {
                    attr: "_rendered_map_index".to_string(),
                    sql: "ti.rendered_map_index".to_string(),
                    desc: *descending,
                    kind: SortKind::Text,
                });
                columns.push(SortColumn {
                    attr: "map_index".to_string(),
                    sql: crate::hitl::PUBLIC_MAP_INDEX.to_string(),
                    desc: *descending,
                    kind: SortKind::Int,
                });
            }
            "operator" => columns.push(SortColumn {
                attr: "operator".to_string(),
                sql: "ti.operator".to_string(),
                desc: *descending,
                kind: SortKind::Text,
            }),
            other => {
                return Err(ApiError::BadRequest(format!(
                    "Ordering with '{other}' is disallowed or the attribute does not exist on the model"
                )));
            }
        }
    }
    if !columns.iter().any(|column| column.attr == "id") {
        let descending = requested.first().is_some_and(|(_, descending)| *descending);
        columns.push(SortColumn {
            attr: "id".to_string(),
            sql: "ti.id".to_string(),
            desc: descending,
            kind: SortKind::Uuid,
        });
    }
    Ok(columns)
}

fn mapped_order_clause(params: &ListParams) -> Result<String, ApiError> {
    let columns = ti_order_columns(&params.order)?;
    Ok(cursor::order_sql(&columns, false))
}

fn ti_cursor_values(
    row: &sqlx::postgres::PgRow,
    columns: &[SortColumn],
) -> Result<Vec<CursorValue>, ApiError> {
    columns
        .iter()
        .map(|column| {
            Ok(match column.attr.as_str() {
                "id" => CursorValue::Str(row.try_get::<String, _>("id")?),
                "state" => CursorValue::text(row.try_get::<Option<String>, _>("state")?),
                "duration" => row
                    .try_get::<Option<f64>, _>("duration")?
                    .map_or(CursorValue::Null, CursorValue::Float),
                "start_date" => CursorValue::timestamp(row.try_get("start_date")?),
                "end_date" => CursorValue::timestamp(row.try_get("end_date")?),
                "logical_date" => CursorValue::timestamp(row.try_get("logical_date")?),
                "run_after" => CursorValue::timestamp(row.try_get("run_after")?),
                "map_index" => CursorValue::Int(row.try_get::<i32, _>("map_index")? as i128),
                "try_number" => CursorValue::Int(row.try_get::<i32, _>("try_number")? as i128),
                "operator" => CursorValue::text(row.try_get::<Option<String>, _>("operator")?),
                "_rendered_map_index" => {
                    CursorValue::text(row.try_get::<Option<String>, _>("raw_rendered_map_index")?)
                }
                // The reference `row_value` raises `NotImplementedError` for these column-form
                // `to_replace` keys: `TaskInstance` exposes no such attribute. Keep the 500 when
                // a cursor boundary must be encoded; an explicit empty cursor on a complete page
                // encodes nothing and still answers 200.
                "data_interval_start" | "data_interval_end" => {
                    return Err(ApiError::Internal(
                        "cursor pagination cannot resolve data_interval column".to_string(),
                    ));
                }
                other => {
                    return Err(ApiError::Internal(format!(
                        "unsupported cursor sort column {other}"
                    )));
                }
            })
        })
        .collect()
}

fn encode_ti_cursor(
    row: &sqlx::postgres::PgRow,
    columns: &[SortColumn],
) -> Result<String, ApiError> {
    cursor::encode_cursor(&ti_cursor_values(row, columns)?)
}

/// Whether the task exists in the run's serialized Dag and expands; `None` = task not found.
async fn task_needs_expansion(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
) -> Result<Option<bool>, ApiError> {
    let version: Option<String> = sqlx::query_scalar(
        "select created_dag_version_id::text from dag_run where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await?
    .flatten();
    let row = match version {
        Some(version) => {
            sqlx::query(
                "select data, data_compressed from serialized_dag \
                 where dag_version_id = $1::uuid limit 1",
            )
            .bind(version)
            .fetch_optional(pool)
            .await?
        }
        None => None,
    };
    let row = match row {
        Some(row) => Some(row),
        None => {
            sqlx::query(
                "select s.data, s.data_compressed from dag_version v \
                 join serialized_dag s on s.dag_version_id = v.id \
                 where v.dag_id = $1 order by v.version_number desc limit 1",
            )
            .bind(dag_id)
            .fetch_optional(pool)
            .await?
        }
    };
    let data = match row {
        Some(row) => airflow_db::serialized_row_data(&row)?,
        None => None,
    };
    let Some(data) = data else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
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
        let flag = |key: &str| task.get(key).and_then(serde_json::Value::as_bool) == Some(true);
        flag("_needs_expansion") || flag("_is_mapped")
    }))
}

/// `GET …/taskInstances/{task_id}/listMapped` (`task_instances.py:205-360`): the task's own
/// expansion rows (`public_map_index >= 0`), with the map-index ordering by default.
pub async fn mapped_task_instances(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    params: &TaskInstanceListParams,
) -> Result<TaskInstanceCollection, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    if params.region_index.is_some() && params.region_id.is_none() {
        return Err(ApiError::BadRequest(
            "region_index requires region_id".to_string(),
        ));
    }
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
    let base_clauses = vec![
        clause("ti.working_set", Vec::new()),
        clause("ti.dag_id = ?", vec![Bind::Text(dag_id.to_string())]),
        clause("ti.run_id = ?", vec![Bind::Text(run_id.to_string())]),
        clause("ti.task_id = ?", vec![Bind::Text(task_id.to_string())]),
        clause(
            format!("{} >= 0", crate::hitl::PUBLIC_MAP_INDEX),
            Vec::new(),
        ),
    ];
    let mut region_clauses = Vec::new();
    if let Some(id) = params.region_id {
        region_clauses.push(clause(
            "ti.region_id = ?::uuid",
            vec![Bind::Text(id.to_string())],
        ));
    }
    if let Some(index) = params.region_index {
        region_clauses.push(clause("ti.region_index = ?", vec![Bind::Int(index)]));
    }
    let mut unfiltered_clauses = base_clauses.clone();
    unfiltered_clauses.extend(region_clauses);
    let (base_where, base_binds) = render(unfiltered_clauses);
    let unfiltered_total_count: i64 = bind_all_scalar(
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select count(*) from task_instance ti{base_where}"
        ))),
        &base_binds,
    )
    .fetch_one(pool)
    .await
    .map_err(|err| ApiError::Internal(err.to_string()))?;
    if unfiltered_total_count == 0 {
        return match task_needs_expansion(pool, dag_id, run_id, task_id).await? {
            None => Err(ApiError::NotFound(format!("Task id {task_id} not found"))),
            Some(false) => Err(ApiError::NotFound(format!(
                "Task id {task_id} is not mapped"
            ))),
            Some(true) => Ok(mapped(0)),
        };
    }
    if let Some(error) = params.order_api_error() {
        return Err(error);
    }
    let order = mapped_order_clause(&params.list)?;
    let mut clauses = base_clauses;
    clauses.extend(params.clauses.clone());
    let (where_clause, binds) = render(clauses);
    let count_sql = format!(
        "select count(*) from task_instance ti \
         join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id{where_clause}"
    );
    let total_entries: i64 =
        bind_all_scalar(sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql)), &binds)
            .fetch_one(pool)
            .await?;
    let sql = format!(
        "{TI_FROM} {where_clause} order by {order} limit ${} offset ${}",
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(params.list.limit)
        .bind(params.list.offset)
        .fetch_all(pool)
        .await?;
    let mut task_instances = Vec::with_capacity(rows.len());
    let mut versions = Versions::new();
    for row in &rows {
        task_instances.push(row_to_ti(pool, row, &mut versions).await?);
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

/// One task instance by id, archived attempts included (HITL details hang off the attempt row).
pub(crate) async fn by_id(pool: &PgPool, id: &str) -> Result<Option<TaskInstance>, sqlx::Error> {
    let sql = format!("{TI_FROM} where ti.id = $1::uuid");
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(pool)
        .await?;
    match row {
        Some(row) => {
            let mut instance = row_to_ti(pool, &row, &mut Versions::new()).await?;
            enrich(pool, std::slice::from_mut(&mut instance)).await?;
            Ok(Some(instance))
        }
        None => Ok(None),
    }
}

/// Task instances by id, in the caller's id order (clear dry-run lists keep their query order).
pub(crate) async fn by_ids_ordered(
    pool: &PgPool,
    ids: &[String],
) -> Result<Vec<TaskInstance>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!("{TI_FROM} where ti.id = any($1::uuid[]) and ti.working_set");
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .fetch_all(pool)
        .await?;
    let mut by_id = HashMap::with_capacity(rows.len());
    for row in &rows {
        let id: String = row.try_get("id")?;
        by_id.insert(id, row);
    }
    let mut task_instances = Vec::with_capacity(rows.len());
    let mut versions = Versions::new();
    for id in ids {
        if let Some(row) = by_id.get(id) {
            task_instances.push(row_to_ti(pool, row, &mut versions).await?);
        }
    }
    enrich(pool, &mut task_instances).await?;
    Ok(task_instances)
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
    let mut versions = Versions::new();
    for row in &rows {
        task_instances.push(row_to_ti(pool, row, &mut versions).await?);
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

async fn load_task_instances(
    pool: &PgPool,
    rows: &[sqlx::postgres::PgRow],
) -> Result<Vec<TaskInstance>, sqlx::Error> {
    let mut task_instances = Vec::with_capacity(rows.len());
    let mut versions = Versions::new();
    for row in rows {
        task_instances.push(row_to_ti(pool, row, &mut versions).await?);
    }
    enrich(pool, &mut task_instances).await?;
    Ok(task_instances)
}

pub async fn task_instances(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    params: &TaskInstanceListParams,
) -> Result<TaskInstanceCollection, ApiError> {
    task_instances_scoped(pool, dag_id, run_id, params, None).await
}

/// `loop_iteration_filter` (`services/public/task_coordinates.py:97-130`): rows in the named
/// loop's own region (own iteration index) and in the regions nested under any of its passes.
async fn loop_filter_clause(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    loop_id: &str,
    iteration: Option<i32>,
) -> Result<Clause, ApiError> {
    let rows = sqlx::query(
        "select id::text as id, node_id, parent_region_id::text as parent_region_id, \
         parent_region_index from dynamic_region where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_all(pool)
    .await?;
    let mut regions: HashMap<Uuid, (String, Option<Uuid>, Option<i32>)> = HashMap::new();
    for row in &rows {
        let id: String = row.try_get("id")?;
        let Ok(id) = Uuid::parse_str(&id) else {
            continue;
        };
        let parent: Option<String> = row.try_get("parent_region_id")?;
        regions.insert(
            id,
            (
                row.try_get("node_id")?,
                parent.and_then(|value| Uuid::parse_str(&value).ok()),
                row.try_get("parent_region_index")?,
            ),
        );
    }
    let mut nested = Vec::new();
    let mut own_node = Vec::new();
    for (id, (node_id, _, _)) in &regions {
        let mut current = *id;
        let mut index = -1i32;
        let mut seen = HashSet::new();
        let mut position = None;
        while current != Uuid::nil() {
            if !seen.insert(current) {
                return Err(ApiError::Internal("Cyclic region ancestry".to_string()));
            }
            let Some(region) = regions.get(&current) else {
                break;
            };
            if region.0 == loop_id {
                position = Some(index);
                break;
            }
            match (region.1, region.2) {
                (Some(parent), Some(parent_index)) => {
                    current = parent;
                    index = parent_index;
                }
                _ => break,
            }
        }
        if let Some(position) = position {
            if iteration.is_some() && node_id == loop_id {
                own_node.push(id.to_string());
            } else if iteration.is_none() || Some(position) == iteration {
                nested.push(id.to_string());
            }
        }
    }
    let mut parts = Vec::new();
    let mut binds = Vec::new();
    if !nested.is_empty() {
        parts.push("ti.region_id::text = any(?)");
        binds.push(Bind::Texts(nested));
    }
    if let Some(iteration) = iteration
        && !own_node.is_empty()
    {
        parts.push("(ti.region_id::text = any(?) and ti.region_index = ?)");
        binds.push(Bind::Texts(own_node));
        binds.push(Bind::Int(iteration));
    }
    if parts.is_empty() {
        return Ok(clause("false", Vec::new()));
    }
    Ok(clause(format!("({})", parts.join(" or ")), binds))
}

pub async fn task_instances_scoped(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    params: &TaskInstanceListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<TaskInstanceCollection, ApiError> {
    if params.iteration.is_some() && params.loop_id.is_none() {
        return Err(ApiError::BadRequest(
            "iteration requires loop_id".to_string(),
        ));
    }
    if params.region_index.is_some() && params.region_id.is_none() {
        return Err(ApiError::BadRequest(
            "region_index requires region_id".to_string(),
        ));
    }
    let mut clauses = task_instance_scope(dag_id, run_id);
    clauses.extend(params.clauses.clone());
    if let Some(group_id) = &params.task_group_id {
        let task_ids = task_group_filter_ids(pool, dag_id, run_id, group_id).await?;
        clauses.push(clause("ti.task_id = any(?)", vec![Bind::Texts(task_ids)]));
    }
    if let Some(loop_id) = &params.loop_id {
        if dag_id == "~" || run_id == "~" {
            return Err(ApiError::BadRequest(
                "loop_id requires a specific Dag run".to_string(),
            ));
        }
        clauses.push(loop_filter_clause(pool, dag_id, run_id, loop_id, params.iteration).await?);
    }
    if let Some(error) = params.order_api_error() {
        return Err(error);
    }
    if let Some(readable) = readable_dags {
        clauses.push(clause(
            "ti.dag_id = any(?)",
            vec![Bind::Texts(readable.iter().cloned().collect())],
        ));
    }
    task_instances_page(pool, clauses, &params.list).await
}

async fn task_instances_page(
    pool: &PgPool,
    clauses: Vec<Clause>,
    list: &ListParams,
) -> Result<TaskInstanceCollection, ApiError> {
    let columns = ti_order_columns(&list.order)?;

    if let Some(raw_cursor) = list.cursor.as_deref() {
        let page_limit = list.limit;
        let (base_where, base_binds) = render(clauses.clone());
        let mut query_clauses = clauses;
        let mut backward = false;
        if !raw_cursor.is_empty() {
            let (token, is_backward) = cursor::parse_cursor(raw_cursor);
            backward = is_backward;
            let values = cursor::decode_cursor(token)?;
            let predicate = cursor::keyset_clause(&columns, &values, backward)?;
            query_clauses.push(predicate);
        }
        let (query_where, query_binds) = render(query_clauses);
        let order = cursor::order_sql(&columns, backward);
        let sql = format!(
            "{TI_FROM} {query_where} order by {order} limit ${}",
            query_binds.len() + 1
        );
        let mut rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &query_binds)
            .bind(page_limit + 1)
            .fetch_all(pool)
            .await?;
        let has_more = rows.len() as i64 > page_limit;
        rows.truncate(page_limit as usize);
        if backward {
            rows.reverse();
        }
        let (has_prev, has_next) = if backward {
            (has_more, true)
        } else {
            (!raw_cursor.is_empty(), has_more)
        };
        let task_instances = load_task_instances(pool, &rows).await?;
        let count_sql = format!(
            "select count(*) from (select 1 from task_instance ti \
             join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id{base_where} \
             limit {EXACT_COUNT_LIMIT}) bounded"
        );
        let total_entries: i64 = bind_all_scalar(
            sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql)),
            &base_binds,
        )
        .fetch_one(pool)
        .await?;
        let next_cursor = if has_next && !rows.is_empty() {
            let last = rows.last().expect("rows is not empty");
            Some(encode_ti_cursor(last, &columns)?)
        } else {
            None
        };
        let previous_cursor = if has_prev && !rows.is_empty() {
            let first = rows.first().expect("rows is not empty");
            Some(cursor::make_backward_cursor(&encode_ti_cursor(
                first, &columns,
            )?))
        } else {
            None
        };
        return Ok(TaskInstanceCollection {
            task_instances,
            total_entries,
            total_entries_limit: Some(EXACT_COUNT_LIMIT),
            next_cursor,
            previous_cursor,
        });
    }

    let (where_clause, binds) = render(clauses);
    let count_sql = format!(
        "select count(*) from task_instance ti \
         join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id{where_clause}"
    );
    let total_entries: i64 =
        bind_all_scalar(sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql)), &binds)
            .fetch_one(pool)
            .await?;
    let order = cursor::order_sql(&columns, false);
    let sql = format!(
        "{TI_FROM} {where_clause} order by {order} limit ${} offset ${}",
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(list.limit)
        .bind(list.offset)
        .fetch_all(pool)
        .await?;
    let task_instances = load_task_instances(pool, &rows).await?;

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
                let row = sqlx::query(
                    "select s.data->'dag' as dag, s.data_compressed from dag_version v \
                     join serialized_dag s on s.dag_version_id = v.id \
                     where v.id = $1::uuid limit 1",
                )
                .bind(version_id)
                .fetch_optional(pool)
                .await?;
                if let Some(row) = row {
                    return airflow_db::serialized_row_dag(&row).map(Some);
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
    let mut version = row
        .as_ref()
        .map(crate::dag_versions::from_row)
        .transpose()?;
    crate::bundle_links::fill(pool, version.as_mut_slice()).await?;
    Ok(version)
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
    let mut instance = row_to_ti(pool, &row, &mut Versions::new()).await?;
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

/// `DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}`:
/// deletes every attempt (live and archived) in the addressed region after confirming the live
/// row exists (`models/taskinstance.py:1708-1729`).
pub async fn delete_task_instance_attempts(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    region_index: i32,
    region_id: Uuid,
) -> Result<bool, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let mut tx = pool.begin().await.map_err(|err| err.to_string())?;
    let region = region_id.to_string();
    let exists: bool = sqlx::query_scalar(
        "select exists(select 1 from task_instance \
         where dag_id = $1 and run_id = $2 and task_id = $3 and working_set \
           and region_id = $4::uuid and region_index = $5)",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(&region)
    .bind(region_index)
    .fetch_one(&mut *tx)
    .await
    .map_err(|err| err.to_string())?;
    if !exists {
        return Ok(false);
    }
    sqlx::query(
        "delete from task_instance \
         where dag_id = $1 and run_id = $2 and task_id = $3 \
           and region_id = $4::uuid and region_index = $5",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(&region)
    .bind(region_index)
    .execute(&mut *tx)
    .await
    .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok(true)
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
            ("updated_at_gte", "2026-12-01T00:00:00Z"),
            ("updated_at_gt", "2026-12-01T00:00:00Z"),
            ("updated_at_lte", "2026-12-01T00:00:00Z"),
            ("updated_at_lt", "2026-12-01T00:00:00Z"),
            ("duration_gte", "1"),
            ("duration_gt", "1"),
            ("duration_lte", "1"),
            ("duration_lt", "1"),
            ("task_display_name_pattern", "task"),
            ("task_display_name_prefix_pattern", "task"),
            ("dag_id_pattern", "canary"),
            ("dag_id_prefix_pattern", "canary"),
            ("run_id_pattern", "run"),
            ("run_id_prefix_pattern", "run"),
            ("pool", "default_pool"),
            ("pool_name_pattern", "default"),
            ("pool_name_prefix_pattern", "default"),
            ("queue", "default"),
            ("queue_name_pattern", "default"),
            ("queue_name_prefix_pattern", "default"),
            ("executor", "LocalExecutor"),
            ("version_number", "1"),
            ("teams", "team_a"),
            ("try_number", "1"),
            ("operator", "BashOperator"),
            ("operator_name_pattern", "Bash"),
            ("operator_name_prefix_pattern", "Bash"),
            ("rendered_map_index_pattern", "0"),
            ("rendered_map_index_prefix_pattern", "0"),
            ("region_id", "00000000-0000-0000-0000-000000000000"),
            ("region_index", "0"),
        ];
        // limit/offset/order_by/cursor, task_group_id, loop_id and iteration do not add a clause
        // through the synchronous filter builder.
        assert_eq!(samples.len(), APPLIED_KEYS.len() - 7);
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
        let coordinates = parse_ti_list_params(
            "region_id=00000000-0000-0000-0000-000000000000&region_index=2&loop_id=loop&iteration=3",
        )
        .expect("valid coordinates");
        assert_eq!(coordinates.region_index, Some(2));
        assert_eq!(coordinates.loop_id.as_deref(), Some("loop"));
        assert_eq!(coordinates.iteration, Some(3));
    }

    #[test]
    fn unknown_keys_are_ignored_and_new_filters_validate_like_pydantic() {
        let params = parse_ti_list_params("fields=0&unknown=1&limit=2").expect("ignored");
        assert!(params.clauses.is_empty());
        assert_eq!(params.list.limit, 2);
        let mapped = parse_mapped_list_params("task_id=x&cursor=&dag_id_pattern=y&unknown=1")
            .expect("listMapped ignores keys it does not declare");
        assert!(mapped.clauses.is_empty());
        assert_eq!(mapped.list.cursor, None);

        let err = parse_ti_list_params(
            "version_number=x&try_number=y&map_index=z&limit=-1&offset=-2&region_id=nope&region_index=-2&iteration=0",
        )
        .expect_err("invalid");
        assert_eq!(err.status(), 422);
        let body: serde_json::Value = serde_json::from_str(&err.body()).unwrap();
        let detail = body["detail"].as_array().unwrap();
        let locs: Vec<&serde_json::Value> = detail.iter().map(|error| &error["loc"][1]).collect();
        assert_eq!(
            locs,
            vec![
                &serde_json::json!("version_number"),
                &serde_json::json!("try_number"),
                &serde_json::json!("map_index"),
                &serde_json::json!("limit"),
                &serde_json::json!("offset"),
                &serde_json::json!("region_id"),
                &serde_json::json!("region_index"),
                &serde_json::json!("iteration"),
            ]
        );
        assert_eq!(
            detail[0]["loc"],
            serde_json::json!(["query", "version_number", 0])
        );
        assert_eq!(detail[5]["type"], "uuid_parsing");
        assert_eq!(detail[6]["ctx"]["ge"], -1);
        assert_eq!(detail[7]["ctx"]["ge"], 1);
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
        let clause = mapped_order_clause(&ListParams::default()).expect("valid");
        assert!(clause.starts_with(crate::hitl::PUBLIC_MAP_INDEX));
        assert!(clause.ends_with("ti.id asc"));
        let params = ListParams {
            order: vec![("map_index".to_string(), true)],
            ..ListParams::default()
        };
        let clause = mapped_order_clause(&params).expect("valid");
        assert!(clause.starts_with(crate::hitl::PUBLIC_MAP_INDEX));
        assert!(clause.contains("desc"));
        assert!(clause.ends_with("ti.id desc"));
    }

    #[test]
    fn rendered_map_index_uses_the_compound_sort() {
        let params = parse_ti_list_params("order_by=rendered_map_index").expect("allowed");
        let columns = ti_order_columns(&params.list.order).expect("valid");
        let attrs: Vec<&str> = columns.iter().map(|column| column.attr.as_str()).collect();
        assert_eq!(attrs, vec!["_rendered_map_index", "map_index", "id"]);
        assert!(columns.iter().all(|column| !column.desc));
        assert_eq!(
            cursor::order_sql(&columns, false),
            format!(
                "ti.rendered_map_index asc, {} asc, ti.id asc",
                crate::hitl::PUBLIC_MAP_INDEX
            )
        );

        let params = parse_ti_list_params("order_by=-rendered_map_index").expect("allowed");
        let columns = ti_order_columns(&params.list.order).expect("valid");
        assert!(columns.iter().all(|column| column.desc));
        assert!(cursor::order_sql(&columns, false).ends_with("ti.id desc"));
    }

    #[test]
    fn task_instances_default_sort_is_the_public_map_index_then_id() {
        let columns = ti_order_columns(&[]).expect("valid");
        let attrs: Vec<&str> = columns.iter().map(|column| column.attr.as_str()).collect();
        assert_eq!(attrs, vec!["map_index", "id"]);
        assert_eq!(
            cursor::order_sql(&columns, false),
            format!("{} asc, ti.id asc", crate::hitl::PUBLIC_MAP_INDEX)
        );
    }

    #[test]
    fn cursor_is_accepted_on_task_instances_only() {
        let params = parse_ti_list_params("order_by=map_index&cursor=").expect("cursor allowed");
        assert_eq!(params.list.cursor.as_deref(), Some(""));
        let params = parse_ti_list_params("cursor=a&cursor=b").expect("last wins");
        assert_eq!(params.list.cursor.as_deref(), Some("b"));
        assert_eq!(
            parse_mapped_list_params("cursor=")
                .expect("listMapped ignores the undeclared cursor")
                .list
                .cursor,
            None
        );
    }

    #[test]
    fn too_many_order_terms_are_a_400_with_the_python_repr() {
        let query = (0..=crate::dag_list::MAX_ORDER_BY)
            .map(|_| "order_by=map_index")
            .collect::<Vec<_>>()
            .join("&");
        let err = parse_ti_list_params(&query).expect_err("too many");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with more than 10 parameters is not allowed. Provided: ['map_index', 'map_index', 'map_index', 'map_index', 'map_index', 'map_index', 'map_index', 'map_index', 'map_index', 'map_index', 'map_index']"}"#
        );
    }

    #[test]
    fn explicit_order_uses_the_run_columns_not_task_instance_ones() {
        let params = parse_ti_params("order_by=logical_date&order_by=-map_index").expect("allowed");
        let clause = mapped_order_clause(&params).expect("valid");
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
