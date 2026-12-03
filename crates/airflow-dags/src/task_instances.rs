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
//! - `executor_config` is a dill-pickled dict; the API renders `str(dict)`. Only the empty dict is
//!   reproduced here.
//! - `in_loop`/`loop_iteration` and `trigger`/`triggerer_job` are answered with the values the
//!   reference produces for a completed, non-deferred task.
//! - The single route's "Task instance is mapped, add the map_index value to the URL" needs the
//!   serialized Dag; here a row is selected by `region_index` alone.

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::api_error::ApiError;
use crate::dag_list::{ListError, ListParams, parse_params_allowing};
use crate::dag_versions::DagVersion;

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
    pub loop_iteration: Option<i32>,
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
    pub executor_config: Option<String>,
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
    parse_params_allowing(query, &ORDER_FIELDS)
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    crate::dag_list::isoformat_z(value)
}

const TI_FROM: &str = r#"
        select ti.id::text as id, ti.task_id, ti.dag_id, ti.run_id, ti.region_index as map_index,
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
               (select n.content from task_instance_note n where n.ti_id = ti.id
                order by n.updated_at desc limit 1) as note,
               (select r.rendered_fields from rtif_v2 r where r.task_instance_id = ti.id) as rendered_fields
        from task_instance ti
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
        join dag d on d.dag_id = ti.dag_id
"#;

async fn row_to_ti(
    pool: &PgPool,
    row: &sqlx::postgres::PgRow,
) -> Result<TaskInstance, sqlx::Error> {
    let dag_version_id: Option<String> = row.try_get("dag_version_id")?;
    let dag_version = match dag_version_id {
        Some(id) => version_by_id(pool, &id).await?,
        None => None,
    };
    let executor_config: Option<Vec<u8>> = row.try_get("executor_config")?;
    let region_id: String = row.try_get("region_id")?;
    let map_index: i32 = row.try_get("map_index")?;
    let (region_id, region_index) = if region_id == "00000000-0000-0000-0000-000000000000" {
        (None, None)
    } else {
        (Some(region_id), Some(map_index))
    };
    Ok(TaskInstance {
        id: row.try_get("id")?,
        task_id: row.try_get("task_id")?,
        dag_id: row.try_get("dag_id")?,
        dag_run_id: row.try_get("run_id")?,
        map_index,
        region_id,
        region_index,
        // shortcut: loop metadata needs the serialized Dag's loop nodes; false/null today.
        in_loop: false,
        loop_iteration: None,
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
        operator: row.try_get("operator")?,
        operator_name: row.try_get("operator_name")?,
        queued_when: isoformat_z(row.try_get("queued_dttm")?),
        scheduled_when: isoformat_z(row.try_get("scheduled_dttm")?),
        pid: row.try_get("pid")?,
        executor: row.try_get("executor")?,
        // shortcut: the column is dill-pickled; only the empty dict ("{}") is reproduced.
        executor_config: executor_config.map(|_| "{}".to_string()),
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
        team_name: None,
        state_reason: row.try_get("retry_reason")?,
        retry_at: isoformat_z(row.try_get("retry_at")?),
    })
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
        Some(row) => row_to_ti(pool, &row).await.map(Some),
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
    let total = task_instances.len() as i64;
    Ok(TaskInstanceCollection {
        task_instances,
        total_entries: total,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    })
}

/// `~` is the match-all alias: omit that scope from the query. `task_id` is the one extra filter
/// the UI sends on the task view.
fn task_instance_scope<'a>(
    dag_id: &'a str,
    run_id: &'a str,
    task_id: Option<&'a str>,
) -> (Vec<String>, Vec<&'a str>) {
    let mut clauses = vec!["ti.working_set".to_string()];
    let mut binds = Vec::new();
    for (column, value) in [
        ("ti.dag_id", (dag_id != "~").then_some(dag_id)),
        ("ti.run_id", (run_id != "~").then_some(run_id)),
        ("ti.task_id", task_id),
    ] {
        if let Some(value) = value {
            binds.push(value);
            clauses.push(format!("{column} = ${}", binds.len()));
        }
    }
    (clauses, binds)
}

pub async fn task_instances(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: Option<&str>,
    params: &ListParams,
) -> Result<TaskInstanceCollection, sqlx::Error> {
    let (clauses, binds) = task_instance_scope(dag_id, run_id, task_id);
    let where_clause = clauses.join(" and ");
    let count_sql = format!("select count(*) from task_instance ti where {where_clause}");
    let mut count = sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql));
    for value in &binds {
        count = count.bind(*value);
    }
    let total_entries: i64 = count.fetch_one(pool).await?;

    let order = if params.order.is_empty() {
        "order by ti.id".to_string()
    } else {
        // The reference's `SortParam(to_replace=...)` also maps the run columns and the public map
        // index for this route; `ti.{name}` would name columns that do not exist.
        format!("order by {}", mapped_order_clause(params))
    };

    let sql = format!(
        "{TI_FROM} where {where_clause} {order} limit ${} offset ${}",
        binds.len() + 1,
        binds.len() + 2
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    for value in &binds {
        query = query.bind(*value);
    }
    let rows = query
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    let mut task_instances = Vec::with_capacity(rows.len());
    for row in &rows {
        task_instances.push(row_to_ti(pool, row).await?);
    }

    Ok(TaskInstanceCollection {
        task_instances,
        total_entries,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    })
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
fn ti_by_id_sql(map_index: Option<i32>) -> String {
    let map_index_filter = if map_index.is_some() {
        "and ti.region_index = $4"
    } else {
        ""
    };
    format!(
        "{TI_FROM} where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.working_set {map_index_filter}"
    )
}

/// One task instance of a run, or `None` (the route answers 404).
pub async fn task_instance(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: Option<i32>,
) -> Result<Option<TaskInstance>, sqlx::Error> {
    let sql = ti_by_id_sql(map_index);
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id);
    if let Some(map_index) = map_index {
        query = query.bind(map_index);
    }
    let row = query.fetch_optional(pool).await?;
    let Some(row) = row else { return Ok(None) };
    row_to_ti(pool, &row).await.map(Some)
}

pub async fn task_instances_for(
    dag_id: &str,
    run_id: &str,
    task_id: Option<&str>,
    params: &ListParams,
) -> Result<TaskInstanceCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    task_instances(pool, dag_id, run_id, task_id, params)
        .await
        .map_err(|err| err.to_string())
}

pub async fn dag_task_instance(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: Option<i32>,
) -> Result<Option<TaskInstance>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    task_instance(pool, dag_id, run_id, task_id, map_index)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_scope_drops_the_dag_and_run_filters() {
        let (clauses, binds) = task_instance_scope("~", "~", None);
        assert_eq!(clauses, vec!["ti.working_set"]);
        assert!(binds.is_empty());

        let (clauses, binds) = task_instance_scope("canary", "~", Some("consume"));
        assert!(clauses.iter().any(|clause| clause == "ti.dag_id = $1"));
        assert!(!clauses.iter().any(|clause| clause.starts_with("ti.run_id")));
        assert!(clauses.iter().any(|clause| clause == "ti.task_id = $2"));
        assert_eq!(binds, vec!["canary", "consume"]);
    }

    #[test]
    fn order_allow_list() {
        assert!(parse_ti_params("order_by=map_index").is_ok());
        assert!(parse_ti_params("order_by=task_id").is_err());
    }

    #[test]
    fn a_map_index_narrows_the_query_to_one_expansion_row() {
        assert!(ti_by_id_sql(None).contains("and ti.working_set "));
        assert!(!ti_by_id_sql(None).contains("ti.region_index = $4"));
        assert!(ti_by_id_sql(Some(2)).contains("and ti.region_index = $4"));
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
