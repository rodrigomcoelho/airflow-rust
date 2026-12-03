//! `GET /api/v2/dags/{dag_id}/dagRuns` and `…/dagRuns/{dag_run_id}`.
//!
//! Sources: `core_api/datamodels/dag_run.py:163-186` (field order and aliases),
//! `core_api/routes/public/dag_run.py:540-565` (ordering allow-list, default `id`),
//! `models/dagrun.py:550-565` (`dag_versions`: distinct versions of the run's task instances,
//! sorted by id) and `models/dagrun.py:581-601` (`duration` = epoch difference).

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::dag_list::{ListError, ListParams, parse_params_allowing};
use crate::dag_versions::DagVersion;

const ORDER_FIELDS: [&str; 13] = [
    "dag_run_id",
    "id",
    "state",
    "dag_id",
    "run_id",
    "logical_date",
    "partition_date",
    "run_after",
    "start_date",
    "end_date",
    "updated_at",
    "conf",
    "duration",
];

#[derive(Debug, Serialize)]
pub struct DagRun {
    pub dag_run_id: String,
    pub dag_id: String,
    pub logical_date: Option<String>,
    pub queued_at: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub duration: Option<f64>,
    pub data_interval_start: Option<String>,
    pub data_interval_end: Option<String>,
    pub run_after: Option<String>,
    pub last_scheduling_decision: Option<String>,
    pub run_type: String,
    pub state: Option<String>,
    pub triggered_by: Option<String>,
    pub triggering_user_name: Option<String>,
    pub conf: Option<serde_json::Value>,
    pub note: Option<String>,
    pub dag_versions: Vec<DagVersion>,
    pub bundle_version: Option<String>,
    pub dag_display_name: String,
    pub partition_key: Option<String>,
    pub partition_date: Option<String>,
    pub team_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DagRunCollection {
    pub dag_runs: Vec<DagRun>,
    pub total_entries: i64,
    pub total_entries_limit: Option<i64>,
    pub next_cursor: Option<String>,
    pub previous_cursor: Option<String>,
}

impl DagRunCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagRunCollection always serialises")
    }
}

impl DagRun {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagRun always serialises")
    }
}

pub fn parse_run_params(query: &str) -> Result<ListParams, ListError> {
    parse_params_allowing(query, &ORDER_FIELDS)
}

/// The `to_replace` entries of the route's `SortParam`: `duration` is the model's expression, not
/// a column, and `dag_run_id` is the response alias of `run_id`.
fn order_clause(params: &ListParams) -> String {
    params
        .order
        .iter()
        .map(|(name, descending)| {
            let column = match name.as_str() {
                "dag_run_id" => "dr.run_id".to_string(),
                "duration" => "extract(epoch from dr.end_date - dr.start_date)".to_string(),
                other => format!("dr.{other}"),
            };
            format!("{column} {}", if *descending { "desc" } else { "asc" })
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The database stores the enum *name* (`REST_API`, `BACKFILL_JOB`); the API answers the value
/// (`rest_api`, `backfill`) — `utils/types.py:25-33,55-65`.
fn enum_value(raw: &str) -> String {
    match raw {
        "BACKFILL_JOB" => "backfill".to_string(),
        other => other.to_lowercase(),
    }
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    crate::dag_list::isoformat_z(value)
}

async fn versions_for(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Vec<DagVersion>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select distinct v.id::text as id, v.version_number, v.dag_id, v.bundle_name, v.bundle_version,
               v.created_at, coalesce(d.dag_display_name, d.dag_id) as dag_display_name
        from task_instance ti
        join dag_version v on v.id = ti.dag_version_id
        join dag d on d.dag_id = v.dag_id
        where ti.dag_id = $1 and ti.run_id = $2
        order by 1
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_all(pool)
    .await?;

    let mut versions = Vec::with_capacity(rows.len());
    for row in &rows {
        versions.push(DagVersion {
            id: row.try_get("id")?,
            version_number: row.try_get("version_number")?,
            dag_id: row.try_get("dag_id")?,
            bundle_name: row.try_get("bundle_name")?,
            bundle_version: row.try_get("bundle_version")?,
            created_at: isoformat_z(row.try_get("created_at")?),
            dag_display_name: row.try_get("dag_display_name")?,
            bundle_url: None,
        });
    }
    Ok(versions)
}

fn run_from_row(row: &sqlx::postgres::PgRow) -> Result<DagRun, sqlx::Error> {
    let start: Option<DateTime<Utc>> = row.try_get("start_date")?;
    let end: Option<DateTime<Utc>> = row.try_get("end_date")?;
    let duration = match (start, end) {
        (Some(start), Some(end)) => Some(
            (end - start)
                .num_microseconds()
                .map(|us| us as f64 / 1_000_000.0)
                .unwrap_or(0.0),
        ),
        _ => None,
    };
    Ok(DagRun {
        dag_run_id: row.try_get("run_id")?,
        dag_id: row.try_get("dag_id")?,
        logical_date: isoformat_z(row.try_get("logical_date")?),
        queued_at: isoformat_z(row.try_get("queued_at")?),
        start_date: isoformat_z(start),
        end_date: isoformat_z(end),
        duration,
        data_interval_start: isoformat_z(row.try_get("data_interval_start")?),
        data_interval_end: isoformat_z(row.try_get("data_interval_end")?),
        run_after: isoformat_z(row.try_get("run_after")?),
        last_scheduling_decision: isoformat_z(row.try_get("last_scheduling_decision")?),
        run_type: enum_value(&row.try_get::<String, _>("run_type")?),
        state: row
            .try_get::<Option<String>, _>("state")?
            .map(|state| enum_value(&state)),
        triggered_by: row
            .try_get::<Option<String>, _>("triggered_by")?
            .map(|value| enum_value(&value)),
        triggering_user_name: row.try_get("triggering_user_name")?,
        conf: row.try_get("conf")?,
        note: row.try_get("note")?,
        dag_versions: Vec::new(),
        bundle_version: row.try_get("bundle_version")?,
        dag_display_name: row.try_get("dag_display_name")?,
        partition_key: row.try_get("partition_key")?,
        partition_date: isoformat_z(row.try_get("partition_date")?),
        team_name: None,
    })
}

/// `~` is the match-all alias: omit the dag filter.
fn dag_filter(dag_id: &str) -> Option<&str> {
    (dag_id != "~").then_some(dag_id)
}

pub async fn runs(
    pool: &PgPool,
    dag_id: &str,
    params: &ListParams,
) -> Result<DagRunCollection, sqlx::Error> {
    let filter = dag_filter(dag_id);
    let count_sql = if filter.is_some() {
        "select count(*) from dag_run where dag_id = $1"
    } else {
        "select count(*) from dag_run"
    };
    let mut count = sqlx::query_scalar(count_sql);
    if let Some(dag_id) = filter {
        count = count.bind(dag_id);
    }
    let total_entries: i64 = count.fetch_one(pool).await?;

    let order = if params.order.is_empty() {
        "order by dr.id".to_string()
    } else {
        format!("order by {}", order_clause(params))
    };

    let where_clause = if filter.is_some() {
        "where dr.dag_id = $1"
    } else {
        ""
    };
    let limit_at = usize::from(filter.is_some()) + 1;
    let offset_at = limit_at + 1;
    let sql = format!(
        r#"
        select dr.run_id, dr.dag_id, dr.logical_date, dr.queued_at, dr.start_date, dr.end_date,
               dr.data_interval_start, dr.data_interval_end, dr.run_after,
               dr.last_scheduling_decision, dr.run_type, dr.state, dr.triggered_by,
               dr.triggering_user_name, dr.conf, n.content as note, dr.bundle_version,
               dr.partition_key, dr.partition_date,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name
        from dag_run dr
        join dag d on d.dag_id = dr.dag_id
        left join dag_run_note n on n.dag_run_id = dr.id
        {where_clause}
        {order}
        limit ${limit_at} offset ${offset_at}
        "#
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    if let Some(dag_id) = filter {
        query = query.bind(dag_id);
    }
    let rows = query
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    // shortcut: one extra query per run for its versions; fold into a single query if a page
    // with many runs makes it visible in the resource baseline.
    let mut dag_runs = Vec::with_capacity(rows.len());
    for row in &rows {
        let mut run = run_from_row(row)?;
        run.dag_versions = versions_for(pool, &run.dag_id, &run.dag_run_id).await?;
        dag_runs.push(run);
    }

    Ok(DagRunCollection {
        dag_runs,
        total_entries,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    })
}

pub async fn run(pool: &PgPool, dag_id: &str, run_id: &str) -> Result<Option<DagRun>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select dr.run_id, dr.dag_id, dr.logical_date, dr.queued_at, dr.start_date, dr.end_date,
               dr.data_interval_start, dr.data_interval_end, dr.run_after,
               dr.last_scheduling_decision, dr.run_type, dr.state, dr.triggered_by,
               dr.triggering_user_name, dr.conf, n.content as note, dr.bundle_version,
               dr.partition_key, dr.partition_date,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name
        from dag_run dr
        join dag d on d.dag_id = dr.dag_id
        left join dag_run_note n on n.dag_run_id = dr.id
        where dr.dag_id = $1 and dr.run_id = $2
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await?;

    let Some(row) = row else { return Ok(None) };
    let mut dag_run = run_from_row(&row)?;
    dag_run.dag_versions = versions_for(pool, dag_id, run_id).await?;
    Ok(Some(dag_run))
}

pub async fn dag_runs(dag_id: &str, params: &ListParams) -> Result<DagRunCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    runs(pool, dag_id, params)
        .await
        .map_err(|err| err.to_string())
}

pub async fn dag_run(dag_id: &str, run_id: &str) -> Result<Option<DagRun>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    run(pool, dag_id, run_id)
        .await
        .map_err(|err| err.to_string())
}

/// One line of the experimental `…/dagRuns/{dag_run_id}/wait` NDJSON stream
/// (`services/public/dag_run.py:311-361`): the run state, and the Dag results once it finishes.
pub struct WaitLine {
    pub finished: bool,
    pub text: String,
}

/// `_serialize_response` + `_serialize_xcoms` (`services/public/dag_run.py:315-360`). The result
/// query reads the current attempt (`working_set`, the ORM's default row filter) of every task,
/// keeps the author's Dag results (`dag_result`) unless the caller names tasks, and groups mapped
/// rows into a list.
///
/// shortcut: `validate_result_selection`'s loop guard needs the serialized task-group tree, which
/// this stack does not model; a loop task's result is returned instead of the reference's 409.
async fn wait_results(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    result_task_ids: Option<&[String]>,
) -> Result<serde_json::Map<String, serde_json::Value>, sqlx::Error> {
    let base = r#"
        select ti.task_id, ti.region_id::text as region_id, ti.region_index as map_index, x.value
        from xcom_v2 x
        join task_instance ti on ti.id = x.task_instance_id
        where ti.dag_id = $1 and ti.run_id = $2 and ti.working_set
          and x.key = 'return_value'
    "#;
    let rows = match result_task_ids {
        Some(ids) => {
            sqlx::query(sqlx::AssertSqlSafe(format!("{base} and ti.task_id = any($3) order by ti.task_id, ti.region_index")))
                .bind(dag_id)
                .bind(run_id)
                .bind(ids)
                .fetch_all(pool)
                .await?
        }
        None => {
            sqlx::query(sqlx::AssertSqlSafe(format!("{base} and x.dag_result is true order by ti.task_id, ti.region_index")))
                .bind(dag_id)
                .bind(run_id)
                .fetch_all(pool)
                .await?
        }
    };

    let mut results = serde_json::Map::new();
    let mut index = 0;
    while index < rows.len() {
        let task_id: String = rows[index].try_get("task_id")?;
        let start = index;
        while index < rows.len() && rows[index].try_get::<String, _>("task_id")? == task_id {
            index += 1;
        }
        let group = &rows[start..index];
        let map_indexes = group
            .iter()
            .map(|row| row.try_get::<i32, _>("map_index"))
            .collect::<Result<Vec<_>, _>>()?;
        let regions = group
            .iter()
            .map(|row| row.try_get::<Option<String>, _>("region_id"))
            .collect::<Result<Vec<_>, _>>()?;
        let distinct_regions: std::collections::HashSet<_> = regions.iter().collect();
        if distinct_regions.len() > 1 || (group.len() > 1 && map_indexes.iter().any(|value| *value < 0)) {
            // The reference raises `Ambiguous current producers` (a 500); flat map indices cannot
            // produce it here, so the task is left out rather than failing the whole stream.
            continue;
        }
        let value = if group.len() == 1 && map_indexes[0] < 0 {
            rows[start].try_get("value")?
        } else {
            serde_json::Value::Array(
                group
                    .iter()
                    .map(|row| row.try_get("value"))
                    .collect::<Result<Vec<_>, _>>()?,
            )
        };
        results.insert(task_id, value);
    }
    Ok(results)
}

async fn wait_line_at(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    result_task_ids: Option<&[String]>,
) -> Result<Option<WaitLine>, sqlx::Error> {
    let state: Option<String> =
        sqlx::query_scalar("select state from dag_run where dag_id = $1 and run_id = $2")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(pool)
            .await?;
    let Some(state) = state else { return Ok(None) };
    // `State.finished_dr_states` (`utils/state.py:148`).
    let finished = matches!(state.as_str(), "success" | "failed");
    let mut response = serde_json::Map::new();
    response.insert("state".to_string(), serde_json::Value::String(state));
    if finished && result_task_ids.is_none_or(|ids| !ids.is_empty()) {
        let found = wait_results(pool, dag_id, run_id, result_task_ids).await?;
        if !found.is_empty() {
            response.insert("results".to_string(), serde_json::Value::Object(found));
        }
    }
    Ok(Some(WaitLine {
        finished,
        text: airflow_daghash::python_json(&serde_json::Value::Object(response)),
    }))
}

/// `GET …/dagRuns/{dag_run_id}/wait`: one poll. `Ok(None)` when the run does not exist.
pub async fn wait_line(
    dag_id: &str,
    run_id: &str,
    result_task_ids: Option<&[String]>,
) -> Result<Option<WaitLine>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    wait_line_at(pool, dag_id, run_id, result_task_ids)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_runs_drop_the_dag_filter() {
        assert_eq!(dag_filter("canary"), Some("canary"));
        assert_eq!(dag_filter("~"), None);
    }

    #[test]
    fn order_allow_list_and_alias() {
        assert!(parse_run_params("order_by=dag_run_id").is_ok());
        assert!(parse_run_params("order_by=duration").is_ok());
        assert!(parse_run_params("order_by=nope").is_err());
    }

    #[test]
    fn duration_orders_by_the_model_expression() {
        let params = parse_run_params("order_by=duration").expect("allowed");
        assert_eq!(
            order_clause(&params),
            "extract(epoch from dr.end_date - dr.start_date) asc"
        );
        let params = parse_run_params("order_by=-dag_run_id").expect("allowed");
        assert_eq!(order_clause(&params), "dr.run_id desc");
    }

    #[test]
    fn empty_envelope_shape() {
        let body = DagRunCollection {
            dag_runs: Vec::new(),
            total_entries: 0,
            total_entries_limit: None,
            next_cursor: None,
            previous_cursor: None,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"dag_runs":[],"total_entries":0,"total_entries_limit":null,"next_cursor":null,"previous_cursor":null}"#
        );
    }
}

#[derive(Debug)]
pub enum DeleteRunError {
    NotFound,
    NotMutable(String),
    Database(sqlx::Error),
}

impl From<sqlx::Error> for DeleteRunError {
    fn from(err: sqlx::Error) -> Self {
        DeleteRunError::Database(err)
    }
}

/// `delete_dag_run` (`routes/public/dag_run.py:174-193`): a run in `queued`/`success`/`failed`
/// may be deleted; the `task_instance` FK cascades the run's instances.
pub async fn delete_run(dag_id: &str, run_id: &str) -> Result<(), DeleteRunError> {
    let pool = airflow_db::pool().await.ok_or(DeleteRunError::NotFound)?;
    let state: Option<String> =
        sqlx::query_scalar("select state from dag_run where dag_id = $1 and run_id = $2")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(pool)
            .await?;
    let Some(state) = state else {
        return Err(DeleteRunError::NotFound);
    };
    if !matches!(state.as_str(), "queued" | "success" | "failed") {
        return Err(DeleteRunError::NotMutable(state));
    }
    sqlx::query("delete from dag_run where dag_id = $1 and run_id = $2")
        .bind(dag_id)
        .bind(run_id)
        .execute(pool)
        .await?;
    Ok(())
}
