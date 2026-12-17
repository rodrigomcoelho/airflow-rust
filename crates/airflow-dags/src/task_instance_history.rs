//! `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries` and
//! `…/tries/{task_try_number}`.
//!
//! Source: `core_api/routes/public/task_instances.py:433-478` (all attempts, `order_by
//! try_number`) and `:962-997` (single try), `core_api/datamodels/task_instance_history.py:38-95`
//! (field order; `region_id`/`region_index` are omitted by `OmitsMissingRegion`).

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::dag_versions::DagVersion;

#[derive(Debug, Serialize)]
pub struct TaskInstanceHistory {
    pub id: String,
    pub task_id: String,
    pub dag_id: String,
    pub dag_run_id: String,
    pub map_index: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region_index: Option<i32>,
    pub loop_iteration: Option<crate::task_coordinates::LoopIteration>,
    #[serde(skip)]
    pub(crate) dag_version_id: Option<Uuid>,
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
    pub priority_weight: Option<i32>,
    pub operator: Option<String>,
    pub operator_name: Option<String>,
    pub queued_when: Option<String>,
    pub scheduled_when: Option<String>,
    pub pid: Option<i32>,
    pub executor: Option<String>,
    pub executor_config: String,
    pub dag_version: Option<DagVersion>,
    pub note: Option<String>,
    pub state_reason: Option<String>,
    pub retry_at: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TaskInstanceHistoryCollection {
    pub task_instances: Vec<TaskInstanceHistory>,
    pub total_entries: i64,
}

impl TaskInstanceHistoryCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TaskInstanceHistoryCollection always serialises")
    }
}

impl TaskInstanceHistory {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TaskInstanceHistory always serialises")
    }
}

const HISTORY_SELECT: &str = r#"
    select ti.id::text as id, ti.task_id, ti.dag_id, ti.run_id,
           (case when ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid
                 or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id)
                 then ti.region_index else -1 end) as map_index,
           ti.region_index as raw_region_index,
           ti.region_id::text as region_id,
           coalesce(ti.task_display_name, ti.task_id) as task_display_name,
           ti.start_date, ti.end_date, ti.duration, ti.state, ti.try_number, ti.max_tries,
           ti.hostname, ti.unixname, ti.pool, ti.pool_slots, ti.queue,
           ti.priority_weight, ti.operator, ti.custom_operator_name as operator_name,
           ti.queued_dttm, ti.scheduled_dttm, ti.pid, ti.executor, ti.executor_config,
           ti.dag_version_id::text as dag_version_id,
           coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
           (select n.content from task_instance_note n where n.ti_id = ti.id
            order by n.updated_at desc limit 1) as note,
           ti.retry_reason, ti.retry_at
    from task_instance ti
    join dag d on d.dag_id = ti.dag_id
"#;

async fn history_from_row(
    pool: &PgPool,
    row: &sqlx::postgres::PgRow,
) -> Result<TaskInstanceHistory, sqlx::Error> {
    let dag_version_id: Option<String> = row.try_get("dag_version_id")?;
    let raw_dag_version_id = dag_version_id
        .as_deref()
        .and_then(|id| Uuid::parse_str(id).ok());
    let dag_version = match dag_version_id {
        Some(id) => crate::task_instances::version_by_id(pool, &id).await?,
        None => None,
    };
    let executor_config: Option<Vec<u8>> = row.try_get("executor_config")?;
    let operator: Option<String> = row.try_get("operator")?;
    let custom_operator_name: Option<String> = row.try_get("operator_name")?;
    let region_id: String = row.try_get("region_id")?;
    let map_index: i32 = row.try_get("map_index")?;
    let raw_region_index: i32 = row.try_get("raw_region_index")?;
    let (region_id, region_index) = if region_id == "00000000-0000-0000-0000-000000000000" {
        (None, None)
    } else {
        (Some(region_id), Some(raw_region_index))
    };
    Ok(TaskInstanceHistory {
        id: row.try_get("id")?,
        task_id: row.try_get("task_id")?,
        dag_id: row.try_get("dag_id")?,
        dag_run_id: row.try_get("run_id")?,
        map_index,
        region_id,
        region_index,
        loop_iteration: None,
        dag_version_id: raw_dag_version_id,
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
        operator: operator.clone(),
        operator_name: crate::task_instances::operator_name(custom_operator_name, operator),
        queued_when: isoformat_z(row.try_get("queued_dttm")?),
        scheduled_when: isoformat_z(row.try_get("scheduled_dttm")?),
        pid: row.try_get("pid")?,
        executor: row.try_get("executor")?,
        executor_config: crate::task_instances::executor_config_str(executor_config.as_deref()),
        dag_version,
        note: row.try_get("note")?,
        state_reason: row.try_get("retry_reason")?,
        retry_at: isoformat_z(row.try_get("retry_at")?),
    })
}

async fn enrich(pool: &PgPool, items: &mut [TaskInstanceHistory]) -> Result<(), sqlx::Error> {
    let rows: Vec<crate::task_coordinates::LoopRow> = items
        .iter()
        .map(|item| {
            crate::task_coordinates::LoopRow::new(
                &item.dag_id,
                &item.dag_run_id,
                &item.task_id,
                item.dag_version_id,
                item.region_id.as_deref(),
                item.region_index,
            )
        })
        .collect();
    let iterations = crate::task_coordinates::resolve_loop_iterations(pool, &rows).await?;
    for (item, iteration) in items.iter_mut().zip(iterations) {
        item.loop_iteration = iteration;
    }
    Ok(())
}

/// One attempt by id, archived included (the try route reads all attempts).
pub(crate) async fn by_id(
    pool: &PgPool,
    id: &str,
) -> Result<Option<TaskInstanceHistory>, sqlx::Error> {
    let sql = format!("{HISTORY_SELECT} where ti.id = $1::uuid");
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(pool)
        .await?;
    match row {
        Some(row) => {
            let mut history = history_from_row(pool, &row).await?;
            enrich(pool, std::slice::from_mut(&mut history)).await?;
            Ok(Some(history))
        }
        None => Ok(None),
    }
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    crate::dag_list::isoformat_z(value)
}

/// All attempts of a task in a run (`include_all_attempts`), ordered by `try_number`. No region is
/// the sentinel one.
pub async fn tries(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    region_id: Option<Uuid>,
) -> Result<Vec<TaskInstanceHistory>, sqlx::Error> {
    let sql = format!(
        "{HISTORY_SELECT} where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 \
         and ti.region_index = $4 and ti.region_id = $5::uuid \
         order by ti.try_number"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(map_index)
        .bind(region_id.unwrap_or_default().to_string())
        .fetch_all(pool)
        .await?;
    let mut history = Vec::with_capacity(rows.len());
    for row in &rows {
        history.push(history_from_row(pool, row).await?);
    }
    enrich(pool, &mut history).await?;
    Ok(history)
}

pub async fn try_number(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i32,
    region_id: Option<Uuid>,
) -> Result<Option<TaskInstanceHistory>, sqlx::Error> {
    let sql = format!(
        "{HISTORY_SELECT} where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 \
         and ti.try_number = $4 and ti.region_index = $5 and ti.region_id = $6::uuid"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(try_number)
        .bind(map_index)
        .bind(region_id.unwrap_or_default().to_string())
        .fetch_optional(pool)
        .await?;
    let Some(row) = row else { return Ok(None) };
    let mut history = history_from_row(pool, &row).await?;
    enrich(pool, std::slice::from_mut(&mut history)).await?;
    Ok(Some(history))
}

pub async fn task_instance_tries(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    region_id: Option<Uuid>,
) -> Result<TaskInstanceHistoryCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let task_instances = tries(pool, dag_id, run_id, task_id, map_index, region_id)
        .await
        .map_err(|err| err.to_string())?;
    Ok(TaskInstanceHistoryCollection {
        total_entries: task_instances.len() as i64,
        task_instances,
    })
}

pub async fn task_instance_try(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    task_try_number: i32,
    map_index: i32,
    region_id: Option<Uuid>,
) -> Result<Option<TaskInstanceHistory>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    try_number(
        pool,
        dag_id,
        run_id,
        task_id,
        task_try_number,
        map_index,
        region_id,
    )
    .await
    .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_query_uses_the_public_map_index() {
        let normalized = |sql: &str| sql.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(normalized(HISTORY_SELECT).contains(&normalized(crate::hitl::PUBLIC_MAP_INDEX)));
        assert!(HISTORY_SELECT.contains("ti.region_index as raw_region_index"));
    }

    #[test]
    fn history_body_has_no_region_fields() {
        let body = TaskInstanceHistory {
            id: "id".into(),
            task_id: "t".into(),
            dag_id: "d".into(),
            dag_run_id: "r".into(),
            map_index: -1,
            region_id: None,
            region_index: None,
            loop_iteration: None,
            dag_version_id: None,
            start_date: None,
            end_date: None,
            duration: None,
            state: None,
            try_number: 1,
            max_tries: 0,
            task_display_name: "t".into(),
            dag_display_name: "d".into(),
            hostname: None,
            unixname: None,
            pool: "default_pool".into(),
            pool_slots: 1,
            queue: None,
            priority_weight: None,
            operator: None,
            operator_name: None,
            queued_when: None,
            scheduled_when: None,
            pid: None,
            executor: None,
            executor_config: "None".into(),
            dag_version: None,
            note: None,
            state_reason: None,
            retry_at: None,
        }
        .to_json();
        assert!(!body.contains("region_id"));
        assert!(body.contains(r#""executor_config":"None""#));
        assert!(body.starts_with(r#"{"id":"id","task_id":"t","dag_id":"d","dag_run_id":"r""#));
    }
}
