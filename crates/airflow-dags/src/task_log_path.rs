//! The relative path of one try's log file: `render_task_log_filename`
//! (`utils/log/task_log_address.py`) with its regional address.
//!
//! Shared by the log reader (the API server) and every writer that has to know where a try's log
//! lives before reading it back: the triggerer writes `<path>.trigger.<job_id>.log` and the API
//! server appends the same suffix to fetch it.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

/// Whether the template uses only the fields this renderer understands.
pub fn supported(template: &str) -> bool {
    crate::log_template::supported(template)
}

/// The pinned filename template of a run: its `LogTemplate` row, else the first one.
pub async fn template(pool: &PgPool, id: Option<i32>) -> Result<Option<String>, sqlx::Error> {
    let sql = match id {
        Some(_) => "select filename from log_template where id = $1",
        None => "select filename from log_template order by id limit 1",
    };
    let mut query = sqlx::query_scalar::<_, String>(sql);
    if let Some(id) = id {
        query = query.bind(id);
    }
    query.fetch_optional(pool).await
}

/// The stored task instance row and run fields a log filename template can read.
pub struct TaskLogAddress<'a> {
    pub dag_id: &'a str,
    pub run_id: &'a str,
    pub task_id: &'a str,
    pub try_number: i32,
    /// The task instance row, loaded for a Jinja template.
    pub ti_id: Option<&'a str>,
    pub logical_date: Option<DateTime<Utc>>,
    pub run_after: Option<DateTime<Utc>>,
    pub data_interval_start: Option<DateTime<Utc>>,
    pub data_interval_end: Option<DateTime<Utc>>,
    /// `ti.dag_version_id or run.created_dag_version_id`: the Dag that classifies regions.
    pub version: Option<Uuid>,
    pub region_id: Uuid,
    pub region_index: i32,
}

/// `render_task_log_filename(ti, try_number, context=...)` for one try.
pub async fn render(
    pool: &PgPool,
    template: &str,
    address: &TaskLogAddress<'_>,
) -> Result<String, String> {
    let (position, map_index) = crate::task_coordinates::log_address(
        pool,
        address.dag_id,
        address.run_id,
        address.task_id,
        address.version,
        address.region_id,
        address.region_index,
    )
    .await?;
    // `ti` is the stored row; only a Jinja template reads it.
    let ti = match address.ti_id {
        Some(ti_id) if template.contains("{{") => sqlx::query_scalar::<_, Value>(
            "select row_to_json(ti) from task_instance ti where id = $1::uuid",
        )
        .bind(ti_id)
        .fetch_one(pool)
        .await
        .map_err(|err| err.to_string())?,
        _ => Value::Null,
    };
    let iso = |when: Option<DateTime<Utc>>| {
        when.map(crate::dags_write::python_isoformat)
            .unwrap_or_default()
    };
    crate::log_template::render(
        template,
        &crate::log_template::Context {
            ti: &ti,
            dag_id: address.dag_id,
            task_id: address.task_id,
            run_id: address.run_id,
            try_number: address.try_number,
            map_index,
            logical_date: iso(address.logical_date.or(address.run_after)),
            data_interval_start: iso(address.data_interval_start),
            data_interval_end: iso(address.data_interval_end),
            log_position: &position,
        },
    )
}
