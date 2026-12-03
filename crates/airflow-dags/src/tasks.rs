//! `GET /api/v2/dags/{dag_id}/tasks` and `…/tasks/{task_id}`.
//!
//! Source: `core_api/routes/public/tasks.py` (prefix, `order_by` default `task_id`) and the
//! `TaskResponse` datamodel. Values come from the serialized Dag
//! (`serialized_dag.data->'dag'->'tasks'[*]->'__var'`), which stores a base field only when it
//! differs from `BaseOperator`'s default — so the defaults are spelled out here and the serialized
//! keys override them.

use serde::Serialize;
use serde_json::{Map, Value, json};
use sqlx::PgPool;

use crate::dag_details::epoch_to_iso;

/// `BaseOperator` defaults as the API reports them for a task that overrides nothing.
const DEFAULT_OWNER: &str = "airflow";
const DEFAULT_TRIGGER_RULE: &str = "all_success";
const DEFAULT_QUEUE: &str = "default";
const DEFAULT_POOL: &str = "default_pool";
const DEFAULT_WEIGHT_RULE: &str = "downstream";
const DEFAULT_UI_FGCOLOR: &str = "#000";

#[derive(Debug, Serialize)]
pub struct TaskCollection {
    pub tasks: Vec<Value>,
    pub total_entries: i64,
}

impl TaskCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TaskCollection always serialises")
    }
}

/// `timedelta` → the `TimeDelta` envelope the serializer uses.
fn timedelta(seconds: f64) -> Value {
    let total = seconds.max(0.0) as u64;
    json!({
        "__type": "TimeDelta",
        "days": total / 86_400,
        "seconds": total % 86_400,
        "microseconds": 0,
    })
}

fn base_string(serialized: &Value, key: &str, default: &str) -> Value {
    serialized
        .get(key)
        .cloned()
        .unwrap_or_else(|| json!(default))
}

fn task_json(serialized: &Value, dag_start_date: Option<&Value>) -> Value {
    let get = |key: &str| serialized.get(key);

    let start_date = get("start_date")
        .and_then(epoch_to_iso)
        .or_else(|| dag_start_date.and_then(epoch_to_iso))
        .map_or(Value::Null, Value::String);

    let retry_delay = get("retry_delay")
        .and_then(Value::as_f64)
        .map_or_else(|| timedelta(300.0), timedelta);

    let task_type = get("task_type").and_then(Value::as_str).unwrap_or("");

    let mut task = Map::new();
    task.insert(
        "task_id".into(),
        get("task_id").cloned().unwrap_or(Value::Null),
    );
    task.insert(
        "task_display_name".into(),
        get("task_display_name")
            .cloned()
            .unwrap_or_else(|| get("task_id").cloned().unwrap_or(Value::Null)),
    );
    task.insert(
        "owner".into(),
        base_string(serialized, "owner", DEFAULT_OWNER),
    );
    task.insert("start_date".into(), start_date);
    task.insert("end_date".into(), Value::Null);
    task.insert(
        "trigger_rule".into(),
        base_string(serialized, "trigger_rule", DEFAULT_TRIGGER_RULE),
    );
    task.insert(
        "depends_on_past".into(),
        get("depends_on_past").cloned().unwrap_or(json!(false)),
    );
    task.insert(
        "wait_for_downstream".into(),
        get("wait_for_downstream").cloned().unwrap_or(json!(false)),
    );
    // Python renders these as floats even when the serialized value is an integer (`2.0`).
    task.insert(
        "retries".into(),
        json!(get("retries").and_then(Value::as_f64).unwrap_or(0.0)),
    );
    task.insert(
        "queue".into(),
        base_string(serialized, "queue", DEFAULT_QUEUE),
    );
    task.insert("pool".into(), base_string(serialized, "pool", DEFAULT_POOL));
    task.insert(
        "pool_slots".into(),
        json!(get("pool_slots").and_then(Value::as_f64).unwrap_or(1.0)),
    );
    task.insert("execution_timeout".into(), Value::Null);
    task.insert("retry_delay".into(), retry_delay);
    task.insert(
        "retry_exponential_backoff".into(),
        json!(
            get("retry_exponential_backoff")
                .and_then(Value::as_f64)
                .unwrap_or(0.0)
        ),
    );
    task.insert(
        "priority_weight".into(),
        json!(
            get("priority_weight")
                .and_then(Value::as_f64)
                .unwrap_or(1.0)
        ),
    );
    task.insert(
        "weight_rule".into(),
        base_string(serialized, "weight_rule", DEFAULT_WEIGHT_RULE),
    );
    task.insert(
        "ui_color".into(),
        get("ui_color").cloned().unwrap_or(Value::Null),
    );
    task.insert(
        "ui_fgcolor".into(),
        base_string(serialized, "ui_fgcolor", DEFAULT_UI_FGCOLOR),
    );
    task.insert(
        "template_fields".into(),
        get("template_fields").cloned().unwrap_or_else(|| json!([])),
    );
    task.insert(
        "downstream_task_ids".into(),
        get("downstream_task_ids")
            .cloned()
            .unwrap_or_else(|| json!([])),
    );
    task.insert(
        "doc_md".into(),
        get("doc_md").cloned().unwrap_or(Value::Null),
    );
    task.insert("operator_name".into(), json!(task_type));
    task.insert(
        "params".into(),
        crate::dag_details::params_to_json(get("params")),
    );
    task.insert(
        "class_ref".into(),
        json!({
            "module_path": get("_task_module").and_then(Value::as_str).unwrap_or(""),
            "class_name": task_type,
        }),
    );
    task.insert("is_mapped".into(), json!(false));
    task.insert("extra_links".into(), json!([]));
    Value::Object(task)
}

async fn serialized_dag(pool: &PgPool, dag_id: &str) -> Result<Option<Value>, sqlx::Error> {
    sqlx::query_scalar("select data->'dag' from serialized_dag where dag_id = $1")
        .bind(dag_id)
        .fetch_optional(pool)
        .await
}

fn tasks_of(dag: &Value) -> Vec<Value> {
    let start_date = dag.get("start_date").cloned();
    let mut tasks: Vec<Value> = dag
        .get("tasks")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("__var"))
                .map(|serialized| task_json(serialized, start_date.as_ref()))
                .collect()
        })
        .unwrap_or_default();
    tasks.sort_by(|a, b| {
        a.get("task_id")
            .and_then(Value::as_str)
            .cmp(&b.get("task_id").and_then(Value::as_str))
    });
    tasks
}

pub async fn tasks(pool: &PgPool, dag_id: &str) -> Result<TaskCollection, sqlx::Error> {
    let dag = serialized_dag(pool, dag_id).await?.unwrap_or(Value::Null);
    let tasks = tasks_of(&dag);
    Ok(TaskCollection {
        total_entries: tasks.len() as i64,
        tasks,
    })
}

pub async fn task(
    pool: &PgPool,
    dag_id: &str,
    task_id: &str,
) -> Result<Option<Value>, sqlx::Error> {
    let dag = serialized_dag(pool, dag_id).await?.unwrap_or(Value::Null);
    Ok(tasks_of(&dag)
        .into_iter()
        .find(|task| task.get("task_id").and_then(Value::as_str) == Some(task_id)))
}

pub async fn dag_tasks(dag_id: &str) -> Result<TaskCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    tasks(pool, dag_id).await.map_err(|err| err.to_string())
}

pub async fn dag_task(dag_id: &str, task_id: &str) -> Result<Option<Value>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    task(pool, dag_id, task_id)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timedeltas_use_the_serializer_envelope() {
        assert_eq!(
            timedelta(300.0).to_string(),
            r#"{"__type":"TimeDelta","days":0,"seconds":300,"microseconds":0}"#
        );
        assert_eq!(
            timedelta(90000.0).to_string(),
            r#"{"__type":"TimeDelta","days":1,"seconds":3600,"microseconds":0}"#
        );
    }

    #[test]
    fn defaults_and_overrides() {
        let serialized = json!({
            "task_id": "flaky", "task_type": "PythonOperator",
            "_task_module": "airflow.providers.standard.operators.python",
            "retries": 2, "retry_delay": 1.0, "ui_color": "#fff",
            "template_fields": ["op_args"], "downstream_task_ids": ["x"]
        });
        let task = task_json(&serialized, Some(&json!(1767225600.0)));
        assert_eq!(task["task_display_name"], json!("flaky"));
        assert_eq!(task["owner"], json!("airflow"));
        assert_eq!(task["retries"].to_string(), "2.0");
        assert_eq!(task["retry_delay"]["seconds"], json!(1));
        assert_eq!(task["start_date"], json!("2026-01-01T00:00:00Z"));
        assert_eq!(
            task["class_ref"]["module_path"],
            json!("airflow.providers.standard.operators.python")
        );
        assert_eq!(task["class_ref"]["class_name"], json!("PythonOperator"));
        assert_eq!(task["pool"], json!("default_pool"));
    }
}
