//! `GET /api/v2/dags/{dag_id}/tasks` and `…/tasks/{task_id}`.
//!
//! Source: `core_api/routes/public/tasks.py` (prefix, `order_by` default `task_id`) and the
//! `TaskResponse` datamodel. Values come from the serialized Dag
//! (`serialized_dag.data->'dag'->'tasks'[*]->'__var'`), which stores a base field only when it
//! differs from `BaseOperator`'s default — so the defaults are spelled out here, then
//! `client_defaults.tasks` and the serialized keys override them.

use serde::Serialize;
use serde_json::{Map, Value, json};
use sqlx::PgPool;

use crate::dag_details::{epoch_to_iso, latest_serialized_dag};
use crate::dag_version_diff::partial_task_field;

/// `BaseOperator` defaults as the API reports them for a task that overrides nothing.
const DEFAULT_OWNER: &str = "airflow";
const DEFAULT_TRIGGER_RULE: &str = "all_success";
const DEFAULT_QUEUE: &str = "default";
const DEFAULT_POOL: &str = "default_pool";
const DEFAULT_WEIGHT_RULE: &str = "downstream";
const DEFAULT_UI_COLOR: &str = "#fff";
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

/// `populate_operator`: a stored boolean is the legacy `True -> 2.0` / `False -> 0` encoding.
fn retry_exponential_backoff(value: Option<&Value>) -> f64 {
    match value {
        Some(Value::Bool(true)) => 2.0,
        Some(Value::Bool(false)) => 0.0,
        Some(value) => value.as_f64().unwrap_or(0.0),
        None => 0.0,
    }
}

fn base_string(serialized: &Value, key: &str, default: &str) -> Value {
    serialized
        .get(key)
        .cloned()
        .unwrap_or_else(|| json!(default))
}

/// Encoded partial/default values (`{"__type": …, "__var": …}`) carry the value in `__var`.
fn unwrap_encoded(value: &Value) -> Value {
    value.get("__var").cloned().unwrap_or_else(|| value.clone())
}

/// `_upgrade_encoded_operator`: legacy field names map onto the v3 names, legacy wins.
fn rename_legacy_fields(fields: &mut Map<String, Value>) {
    for (old, new) in [
        ("task_display_name", "_task_display_name"),
        ("_downstream_task_ids", "downstream_task_ids"),
        ("_task_type", "task_type"),
        ("_outlets", "outlets"),
        ("_inlets", "inlets"),
    ] {
        if let Some(value) = fields.remove(old) {
            fields.insert(new.to_string(), value);
        }
    }
}

/// `OperatorSerialization._apply_defaults_to_encoded_op` and the mapped `partial_kwargs` fold.
///
/// Explicit task fields win over `client_defaults.tasks`; for a mapped task the stored partial
/// kwargs win and missing keys fall back to `client_defaults.tasks` before the outer payload.
pub(crate) fn effective_task(serialized: &Value, client_defaults: Option<&Value>) -> Value {
    let defaults = client_defaults
        .and_then(|defaults| defaults.get("tasks"))
        .and_then(Value::as_object);
    let mut merged = serialized.clone();
    let Some(fields) = merged.as_object_mut() else {
        return merged;
    };
    if let Some(defaults) = defaults {
        for (key, value) in defaults {
            fields
                .entry(key.clone())
                .or_insert_with(|| unwrap_encoded(value));
        }
    }
    rename_legacy_fields(fields);
    let is_mapped = fields
        .get("_is_mapped")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !is_mapped {
        return merged;
    }

    let mut partial = fields
        .get("partial_kwargs")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(defaults) = defaults {
        for (key, value) in defaults {
            partial
                .entry(key.clone())
                .or_insert_with(|| unwrap_encoded(value));
        }
    }
    let outer: Vec<(String, Value)> = fields
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    for (key, value) in outer {
        if partial_task_field(&key) {
            partial.entry(key).or_insert_with(|| unwrap_encoded(&value));
        }
    }
    let lifted: Vec<(String, Value)> = partial
        .iter()
        .filter(|(key, _)| key.as_str() == "task_display_name" || partial_task_field(key))
        .map(|(key, value)| (key.clone(), unwrap_encoded(value)))
        .collect();
    for (key, value) in lifted {
        fields.insert(key, value);
    }
    merged
}

fn task_json(
    serialized: &Value,
    dag_start_date: Option<&Value>,
    dag_end_date: Option<&Value>,
) -> Value {
    let is_mapped = serialized
        .get("_is_mapped")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let get = |key: &str| serialized.get(key);

    let start_date = get("start_date")
        .and_then(epoch_to_iso)
        .or_else(|| dag_start_date.and_then(epoch_to_iso))
        .map_or(Value::Null, Value::String);
    let end_date = get("end_date")
        .and_then(epoch_to_iso)
        .or_else(|| dag_end_date.and_then(epoch_to_iso))
        .map_or(Value::Null, Value::String);

    let retry_delay = get("retry_delay")
        .and_then(Value::as_f64)
        .map_or_else(|| timedelta(300.0), timedelta);
    let execution_timeout = get("execution_timeout")
        .and_then(Value::as_f64)
        .map_or(Value::Null, timedelta);

    let task_type = get("task_type").and_then(Value::as_str).unwrap_or("");
    let task_id = get("task_id").cloned().unwrap_or(Value::Null);
    let display_key = if is_mapped {
        "task_display_name"
    } else {
        "_task_display_name"
    };
    let task_display_name = get(display_key)
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .map_or_else(|| task_id.clone(), |name| json!(name));

    let mut task = Map::new();
    task.insert("task_id".into(), task_id);
    task.insert("task_display_name".into(), task_display_name);
    task.insert(
        "owner".into(),
        base_string(serialized, "owner", DEFAULT_OWNER),
    );
    task.insert("start_date".into(), start_date);
    task.insert("end_date".into(), end_date);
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
    task.insert("execution_timeout".into(), execution_timeout);
    task.insert("retry_delay".into(), retry_delay);
    task.insert(
        "retry_exponential_backoff".into(),
        json!(retry_exponential_backoff(get("retry_exponential_backoff"))),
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
        base_string(serialized, "ui_color", DEFAULT_UI_COLOR),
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
    // Stored only when it differs from the class name, e.g. `@task`.
    task.insert(
        "operator_name".into(),
        base_string(serialized, "_operator_name", task_type),
    );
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
    task.insert("is_mapped".into(), json!(is_mapped));
    task.insert("extra_links".into(), json!([]));
    Value::Object(task)
}

fn tasks_of(dag: &Value, client_defaults: Option<&Value>) -> Vec<Value> {
    let start_date = dag.get("start_date").cloned();
    let end_date = dag.get("end_date").cloned();
    let mut tasks: Vec<Value> = dag
        .get("tasks")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("__var"))
                .map(|serialized| {
                    let effective = effective_task(serialized, client_defaults);
                    task_json(&effective, start_date.as_ref(), end_date.as_ref())
                })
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
    let data = latest_serialized_dag(pool, dag_id)
        .await?
        .unwrap_or(Value::Null);
    let dag = data.get("dag").cloned().unwrap_or(Value::Null);
    let tasks = tasks_of(&dag, data.get("client_defaults"));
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
    let data = latest_serialized_dag(pool, dag_id)
        .await?
        .unwrap_or(Value::Null);
    let dag = data.get("dag").cloned().unwrap_or(Value::Null);
    Ok(tasks_of(&dag, data.get("client_defaults"))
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

    fn render(serialized: &Value, client_defaults: Option<&Value>) -> Value {
        task_json(&effective_task(serialized, client_defaults), None, None)
    }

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
        let task = task_json(
            &serialized,
            Some(&json!(1767225600.0)),
            Some(&json!(1767312000.0)),
        );
        assert_eq!(task["task_display_name"], json!("flaky"));
        assert_eq!(task["owner"], json!("airflow"));
        assert_eq!(task["retries"].to_string(), "2.0");
        assert_eq!(task["retry_delay"]["seconds"], json!(1));
        assert_eq!(task["start_date"], json!("2026-01-01T00:00:00Z"));
        assert_eq!(task["end_date"], json!("2026-01-02T00:00:00Z"));
        assert_eq!(task["execution_timeout"], Value::Null);
        assert_eq!(
            task["class_ref"]["module_path"],
            json!("airflow.providers.standard.operators.python")
        );
        assert_eq!(task["class_ref"]["class_name"], json!("PythonOperator"));
        assert_eq!(task["pool"], json!("default_pool"));
        assert_eq!(task["operator_name"], json!("PythonOperator"));
        assert_eq!(task["is_mapped"], json!(false));
    }

    #[test]
    fn a_custom_display_name_is_reported() {
        let v3 = json!({
            "task_id": "plain", "task_type": "EmptyOperator",
            "_task_display_name": "Pretty"
        });
        assert_eq!(render(&v3, None)["task_display_name"], json!("Pretty"));

        let legacy = json!({
            "task_id": "legacy", "task_type": "EmptyOperator",
            "task_display_name": "Old name"
        });
        assert_eq!(
            render(&legacy, None)["task_display_name"],
            json!("Old name")
        );

        let both = json!({
            "task_id": "both", "task_type": "EmptyOperator",
            "_task_display_name": "New name", "task_display_name": "Old name"
        });
        assert_eq!(render(&both, None)["task_display_name"], json!("Old name"));

        let defaults = json!({"tasks": {"task_display_name": "SDK name"}});
        let bare = json!({"task_id": "bare", "task_type": "EmptyOperator"});
        assert_eq!(
            render(&bare, Some(&defaults))["task_display_name"],
            json!("SDK name")
        );

        for (name, expected) in [(json!(""), json!("blank")), (Value::Null, json!("blank"))] {
            let empty = json!({
                "task_id": "blank", "task_type": "EmptyOperator",
                "_task_display_name": name
            });
            assert_eq!(render(&empty, None)["task_display_name"], expected);
        }
    }

    #[test]
    fn client_defaults_apply_below_explicit_task_fields() {
        let serialized = json!({
            "task_id": "plain", "task_type": "PythonOperator",
            "_task_module": "airflow.providers.standard.operators.python",
            "owner": "mine", "retries": 4, "retry_delay": 30.0
        });
        let defaults = json!({"tasks": {
            "owner": "sdk-owner", "queue": "sdk-queue", "pool": "sdk-pool",
            "trigger_rule": "all_done", "depends_on_past": true,
            "wait_for_downstream": true, "retries": 2, "pool_slots": 3,
            "priority_weight": 7, "weight_rule": "upstream", "ui_color": "#abcdef",
            "ui_fgcolor": "#123456", "template_fields": ["a"], "doc_md": "sdk doc",
            "retry_delay": 600.0, "execution_timeout": 45.0,
            "retry_exponential_backoff": 2.0
        }});
        let task = render(&serialized, Some(&defaults));
        for (key, expected) in [
            ("owner", json!("mine")),
            ("retries", json!(4.0)),
            ("queue", json!("sdk-queue")),
            ("pool", json!("sdk-pool")),
            ("trigger_rule", json!("all_done")),
            ("depends_on_past", json!(true)),
            ("wait_for_downstream", json!(true)),
            ("pool_slots", json!(3.0)),
            ("priority_weight", json!(7.0)),
            ("weight_rule", json!("upstream")),
            ("ui_color", json!("#abcdef")),
            ("ui_fgcolor", json!("#123456")),
            ("template_fields", json!(["a"])),
            ("doc_md", json!("sdk doc")),
            ("retry_exponential_backoff", json!(2.0)),
        ] {
            assert_eq!(task[key], expected, "{key}");
        }
        assert_eq!(task["retry_delay"]["seconds"], json!(30));
        assert_eq!(task["execution_timeout"]["seconds"], json!(45));
    }

    #[test]
    fn retry_exponential_backoff_bool_matches_python() {
        let explicit = render(
            &json!({"task_id": "t", "retry_exponential_backoff": true}),
            None,
        );
        assert_eq!(explicit["retry_exponential_backoff"], json!(2.0));
        let disabled = render(
            &json!({"task_id": "t", "retry_exponential_backoff": false}),
            None,
        );
        assert_eq!(disabled["retry_exponential_backoff"], json!(0.0));

        let defaults = json!({"tasks": {"retry_exponential_backoff": true}});
        let from_defaults = render(&json!({"task_id": "t"}), Some(&defaults));
        assert_eq!(from_defaults["retry_exponential_backoff"], json!(2.0));
    }

    #[test]
    fn a_mapped_task_reports_its_partial_kwargs() {
        let serialized = json!({
            "task_id": "mapped", "task_type": "_PythonDecoratedOperator",
            "_operator_name": "@task", "_is_mapped": true, "queue": "outer",
            "partial_kwargs": {
                "task_id": "ignored", "task_display_name": "Mapped", "owner": "team-a",
                "retries": 3, "pool": "etl", "pool_slots": 2, "priority_weight": 5,
                "queue": "celery", "trigger_rule": "all_done", "depends_on_past": true,
                "wait_for_downstream": true,
                "retry_delay": {"__type": "timedelta", "__var": 60.0}
            }
        });
        let task = render(&serialized, None);
        for (key, expected) in [
            ("task_id", json!("mapped")),
            ("task_display_name", json!("Mapped")),
            ("operator_name", json!("@task")),
            ("owner", json!("team-a")),
            ("retries", json!(3.0)),
            ("pool", json!("etl")),
            ("pool_slots", json!(2.0)),
            ("priority_weight", json!(5.0)),
            ("queue", json!("celery")),
            ("trigger_rule", json!("all_done")),
            ("depends_on_past", json!(true)),
            ("wait_for_downstream", json!(true)),
            ("is_mapped", json!(true)),
        ] {
            assert_eq!(task[key], expected, "{key}");
        }
        assert_eq!(task["retry_delay"]["seconds"], json!(60));

        let bare = render(&json!({"task_id": "bare", "_is_mapped": true}), None);
        assert_eq!(bare["owner"], json!("airflow"));
        assert_eq!(bare["is_mapped"], json!(true));
    }

    #[test]
    fn client_defaults_fill_missing_mapped_partial_kwargs() {
        let serialized = json!({
            "task_id": "mapped", "task_type": "_PythonDecoratedOperator",
            "_operator_name": "@task", "_is_mapped": true,
            "partial_kwargs": {
                "owner": "stored-owner", "queue": "stored-queue",
                "retry_delay": {"__type": "timedelta", "__var": 60.0}
            }
        });
        let defaults = json!({"tasks": {
            "task_display_name": "SDK display", "owner": "sdk-owner", "queue": "sdk-queue",
            "pool": "etl", "retries": 3, "pool_slots": 2, "priority_weight": 5,
            "trigger_rule": "all_done", "depends_on_past": true,
            "wait_for_downstream": true, "retry_delay": 600.0,
            "execution_timeout": 45.0, "ui_color": "#abcdef",
            "template_fields": ["a"], "doc_md": "sdk doc"
        }});
        let task = render(&serialized, Some(&defaults));
        for (key, expected) in [
            ("task_display_name", json!("SDK display")),
            ("owner", json!("stored-owner")),
            ("queue", json!("stored-queue")),
            ("pool", json!("etl")),
            ("retries", json!(3.0)),
            ("pool_slots", json!(2.0)),
            ("priority_weight", json!(5.0)),
            ("trigger_rule", json!("all_done")),
            ("depends_on_past", json!(true)),
            ("wait_for_downstream", json!(true)),
            ("ui_color", json!("#abcdef")),
            ("template_fields", json!(["a"])),
            ("doc_md", json!("sdk doc")),
        ] {
            assert_eq!(task[key], expected, "{key}");
        }
        assert_eq!(task["retry_delay"]["seconds"], json!(60));
        assert_eq!(task["execution_timeout"]["seconds"], json!(45));
    }

    #[test]
    fn mapped_partial_precedence_matches_the_reference() {
        let serialized = json!({
            "task_id": "m", "task_type": "EmptyOperator", "_is_mapped": true,
            "queue": "outer", "partial_kwargs": {}
        });
        let defaults = json!({"tasks": {"queue": "sdk"}});
        assert_eq!(render(&serialized, Some(&defaults))["queue"], json!("sdk"));
        assert_eq!(render(&serialized, None)["queue"], json!("outer"));

        let stored = json!({
            "task_id": "m", "task_type": "EmptyOperator", "_is_mapped": true,
            "queue": "outer", "partial_kwargs": {"queue": "stored"}
        });
        assert_eq!(render(&stored, Some(&defaults))["queue"], json!("stored"));
    }
}
