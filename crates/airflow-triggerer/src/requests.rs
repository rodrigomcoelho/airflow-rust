//! SDK calls a trigger makes through `SUPERVISOR_COMMS`, answered by the Rust parent.
//!
//! Sources: `sdk/execution_time/comms.py` (`ToTriggerSupervisor` request models and their
//! result wrappers), `sdk/execution_time/request_handlers.py` (which client route each one calls),
//! `jobs/triggerer_job_runner.py:644-720` (`_handle_request`). The work itself is not rewritten
//! here: variables/connections use [`airflow_execution::secrets`], asset state the
//! [`airflow_execution::asset_state_store`], and XCom/task-state/dag-run reads the execution
//! port's own functions.
//!
//! Shortcut: `GetPreviousTI`, `GetHITLDetailResponse` and `UpdateHITLDetail` are not answered; they
//! return an `ErrorResponse` naming the type so the trigger fails with a clear error.

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use airflow_execution::asset_state_store::{self, PutBody};
use airflow_execution::port::ExecutionError;
use airflow_execution::task_groups;
use airflow_execution::task_reads::Filters;
use airflow_execution::{dag_run_state, dag_runs_count, get_xcom, set_xcom};

/// The task instance a trigger belongs to, if any. One deferred task instance per trigger is what
/// the reference's `Trigger.task_instance` relationship exposes to the runner.
struct Ti {
    id: String,
    region_index: i32,
}

/// No task instance behind the request: the archived-attempt check then finds no caller row.
const NIL_UUID: &str = "00000000-0000-0000-0000-000000000000";

async fn task_instance(pool: &PgPool, trigger_id: Option<i32>) -> Result<Option<Ti>, sqlx::Error> {
    let Some(trigger_id) = trigger_id else {
        return Ok(None);
    };
    let row = sqlx::query(
        r#"
        select ti.id::text as id, ti.region_index
          from task_instance ti
         where ti.trigger_id = $1 and ti.state = 'deferred' and ti.working_set
         order by ti.id
         limit 1
        "#,
    )
    .bind(trigger_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| Ti {
        id: row.get("id"),
        region_index: row.get("region_index"),
    }))
}

/// The team of the task, resolved like the Execution API does (the Dag's bundle); an asset or
/// callback trigger has no task and falls back to its trigger row. A lookup error is returned:
/// treating it as "no team" would serve the global values instead.
async fn team(
    pool: &PgPool,
    ti: Option<&Ti>,
    trigger_id: Option<i32>,
) -> Result<Option<String>, ExecutionError> {
    if let Some(ti) = ti
        && let Some(team) = airflow_execution::team::team_name(pool, &ti.id).await?
    {
        return Ok(Some(team));
    }
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    let Some(trigger_id) = trigger_id else {
        return Ok(None);
    };
    let team = sqlx::query_scalar("select team_name from trigger where id = $1")
        .bind(trigger_id)
        .fetch_optional(pool)
        .await?;
    Ok(team.flatten())
}

fn text(body: &Value, key: &str) -> Option<String> {
    body.get(key).and_then(Value::as_str).map(str::to_string)
}

fn required(body: &Value, key: &str) -> Result<String, ExecutionError> {
    text(body, key).ok_or_else(|| ExecutionError::BadRequest(format!("{key} is required")))
}

fn list(body: &Value, key: &str) -> Option<Vec<String>> {
    body.get(key).and_then(Value::as_array).map(|items| {
        items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_string))
            .collect()
    })
}

fn dates(body: &Value, key: &str) -> Option<Vec<DateTime<Utc>>> {
    body.get(key).and_then(Value::as_array).map(|items| {
        items
            .iter()
            .filter_map(|item| item.as_str())
            .filter_map(|item| {
                DateTime::parse_from_rfc3339(item)
                    .ok()
                    .map(|value| value.with_timezone(&Utc))
            })
            .collect()
    })
}

fn filters(body: &Value) -> Filters {
    Filters {
        map_index: body
            .get("map_index")
            .and_then(Value::as_i64)
            .map(|v| v as i32),
        task_ids: list(body, "task_ids"),
        task_group_id: text(body, "task_group_id"),
        logical_dates: dates(body, "logical_dates"),
        run_ids: list(body, "run_ids"),
    }
}

fn map_index(body: &Value) -> i32 {
    body.get("map_index")
        .and_then(Value::as_i64)
        .map(|value| value as i32)
        .unwrap_or(-1)
}

fn ok() -> Value {
    json!({ "type": "OKResponse", "ok": true })
}

fn error(kind: &str, err: &ExecutionError) -> Value {
    let (error_type, detail) = match err {
        ExecutionError::NotFound(detail) => {
            let error_type = match kind {
                "GetVariable" | "PutVariable" | "DeleteVariable" => "VARIABLE_NOT_FOUND",
                "GetConnection" => "CONNECTION_NOT_FOUND",
                "GetXCom" | "DeleteXCom" => "XCOM_NOT_FOUND",
                kind if kind.starts_with("GetAssetStateStore") => "ASSET_STORE_NOT_FOUND",
                _ => "GENERIC_ERROR",
            };
            (error_type, detail.clone())
        }
        ExecutionError::Forbidden(message) => (
            "PERMISSION_DENIED",
            json!({ "message": message, "reason": "forbidden" }),
        ),
        other => (
            "GENERIC_ERROR",
            json!({ "message": other.body(), "reason": "error" }),
        ),
    };
    json!({ "type": "ErrorResponse", "error": error_type, "detail": detail })
}

/// Answer one runner request. Never fails: an unsupported type or a lookup error becomes an
/// `ErrorResponse` body, so the waiting trigger always resumes.
pub async fn handle(pool: &PgPool, trigger_id: Option<i32>, body: &Value) -> Value {
    let kind = body.get("type").and_then(Value::as_str).unwrap_or("");
    match dispatch(pool, trigger_id, kind, body).await {
        Ok(response) => response,
        Err(err) => error(kind, &err),
    }
}

/// The `ToTriggerSupervisor` types this triggerer answers.
const SUPPORTED: &[&str] = &[
    "GetVariable",
    "GetVariableKeys",
    "PutVariable",
    "DeleteVariable",
    "GetConnection",
    "GetXCom",
    "SetXCom",
    "DeleteXCom",
    "GetTaskStates",
    "GetTICount",
    "GetDagRunState",
    "GetDRCount",
    "GetAssetStateStoreByName",
    "GetAssetStateStoreByUri",
    "SetAssetStateStoreByName",
    "SetAssetStateStoreByUri",
    "DeleteAssetStateStoreByName",
    "DeleteAssetStateStoreByUri",
    "ClearAssetStateStoreByName",
    "ClearAssetStateStoreByUri",
];

/// What an unported message gets: a named error the trigger raises, never a hang.
fn unsupported(kind: &str) -> Value {
    json!({
        "type": "ErrorResponse",
        "error": "GENERIC_ERROR",
        "detail": {
            "reason": "not_supported",
            "message": format!(
                "{kind} is not supported by the native triggerer; only Variable, Connection, XCom, task-state, dag-run and asset-state calls are"
            ),
        },
    })
}

async fn dispatch(
    pool: &PgPool,
    trigger_id: Option<i32>,
    kind: &str,
    body: &Value,
) -> Result<Value, ExecutionError> {
    if !SUPPORTED.contains(&kind) {
        return Ok(unsupported(kind));
    }
    let ti = task_instance(pool, trigger_id).await?;
    let team = team(pool, ti.as_ref(), trigger_id).await?;
    let team = team.as_deref();
    match kind {
        "GetVariable" => {
            let key = required(body, "key")?;
            let variable = airflow_execution::get_variable(pool, team, &key).await?;
            Ok(json!({
                "type": "VariableResult",
                "key": variable.key,
                "value": variable.value,
            }))
        }
        "GetVariableKeys" => {
            let prefix = text(body, "prefix");
            let limit = body.get("limit").and_then(Value::as_i64).unwrap_or(1000);
            let offset = body.get("offset").and_then(Value::as_i64).unwrap_or(0);
            let keys =
                airflow_execution::variable_keys(pool, team, prefix.as_deref(), limit, offset)
                    .await?;
            Ok(json!({
                "type": "VariableKeysResult",
                "keys": keys.keys,
                "total_entries": keys.total_entries,
            }))
        }
        "PutVariable" => {
            let key = required(body, "key")?;
            let value = text(body, "value");
            let description = text(body, "description");
            airflow_execution::set_variable(
                pool,
                team,
                &key,
                value.as_deref(),
                description.as_deref(),
            )
            .await?;
            Ok(Value::Null)
        }
        "DeleteVariable" => {
            let key = required(body, "key")?;
            airflow_execution::delete_variable(pool, team, &key).await?;
            Ok(Value::Null)
        }
        "GetConnection" => {
            let conn_id = required(body, "conn_id")?;
            let connection = airflow_execution::connection(pool, team, &conn_id).await?;
            let mut response = serde_json::to_value(&connection)
                .map_err(|err| ExecutionError::Internal(err.to_string()))?;
            response["type"] = json!("ConnectionResult");
            Ok(response)
        }
        "GetXCom" => {
            let dag_id = required(body, "dag_id")?;
            let run_id = required(body, "run_id")?;
            let task_id = required(body, "task_id")?;
            let key = required(body, "key")?;
            let include_prior_dates = body
                .get("include_prior_dates")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let xcom = get_xcom(
                pool,
                ti.as_ref().map(|ti| ti.id.as_str()).unwrap_or(NIL_UUID),
                &dag_id,
                &run_id,
                &task_id,
                &key,
                map_index(body),
                include_prior_dates,
                None,
                body.get("previous_iteration")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                false,
            )
            .await?;
            Ok(json!({
                "type": "XComResult",
                "key": key,
                "value": xcom.get("value").cloned().unwrap_or(Value::Null),
            }))
        }
        "SetXCom" => {
            let ti = ti.ok_or_else(|| {
                ExecutionError::NotFound(json!({
                    "reason": "not_found",
                    "message": "This trigger is not running for a task instance",
                }))
            })?;
            let dag_id = required(body, "dag_id")?;
            let run_id = required(body, "run_id")?;
            let task_id = required(body, "task_id")?;
            let key = required(body, "key")?;
            let value = body.get("value").cloned().unwrap_or(Value::Null);
            let dag_result = body.get("dag_result").and_then(Value::as_bool);
            let mapped_length = body
                .get("mapped_length")
                .and_then(Value::as_i64)
                .map(|value| value as i32);
            set_xcom(
                pool,
                &ti.id,
                &dag_id,
                &run_id,
                &task_id,
                &key,
                &value,
                ti.region_index,
                dag_result.unwrap_or(false),
                mapped_length,
            )
            .await?;
            Ok(Value::Null)
        }
        "DeleteXCom" => {
            let ti = ti.ok_or_else(|| {
                ExecutionError::NotFound(json!({
                    "reason": "not_found",
                    "message": "This trigger is not running for a task instance",
                }))
            })?;
            let dag_id = required(body, "dag_id")?;
            let run_id = required(body, "run_id")?;
            let task_id = required(body, "task_id")?;
            let key = required(body, "key")?;
            airflow_execution::delete_xcom(
                pool,
                &ti.id,
                &dag_id,
                &run_id,
                &task_id,
                &key,
                map_index(body),
            )
            .await?;
            Ok(Value::Null)
        }
        "GetTaskStates" => {
            let dag_id = required(body, "dag_id")?;
            let states = task_groups::states(pool, &dag_id, &filters(body)).await?;
            Ok(json!({ "type": "TaskStatesResult", "task_states": states["task_states"] }))
        }
        "GetTICount" => {
            let dag_id = required(body, "dag_id")?;
            let states = list(body, "states");
            let count =
                task_groups::count(pool, &dag_id, &filters(body), states.as_deref()).await?;
            Ok(json!({ "type": "TICount", "count": count }))
        }
        "GetDagRunState" => {
            let dag_id = required(body, "dag_id")?;
            let run_id = required(body, "run_id")?;
            let state = dag_run_state(pool, &dag_id, &run_id).await?;
            Ok(json!({ "type": "DagRunStateResult", "state": state["state"] }))
        }
        "GetDRCount" => {
            let dag_id = required(body, "dag_id")?;
            let logical_dates = dates(body, "logical_dates").unwrap_or_default();
            let run_ids = list(body, "run_ids").unwrap_or_default();
            let states = list(body, "states").unwrap_or_default();
            let count = dag_runs_count(pool, &dag_id, &logical_dates, &run_ids, &states).await?;
            Ok(json!({ "type": "DRCount", "count": count }))
        }
        "GetAssetStateStoreByName" | "GetAssetStateStoreByUri" => {
            let (column, value) = asset_key(body, kind)?;
            let stored =
                asset_state_store::get(pool, column, value, &required(body, "key")?).await?;
            Ok(json!({ "type": "AssetStateStoreResult", "value": stored["value"] }))
        }
        "SetAssetStateStoreByName" | "SetAssetStateStoreByUri" => {
            let (column, value) = asset_key(body, kind)?;
            let put = PutBody {
                value: body.get("value").cloned().unwrap_or(Value::Null),
                expires_at: None,
            };
            asset_state_store::set(
                pool,
                column,
                value,
                &required(body, "key")?,
                &put,
                ti.as_ref().map(|ti| ti.id.as_str()),
            )
            .await?;
            Ok(ok())
        }
        "DeleteAssetStateStoreByName" | "DeleteAssetStateStoreByUri" => {
            let (column, value) = asset_key(body, kind)?;
            asset_state_store::delete(pool, column, value, &required(body, "key")?).await?;
            Ok(ok())
        }
        "ClearAssetStateStoreByName" | "ClearAssetStateStoreByUri" => {
            let (column, value) = asset_key(body, kind)?;
            asset_state_store::clear(pool, column, value).await?;
            Ok(ok())
        }
        other => Ok(unsupported(other)),
    }
}

/// `by-name` messages carry `name`, `by-uri` ones carry `uri`.
fn asset_key<'a>(body: &'a Value, kind: &str) -> Result<(&'static str, &'a str), ExecutionError> {
    let column = if kind.ends_with("ByName") {
        "name"
    } else {
        "uri"
    };
    let value = body
        .get(column)
        .and_then(Value::as_str)
        .ok_or_else(|| ExecutionError::BadRequest(format!("{column} is required")))?;
    Ok((column, value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unported_types_answer_with_a_named_error_instead_of_hanging() {
        // A lazy pool: the unported types must answer before any database access.
        let pool =
            sqlx::PgPool::connect_lazy("postgres://user:pass@localhost:1/none").expect("lazy pool");
        for kind in ["GetPreviousTI", "GetHITLDetailResponse", "UpdateHITLDetail"] {
            let response = handle(&pool, None, &json!({ "type": kind })).await;
            assert_eq!(response["type"], "ErrorResponse", "{kind}");
            assert_eq!(response["error"], "GENERIC_ERROR", "{kind}");
            assert_eq!(response["detail"]["reason"], "not_supported", "{kind}");
            assert!(
                response["detail"]["message"]
                    .as_str()
                    .unwrap()
                    .contains(kind),
                "{kind}"
            );
        }
        // A malformed body is answered the same way.
        let response = handle(&pool, Some(4), &json!({"no": "type"})).await;
        assert_eq!(response["detail"]["reason"], "not_supported");
    }

    #[test]
    fn error_mapping_names_the_resource_the_sdk_catches() {
        let not_found = ExecutionError::NotFound(json!({"reason": "not_found"}));
        assert_eq!(
            error("GetVariable", &not_found)["error"],
            "VARIABLE_NOT_FOUND"
        );
        assert_eq!(
            error("GetConnection", &not_found)["error"],
            "CONNECTION_NOT_FOUND"
        );
        assert_eq!(error("GetXCom", &not_found)["error"], "XCOM_NOT_FOUND");
        assert_eq!(
            error("GetAssetStateStoreByName", &not_found)["error"],
            "ASSET_STORE_NOT_FOUND"
        );
        assert_eq!(
            error("GetVariable", &ExecutionError::Forbidden("nope".into()))["error"],
            "PERMISSION_DENIED"
        );
        assert_eq!(
            error("GetVariable", &ExecutionError::Internal("boom".into()))["error"],
            "GENERIC_ERROR"
        );
    }

    #[test]
    fn asset_messages_pick_the_column_from_the_type() {
        let body = json!({"name": "a", "uri": "u"});
        assert_eq!(
            asset_key(&body, "GetAssetStateStoreByName").unwrap(),
            ("name", "a")
        );
        assert_eq!(
            asset_key(&body, "GetAssetStateStoreByUri").unwrap(),
            ("uri", "u")
        );
    }
}
