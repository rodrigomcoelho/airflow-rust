//! Supervisor side of the Airflow 3.4.1 task-runner request protocol.
//!
//! Every `ToSupervisor` message type handled by `ActivitySubprocess`/`WatchedSubprocess` is
//! dispatched here. Lifecycle and terminal-state requests go through [`crate::supervisor`];
//! data requests call the Execution API directly over HTTP with the same semantics as the Task
//! SDK client and return the result shapes the task runner expects.

use std::sync::Arc;

use reqwest::Method;
use serde_json::{Map, Value, json};

use crate::api::{ApiClient, ApiResponse, api_error_body, transport_error_body};
use crate::supervisor::TaskShared;

pub enum Reply {
    Empty,
    Body(Value),
}

type HandlerResult = Result<Reply, Value>;

pub fn handle_request(shared: &TaskShared, msg: &Value) -> HandlerResult {
    let Some(kind) = msg.get("type").and_then(Value::as_str) else {
        return Err(unhandled());
    };
    let api = &shared.api;
    match kind {
        "GetConnection" => get_connection(shared, api, msg),
        "GetVariable" => get_variable(shared, api, msg),
        "GetVariableKeys" => {
            let query = vec![
                (
                    "limit",
                    value_string(msg, "limit").unwrap_or_else(|| "1000".to_string()),
                ),
                (
                    "offset",
                    value_string(msg, "offset").unwrap_or_else(|| "0".to_string()),
                ),
            ];
            let mut query = query;
            if let Some(prefix) = msg.get("prefix").and_then(Value::as_str) {
                query.push(("prefix", prefix.to_string()));
            }
            let body = success_json(api_call(
                api,
                Method::GET,
                &["variables", "keys"],
                &query,
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "VariableKeysResult"))
        }
        "PutVariable" => {
            let key = string_field(msg, "key");
            let body = json!({"val": msg.get("value").cloned().unwrap_or(Value::Null), "description": msg.get("description").cloned().unwrap_or(Value::Null)});
            expect_success(api_call(
                api,
                Method::PUT,
                &["variables", &key],
                &[],
                Some(&body),
                true,
            )?)?;
            Ok(Reply::Empty)
        }
        "DeleteVariable" => {
            let key = string_field(msg, "key");
            expect_success(api_call(
                api,
                Method::DELETE,
                &["variables", &key],
                &[],
                None,
                true,
            )?)?;
            Ok(Reply::Body(ok_response()))
        }
        "SetXCom" => {
            let (dag_id, run_id, task_id, key) = (
                string_field(msg, "dag_id"),
                string_field(msg, "run_id"),
                string_field(msg, "task_id"),
                string_field(msg, "key"),
            );
            let query = xcom_query(msg, true)?;
            let body = msg.get("value").cloned().unwrap_or(Value::Null);
            expect_success(api_call(
                api,
                Method::POST,
                &["xcoms", &dag_id, &run_id, &task_id, &key],
                &query,
                Some(&body),
                true,
            )?)?;
            Ok(Reply::Empty)
        }
        "DeleteXCom" => {
            let (dag_id, run_id, task_id, key) = (
                string_field(msg, "dag_id"),
                string_field(msg, "run_id"),
                string_field(msg, "task_id"),
                string_field(msg, "key"),
            );
            let query = xcom_query(msg, false)?;
            expect_success(api_call(
                api,
                Method::DELETE,
                &["xcoms", &dag_id, &run_id, &task_id, &key],
                &query,
                None,
                true,
            )?)?;
            Ok(Reply::Empty)
        }
        "GetXCom" => {
            let (dag_id, run_id, task_id, key) = (
                string_field(msg, "dag_id"),
                string_field(msg, "run_id"),
                string_field(msg, "task_id"),
                string_field(msg, "key"),
            );
            let query = xcom_query(msg, false)?;
            let response = api_call(
                api,
                Method::GET,
                &["xcoms", &dag_id, &run_id, &task_id, &key],
                &query,
                None,
                true,
            )?;
            if response.status == 404 {
                return Ok(Reply::Body(
                    json!({"key": key, "value": null, "type": "XComResult"}),
                ));
            }
            let body = success_json(response)?;
            Ok(wrap_type(body, "XComResult"))
        }
        "GetXComCount" => {
            let (dag_id, run_id, task_id, key) = (
                string_field(msg, "dag_id"),
                string_field(msg, "run_id"),
                string_field(msg, "task_id"),
                string_field(msg, "key"),
            );
            let mut query = Vec::new();
            if bool_field(msg, "previous_iteration") {
                query.push(("previous_iteration", "true".to_string()));
            }
            let response = api_call(
                api,
                Method::HEAD,
                &["xcoms", &dag_id, &run_id, &task_id, &key],
                &query,
                None,
                true,
            )?;
            if !response.success() {
                return Err(api_error_body(Some(response.status), Some(&response)));
            }
            let range = response.header("content-range").unwrap_or_default();
            let Some(rest) = range.strip_prefix("map_indexes ") else {
                return Err(transport_error_body(
                    "Unable to parse Content-Range header from HEAD xcoms",
                ));
            };
            let Ok(len) = rest.trim().parse::<i64>() else {
                return Err(transport_error_body(
                    "Unable to parse Content-Range header from HEAD xcoms",
                ));
            };
            Ok(Reply::Body(
                json!({"len": len, "type": "XComCountResponse"}),
            ))
        }
        "GetXComSequenceItem" => {
            let (dag_id, run_id, task_id, key) = (
                string_field(msg, "dag_id"),
                string_field(msg, "run_id"),
                string_field(msg, "task_id"),
                string_field(msg, "key"),
            );
            let offset = value_string(msg, "offset").unwrap_or_else(|| "0".to_string());
            let mut query = Vec::new();
            if bool_field(msg, "previous_iteration") {
                query.push(("previous_iteration", "true".to_string()));
            }
            let response = api_call(
                api,
                Method::GET,
                &["xcoms", &dag_id, &run_id, &task_id, &key, "item", &offset],
                &query,
                None,
                true,
            )?;
            if response.status == 404 {
                return Ok(Reply::Body(json!({
                    "type": "ErrorResponse",
                    "error": "XCOM_NOT_FOUND",
                    "detail": {"dag_id": dag_id, "run_id": run_id, "task_id": task_id, "key": key, "offset": msg.get("offset").cloned().unwrap_or(Value::Null)},
                })));
            }
            let root = success_json(response)?;
            Ok(Reply::Body(
                json!({"root": root, "type": "XComSequenceIndexResult"}),
            ))
        }
        "GetXComSequenceSlice" => {
            let (dag_id, run_id, task_id, key) = (
                string_field(msg, "dag_id"),
                string_field(msg, "run_id"),
                string_field(msg, "task_id"),
                string_field(msg, "key"),
            );
            let mut query = Vec::new();
            if bool_field(msg, "previous_iteration") {
                query.push(("previous_iteration", "true".to_string()));
            }
            for name in ["start", "stop", "step"] {
                if let Some(value) = msg.get(name).filter(|value| !value.is_null()) {
                    query.push((name, value.to_string()));
                }
            }
            if bool_field(msg, "include_prior_dates") {
                query.push(("include_prior_dates", "true".to_string()));
            }
            let response = api_call(
                api,
                Method::GET,
                &["xcoms", &dag_id, &run_id, &task_id, &key, "slice"],
                &query,
                None,
                true,
            )?;
            let root = success_json(response)?;
            Ok(Reply::Body(
                json!({"root": root, "type": "XComSequenceSliceResult"}),
            ))
        }
        "GetTaskStateStore" => {
            let ti_id = string_field(msg, "ti_id");
            let key = string_field(msg, "key");
            let response = api_call(
                api,
                Method::GET,
                &["store", "ti", &ti_id, &key],
                &[],
                None,
                true,
            )?;
            if response.status == 404 {
                return Ok(Reply::Body(json!({
                    "type": "ErrorResponse",
                    "error": "TASK_STORE_NOT_FOUND",
                    "detail": {"key": key},
                })));
            }
            Ok(wrap_type(success_json(response)?, "TaskStateStoreResult"))
        }
        "SetTaskStateStore" => {
            let ti_id = string_field(msg, "ti_id");
            let key = string_field(msg, "key");
            let body = json!({
                "value": msg.get("value").cloned().unwrap_or(Value::Null),
                "expires_at": msg.get("expires_at").cloned().unwrap_or(Value::Null),
            });
            expect_success(api_call(
                api,
                Method::PUT,
                &["store", "ti", &ti_id, &key],
                &[],
                Some(&body),
                true,
            )?)?;
            Ok(Reply::Body(ok_response()))
        }
        "DeleteTaskStateStore" => {
            let ti_id = string_field(msg, "ti_id");
            let key = string_field(msg, "key");
            expect_success(api_call(
                api,
                Method::DELETE,
                &["store", "ti", &ti_id, &key],
                &[],
                None,
                true,
            )?)?;
            Ok(Reply::Body(ok_response()))
        }
        "ClearTaskStateStore" => {
            let ti_id = string_field(msg, "ti_id");
            expect_success(api_call(
                api,
                Method::DELETE,
                &["store", "ti", &ti_id],
                &[],
                None,
                true,
            )?)?;
            Ok(Reply::Body(ok_response()))
        }
        "GetAssetStateStoreByName" => asset_store_get(shared, api, msg, true),
        "GetAssetStateStoreByUri" => asset_store_get(shared, api, msg, false),
        "SetAssetStateStoreByName" => asset_store_set(shared, api, msg, true),
        "SetAssetStateStoreByUri" => asset_store_set(shared, api, msg, false),
        "DeleteAssetStateStoreByName" => asset_store_delete(shared, api, msg, true),
        "DeleteAssetStateStoreByUri" => asset_store_delete(shared, api, msg, false),
        "ClearAssetStateStoreByName" => asset_store_clear(shared, api, msg, true),
        "ClearAssetStateStoreByUri" => asset_store_clear(shared, api, msg, false),
        "GetAssetByName" => get_asset(api, msg, true),
        "GetAssetByUri" => get_asset(api, msg, false),
        "GetAssetsByAlias" => {
            let alias = string_field(msg, "alias_name");
            let query = vec![("alias_name", alias)];
            let assets = success_json(api_call(
                api,
                Method::GET,
                &["assets", "by-alias"],
                &query,
                None,
                true,
            )?)?;
            let assets = match assets {
                Value::Array(items) => Value::Array(
                    items
                        .into_iter()
                        .map(|item| add_type(item, "AssetResult"))
                        .collect(),
                ),
                other => other,
            };
            Ok(Reply::Body(
                json!({"assets": assets, "type": "AssetsByAliasResult"}),
            ))
        }
        "GetAssetEventByAsset" => {
            let mut query = vec![
                (
                    "name",
                    msg.get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                ),
                (
                    "uri",
                    msg.get("uri")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                ),
            ];
            append_asset_event_query(msg, &mut query);
            let body = success_json(api_call(
                api,
                Method::GET,
                &["asset-events", "by-asset"],
                &query,
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "AssetEventsResult"))
        }
        "GetAssetEventByAssetAlias" => {
            let mut query = vec![(
                "name",
                msg.get("alias_name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            )];
            append_asset_event_query(msg, &mut query);
            let body = success_json(api_call(
                api,
                Method::GET,
                &["asset-events", "by-asset-alias"],
                &query,
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "AssetEventsResult"))
        }
        "GetTaskRescheduleStartDate" => {
            let ti_id = string_field(msg, "ti_id");
            let try_number = value_string(msg, "try_number").unwrap_or_else(|| "1".to_string());
            let query = vec![("try_number", try_number)];
            let body = success_json(api_call(
                api,
                Method::GET,
                &["task-reschedules", &ti_id, "start_date"],
                &query,
                None,
                true,
            )?)?;
            Ok(Reply::Body(
                json!({"start_date": body, "type": "TaskRescheduleStartDate"}),
            ))
        }
        "GetTaskBreadcrumbs" => {
            let query = vec![
                ("dag_id", string_field(msg, "dag_id")),
                ("run_id", string_field(msg, "run_id")),
            ];
            let body = success_json(api_call(
                api,
                Method::GET,
                &["task-instances", "breadcrumbs"],
                &query,
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "TaskBreadcrumbsResult"))
        }
        "GetDag" => {
            let dag_id = string_field(msg, "dag_id");
            let body = success_json(api_call(
                api,
                Method::GET,
                &["dags", &dag_id],
                &[],
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "DagResult"))
        }
        "GetDagRun" => {
            let dag_id = string_field(msg, "dag_id");
            let run_id = string_field(msg, "run_id");
            let body = success_json(api_call(
                api,
                Method::GET,
                &["dag-runs", &dag_id, &run_id],
                &[],
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "DagRunResult"))
        }
        "GetDagRunState" => {
            let body = success_json(api_call(
                api,
                Method::GET,
                &[
                    "dag-runs",
                    &string_field(msg, "dag_id"),
                    &string_field(msg, "run_id"),
                    "state",
                ],
                &[],
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "DagRunStateResult"))
        }
        "GetDRCount" => {
            let mut query = vec![("dag_id", string_field(msg, "dag_id"))];
            append_array_query(msg, "logical_dates", &mut query);
            append_array_query(msg, "run_ids", &mut query);
            append_array_query(msg, "states", &mut query);
            let count = success_json(api_call(
                api,
                Method::GET,
                &["dag-runs", "count"],
                &query,
                None,
                true,
            )?)?;
            Ok(Reply::Body(json!({"count": count, "type": "DRCount"})))
        }
        "GetTICount" => {
            let mut query = vec![("dag_id", string_field(msg, "dag_id"))];
            append_ti_filters(msg, &mut query);
            append_array_query(msg, "states", &mut query);
            let count = success_json(api_call(
                api,
                Method::GET,
                &["task-instances", "count"],
                &query,
                None,
                true,
            )?)?;
            Ok(Reply::Body(json!({"count": count, "type": "TICount"})))
        }
        "GetTaskStates" => {
            let mut query = vec![("dag_id", string_field(msg, "dag_id"))];
            append_ti_filters(msg, &mut query);
            let body = success_json(api_call(
                api,
                Method::GET,
                &["task-instances", "states"],
                &query,
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "TaskStatesResult"))
        }
        "GetPreviousDagRun" => {
            let mut query = vec![
                ("dag_id", string_field(msg, "dag_id")),
                ("logical_date", string_field(msg, "logical_date")),
            ];
            if let Some(state) = msg
                .get("state")
                .and_then(Value::as_str)
                .filter(|state| !state.is_empty())
            {
                query.push(("state", state.to_string()));
            }
            let body = success_json(api_call(
                api,
                Method::GET,
                &["dag-runs", "previous"],
                &query,
                None,
                true,
            )?)?;
            Ok(Reply::Body(
                json!({"dag_run": body, "type": "PreviousDagRunResult"}),
            ))
        }
        "GetPreviousTI" => {
            let dag_id = string_field(msg, "dag_id");
            let task_id = string_field(msg, "task_id");
            let mut query = vec![(
                "map_index",
                value_string(msg, "map_index").unwrap_or_else(|| "-1".to_string()),
            )];
            if let Some(date) = msg
                .get("logical_date")
                .and_then(Value::as_str)
                .filter(|date| !date.is_empty())
            {
                query.push(("logical_date", date.to_string()));
            }
            if let Some(state) = msg
                .get("state")
                .and_then(Value::as_str)
                .filter(|state| !state.is_empty())
            {
                query.push(("state", state.to_string()));
            }
            let body = success_json(api_call(
                api,
                Method::GET,
                &["task-instances", "previous", &dag_id, &task_id],
                &query,
                None,
                true,
            )?)?;
            Ok(Reply::Body(
                json!({"task_instance": body, "type": "PreviousTIResult"}),
            ))
        }
        "GetPrevSuccessfulDagRun" => {
            let ti_id = string_field(msg, "ti_id");
            let body = success_json(api_call(
                api,
                Method::GET,
                &["task-instances", &ti_id, "previous-successful-dagrun"],
                &[],
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "PrevSuccessfulDagRunResult"))
        }
        "ValidateInletsAndOutlets" => {
            let ti_id = string_field(msg, "ti_id");
            let body = success_json(api_call(
                api,
                Method::GET,
                &["task-instances", &ti_id, "validate-inlets-and-outlets"],
                &[],
                None,
                true,
            )?)?;
            Ok(wrap_type(body, "InactiveAssetsResult"))
        }
        "UpdateDagRunNote" => {
            let ti_id = string_field(msg, "ti_id");
            let body = json!({"note": msg.get("note").cloned().unwrap_or(Value::Null)});
            expect_success(api_call(
                api,
                Method::PATCH,
                &["task-instances", &ti_id, "dag-run-note"],
                &[],
                Some(&body),
                true,
            )?)?;
            Ok(Reply::Body(ok_response()))
        }
        "TriggerDagRun" => trigger_dag_run(api, msg),
        "SkipDownstreamTasks" => {
            let body = json!({"tasks": msg.get("tasks").cloned().unwrap_or_else(|| json!([]))});
            expect_success(api_call(
                api,
                Method::PATCH,
                &["task-instances", &shared.ti_id, "skip-downstream"],
                &[],
                Some(&body),
                true,
            )?)?;
            Ok(Reply::Empty)
        }
        "SetRenderedFields" => {
            let body = msg
                .get("rendered_fields")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let response = api_call(
                api,
                Method::PUT,
                &["task-instances", &shared.ti_id, "rtif"],
                &[],
                Some(&body),
                true,
            )?;
            if response.status == 410 {
                return Ok(Reply::Empty);
            }
            expect_success(response)?;
            Ok(Reply::Empty)
        }
        "SetRenderedMapIndex" => {
            let body = msg
                .get("rendered_map_index")
                .cloned()
                .unwrap_or(Value::Null);
            expect_success(api_call(
                api,
                Method::PATCH,
                &["task-instances", &shared.ti_id, "rendered-map-index"],
                &[],
                Some(&body),
                true,
            )?)?;
            Ok(Reply::Empty)
        }
        "SetExecutionTimeout" => {
            let timeout = msg
                .get("timeout_seconds")
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            shared.set_execution_timeout(timeout);
            Ok(Reply::Empty)
        }
        "CreateHITLDetailPayload" => {
            let ti_id = string_field(msg, "ti_id");
            let mut body = msg.clone();
            if let Value::Object(map) = &mut body {
                map.shift_remove("type");
            }
            let response = success_json(api_call(
                api,
                Method::POST,
                &["hitlDetails", &ti_id],
                &[],
                Some(&body),
                true,
            )?)?;
            Ok(wrap_type(response, "HITLDetailRequestResult"))
        }
        "MaskSecret" => {
            if let Some(value) = msg.get("value") {
                let name = msg.get("name").and_then(Value::as_str);
                shared.masker.lock().expect("masker").add_mask(value, name);
            }
            Ok(Reply::Empty)
        }
        "ResendLoggingFD" => {
            // Unix channels are handled in supervisor.rs with SCM_RIGHTS; TCP container fallback
            // cannot pass fds and keeps the reference's empty acknowledgment.
            Ok(Reply::Empty)
        }
        "TaskState" | "RetryTask" => {
            shared.handle_task_state(msg);
            Ok(Reply::Empty)
        }
        "SucceedTask" => {
            shared.handle_finished_task(msg)?;
            Ok(Reply::Empty)
        }
        "DeferTask" | "AwaitInputTask" => {
            shared.handle_suspended_task(msg)?;
            Ok(Reply::Empty)
        }
        "RescheduleTask" => {
            shared.handle_reschedule_task(msg)?;
            Ok(Reply::Empty)
        }
        _ => Err(unhandled()),
    }
}

fn unhandled() -> Value {
    json!({
        "type": "ErrorResponse",
        "error": "API_SERVER_ERROR",
        "detail": {"status_code": 400, "message": "Unhandled request"},
    })
}

fn string_field(msg: &Value, key: &str) -> String {
    msg.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn value_string(msg: &Value, key: &str) -> Option<String> {
    msg.get(key).and_then(|value| match value {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        other => Some(other.to_string()),
    })
}

fn bool_field(msg: &Value, key: &str) -> bool {
    msg.get(key).and_then(Value::as_bool).unwrap_or(false)
}

fn wrap_type(body: Value, kind: &str) -> Reply {
    Reply::Body(add_type(body, kind))
}

fn add_type(mut body: Value, kind: &str) -> Value {
    if let Value::Object(map) = &mut body {
        map.insert("type".to_string(), Value::String(kind.to_string()));
    }
    body
}

fn ok_response() -> Value {
    json!({"ok": true, "type": "OKResponse"})
}

fn success_json(response: ApiResponse) -> Result<Value, Value> {
    if !response.success() {
        return Err(api_error_body(Some(response.status), Some(&response)));
    }
    if response.body.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_slice(&response.body)
        .map_err(|err| transport_error_body(&format!("invalid API response JSON: {err}")))
}

fn expect_success(response: ApiResponse) -> Result<Value, Value> {
    if response.success() {
        Ok(Value::Null)
    } else {
        Err(api_error_body(Some(response.status), Some(&response)))
    }
}

fn api_call(
    api: &ApiClient,
    method: Method,
    segments: &[&str],
    query: &[(&str, String)],
    body: Option<&Value>,
    retry: bool,
) -> Result<ApiResponse, Value> {
    api.request(method, segments, query, body, retry)
        .map_err(|err| transport_error_body(&err))
}

fn xcom_query(msg: &Value, set: bool) -> Result<Vec<(&'static str, String)>, Value> {
    let mut query = Vec::new();
    if bool_field(msg, "previous_iteration") {
        query.push(("previous_iteration", "true".to_string()));
    }
    if let Some(index) = msg.get("map_index").and_then(Value::as_i64)
        && index >= 0
    {
        query.push(("map_index", index.to_string()));
    }
    if bool_field(msg, "include_prior_dates") {
        query.push(("include_prior_dates", "true".to_string()));
    }
    if set && bool_field(msg, "dag_result") {
        query.push(("dag_result", "true".to_string()));
    }
    if set
        && let Some(length) = msg.get("mapped_length").and_then(Value::as_i64)
        && length >= 0
    {
        query.push(("mapped_length", length.to_string()));
    }
    Ok(query)
}

fn get_connection(shared: &TaskShared, api: &Arc<ApiClient>, msg: &Value) -> HandlerResult {
    let conn_id = string_field(msg, "conn_id");
    let response = api_call(
        api,
        Method::GET,
        &["connections", &conn_id],
        &[],
        None,
        true,
    )?;
    match response.status {
        404 => Ok(Reply::Body(json!({
            "type": "ErrorResponse",
            "error": "CONNECTION_NOT_FOUND",
            "detail": {"conn_id": conn_id},
        }))),
        401 | 403 => Ok(Reply::Body(json!({
            "type": "ErrorResponse",
            "error": "PERMISSION_DENIED",
            "detail": {"conn_id": conn_id, "status_code": response.status},
        }))),
        _ => {
            let body = success_json(response)?;
            if let Value::Object(map) = &body {
                let mut masker = shared.masker.lock().expect("masker");
                if let Some(password) = map
                    .get("password")
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty())
                {
                    masker.add_mask(&Value::String(password.to_string()), None);
                }
                if let Some(extra) = map
                    .get("extra")
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty())
                {
                    masker.add_mask(&Value::String(extra.to_string()), None);
                }
            }
            Ok(wrap_type(body, "ConnectionResult"))
        }
    }
}

fn get_variable(shared: &TaskShared, api: &Arc<ApiClient>, msg: &Value) -> HandlerResult {
    let key = string_field(msg, "key");
    let response = api_call(api, Method::GET, &["variables", &key], &[], None, true)?;
    match response.status {
        404 => Ok(Reply::Body(json!({
            "type": "ErrorResponse",
            "error": "VARIABLE_NOT_FOUND",
            "detail": {"key": key},
        }))),
        401 | 403 => Ok(Reply::Body(json!({
            "type": "ErrorResponse",
            "error": "PERMISSION_DENIED",
            "detail": {"key": key, "status_code": response.status},
        }))),
        _ => {
            let body = success_json(response)?;
            if let Some(value) = body
                .get("value")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
            {
                shared
                    .masker
                    .lock()
                    .expect("masker")
                    .add_mask(&Value::String(value.to_string()), Some(&key));
            }
            Ok(wrap_type(body, "VariableResult"))
        }
    }
}

fn asset_target(msg: &Value, by_name: bool) -> (&'static str, &'static str, String) {
    if by_name {
        ("by-name", "name", string_field(msg, "name"))
    } else {
        ("by-uri", "uri", string_field(msg, "uri"))
    }
}

fn asset_store_get(
    _shared: &TaskShared,
    api: &Arc<ApiClient>,
    msg: &Value,
    by_name: bool,
) -> HandlerResult {
    let (kind, field, value) = asset_target(msg, by_name);
    let key = string_field(msg, "key");
    let query = vec![(field, value), ("key", key.clone())];
    let response = api_call(
        api,
        Method::GET,
        &["store", "asset", kind, "value"],
        &query,
        None,
        true,
    )?;
    if response.status == 404 {
        return Ok(Reply::Body(json!({
            "type": "ErrorResponse",
            "error": "ASSET_STORE_NOT_FOUND",
            "detail": {"key": key},
        })));
    }
    Ok(wrap_type(success_json(response)?, "AssetStateStoreResult"))
}

fn asset_store_set(
    _shared: &TaskShared,
    api: &Arc<ApiClient>,
    msg: &Value,
    by_name: bool,
) -> HandlerResult {
    let (kind, field, value) = asset_target(msg, by_name);
    let key = string_field(msg, "key");
    let query = vec![(field, value), ("key", key)];
    let body = json!({"value": msg.get("value").cloned().unwrap_or(Value::Null)});
    expect_success(api_call(
        api,
        Method::PUT,
        &["store", "asset", kind, "value"],
        &query,
        Some(&body),
        true,
    )?)?;
    Ok(Reply::Body(ok_response()))
}

fn asset_store_delete(
    _shared: &TaskShared,
    api: &Arc<ApiClient>,
    msg: &Value,
    by_name: bool,
) -> HandlerResult {
    let (kind, field, value) = asset_target(msg, by_name);
    let key = string_field(msg, "key");
    let query = vec![(field, value), ("key", key)];
    expect_success(api_call(
        api,
        Method::DELETE,
        &["store", "asset", kind, "value"],
        &query,
        None,
        true,
    )?)?;
    Ok(Reply::Body(ok_response()))
}

fn asset_store_clear(
    _shared: &TaskShared,
    api: &Arc<ApiClient>,
    msg: &Value,
    by_name: bool,
) -> HandlerResult {
    let (kind, field, value) = asset_target(msg, by_name);
    let query = vec![(field, value)];
    expect_success(api_call(
        api,
        Method::DELETE,
        &["store", "asset", kind, "clear"],
        &query,
        None,
        true,
    )?)?;
    Ok(Reply::Body(ok_response()))
}

fn get_asset(api: &Arc<ApiClient>, msg: &Value, by_name: bool) -> HandlerResult {
    if by_name {
        let name = string_field(msg, "name");
        let response = api_call(
            api,
            Method::GET,
            &["assets", "by-name"],
            &[("name", name.clone())],
            None,
            true,
        )?;
        if response.status == 404 {
            return Ok(Reply::Body(json!({
                "type": "ErrorResponse",
                "error": "ASSET_NOT_FOUND",
                "detail": {"name": name},
            })));
        }
        Ok(wrap_type(success_json(response)?, "AssetResult"))
    } else {
        let uri = string_field(msg, "uri");
        let response = api_call(
            api,
            Method::GET,
            &["assets", "by-uri"],
            &[("uri", uri.clone())],
            None,
            true,
        )?;
        if response.status == 404 {
            return Ok(Reply::Body(json!({
                "type": "ErrorResponse",
                "error": "ASSET_NOT_FOUND",
                "detail": {"uri": uri},
            })));
        }
        Ok(wrap_type(success_json(response)?, "AssetResult"))
    }
}

fn append_asset_event_query(msg: &Value, query: &mut Vec<(&'static str, String)>) {
    for name in ["after", "before"] {
        if let Some(value) = msg.get(name).and_then(Value::as_str) {
            query.push((name, value.to_string()));
        }
    }
    query.push((
        "ascending",
        if msg
            .get("ascending")
            .and_then(Value::as_bool)
            .unwrap_or(true)
        {
            "true".to_string()
        } else {
            "false".to_string()
        },
    ));
    if let Some(limit) = msg.get("limit").filter(|value| !value.is_null()) {
        query.push(("limit", limit.to_string()));
    }
    for name in ["partition_key", "partition_key_regexp_pattern"] {
        if let Some(value) = msg.get(name).and_then(Value::as_str) {
            query.push((name, value.to_string()));
        }
    }
    if let Some(Value::Object(extra)) = msg.get("extra") {
        for (key, value) in extra {
            query.push(("extra", format!("{key}={}", value.as_str().unwrap_or(""))));
        }
    }
}

fn append_array_query(msg: &Value, key: &'static str, query: &mut Vec<(&'static str, String)>) {
    if let Some(Value::Array(items)) = msg.get(key) {
        for item in items {
            if let Some(text) = item.as_str() {
                query.push((key, text.to_string()));
            }
        }
    }
}

fn append_ti_filters(msg: &Value, query: &mut Vec<(&'static str, String)>) {
    if let Some(index) = msg.get("map_index").and_then(Value::as_i64)
        && index >= 0
    {
        query.push(("map_index", index.to_string()));
    }
    append_array_query(msg, "task_ids", query);
    if let Some(group) = msg.get("task_group_id").and_then(Value::as_str) {
        query.push(("task_group_id", group.to_string()));
    }
    append_array_query(msg, "logical_dates", query);
    append_array_query(msg, "run_ids", query);
}

fn trigger_dag_run(api: &Arc<ApiClient>, msg: &Value) -> HandlerResult {
    let dag_id = string_field(msg, "dag_id");
    let run_id = string_field(msg, "run_id");
    let reset = bool_field(msg, "reset_dag_run");
    let mut body = Map::new();
    if let Some(value) = msg.get("logical_date").filter(|value| !value.is_null()) {
        body.insert("logical_date".to_string(), value.clone());
    }
    if let Some(value) = msg.get("run_after").filter(|value| !value.is_null()) {
        body.insert("run_after".to_string(), value.clone());
    }
    let conf = msg
        .get("conf")
        .filter(|value| !value.is_null())
        .cloned()
        .unwrap_or_else(|| json!({}));
    body.insert("conf".to_string(), conf);
    if reset {
        body.insert("reset_dag_run".to_string(), Value::Bool(true));
    }
    if let Some(note) = msg.get("note").filter(|value| !value.is_null()) {
        body.insert("note".to_string(), note.clone());
    }
    let response = api_call(
        api,
        Method::POST,
        &["dag-runs", &dag_id, &run_id],
        &[],
        Some(&Value::Object(body)),
        true,
    )?;
    if response.status == 409 {
        if reset {
            expect_success(api_call(
                api,
                Method::POST,
                &["dag-runs", &dag_id, &run_id, "clear"],
                &[],
                None,
                true,
            )?)?;
            return Ok(Reply::Body(ok_response()));
        }
        return Ok(Reply::Body(json!({
            "type": "ErrorResponse",
            "error": "DAGRUN_ALREADY_EXISTS",
            "detail": null,
        })));
    }
    expect_success(response)?;
    Ok(Reply::Body(ok_response()))
}
