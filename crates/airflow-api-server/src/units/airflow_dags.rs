//! Glue from the front door to `airflow-dags`: dag tags, Dag bundles and the Dag list.

use std::collections::{HashMap, HashSet};

use axum::extract::Request;
use axum::http::{HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

/// Routes whose reference dependencies put `action_logging()` before `requires_access_dag`, so a
/// 403 is audited before the rejection (`task_instances.py:1030-1041,1341-1348,1549-1554`).
fn logs_before_auth(route: &str) -> bool {
    matches!(
        route,
        "POST /api/v2/dags/{dag_id}/clearTaskInstances"
            | "POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries"
            | "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}"
            | "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}"
            | "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}"
            | "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}"
            | "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}"
    )
}

/// `GZipMiddleware(minimum_size=1024)` (`core_api/app.py:319`): eligible responses advertise it.
const GZIP_MINIMUM_SIZE: usize = 1024;

fn json(status: StatusCode, body: String) -> Response {
    let eligible = body.len() >= GZIP_MINIMUM_SIZE;
    let mut response = (status, [(header::CONTENT_TYPE, "application/json")], body).into_response();
    if eligible {
        response.headers_mut().insert(
            header::VARY,
            "Accept-Encoding".parse().expect("static header"),
        );
    }
    response
}

async fn caller_readable_dags(
    caller: Option<airflow_auth::Claims>,
) -> Result<Option<HashSet<String>>, Response> {
    crate::auth::readable_dags(caller).await
}

/// A query integer: `Ok(None)` when absent, `Err(())` when it does not parse.
fn query_int(query: &str, name: &str) -> Result<Option<i32>, ()> {
    match query_param(query, name) {
        None => Ok(None),
        Some(raw) => raw.parse::<i32>().map(Some).map_err(|_| ()),
    }
}

/// The pydantic answer for a non-integer query value.
fn query_int_error(query: &str, name: &str) -> Response {
    let raw = query_param(query, name).unwrap_or_default();
    json(
        StatusCode::UNPROCESSABLE_ENTITY,
        serde_json::json!({
            "detail": [{
                "type": "int_parsing",
                "loc": ["query", name],
                "msg": "Input should be a valid integer, unable to parse string as an integer",
                "input": raw,
            }]
        })
        .to_string(),
    )
}

/// A query integer with Python's `int()` reach: values beyond `i128` are still numbers to the
/// reference, so overflow is kept apart from a syntax failure.
enum ParsedInt {
    Value(i128),
    Overflow(bool),
    Invalid,
}

fn parse_python_int(raw: &str) -> ParsedInt {
    let cleaned: String = raw.trim().chars().filter(|value| *value != '_').collect();
    match cleaned.parse::<i128>() {
        Ok(value) => ParsedInt::Value(value),
        Err(_) => {
            let digits = cleaned.strip_prefix(['+', '-']).unwrap_or(cleaned.as_str());
            if !digits.is_empty() && digits.chars().all(|value| value.is_ascii_digit()) {
                ParsedInt::Overflow(!cleaned.starts_with('-'))
            } else {
                ParsedInt::Invalid
            }
        }
    }
}

struct DiffQuery {
    base: i32,
    target: i32,
    max_changes: i64,
}

/// The `dagVersions/diff` query: the two versions (gt 0) and the optional `max_changes` bound
/// (1..=5000, default 500). All 422s are collected before the model's own 400 range check.
#[allow(
    clippy::result_large_err,
    reason = "the error is the already-shaped axum response; the run-original-stack bin does not trigger the lint"
)]
fn diff_query(query: &str) -> Result<DiffQuery, Response> {
    let mut errors = Vec::new();
    let mut versions = [None, None];
    for (index, name) in ["base_version_number", "target_version_number"]
        .into_iter()
        .enumerate()
    {
        let Some(raw) = query_param(query, name) else {
            errors.push(serde_json::json!({
                "type": "missing", "loc": ["query", name], "msg": "Field required", "input": null,
            }));
            continue;
        };
        match parse_python_int(raw) {
            ParsedInt::Invalid => errors.push(serde_json::json!({
                "type": "int_parsing", "loc": ["query", name],
                "msg": "Input should be a valid integer, unable to parse string as an integer",
                "input": raw,
            })),
            ParsedInt::Overflow(false) | ParsedInt::Value(0) => errors.push(serde_json::json!({
                "type": "greater_than", "loc": ["query", name],
                "msg": "Input should be greater than 0", "input": raw, "ctx": {"gt": 0},
            })),
            ParsedInt::Value(value) if value < 0 => errors.push(serde_json::json!({
                "type": "greater_than", "loc": ["query", name],
                "msg": "Input should be greater than 0", "input": raw, "ctx": {"gt": 0},
            })),
            ParsedInt::Value(value) => versions[index] = Some(value),
            ParsedInt::Overflow(true) => versions[index] = Some(i128::MAX),
        }
    }

    let mut max_changes = airflow_dags::DEFAULT_MAX_CHANGES;
    if let Some(raw) = query_param(query, "max_changes") {
        match parse_python_int(raw) {
            ParsedInt::Invalid => errors.push(serde_json::json!({
                "type": "int_parsing", "loc": ["query", "max_changes"],
                "msg": "Input should be a valid integer, unable to parse string as an integer",
                "input": raw,
            })),
            ParsedInt::Overflow(false) | ParsedInt::Value(0) => errors.push(serde_json::json!({
                "type": "greater_than", "loc": ["query", "max_changes"],
                "msg": "Input should be greater than 0", "input": raw, "ctx": {"gt": 0},
            })),
            ParsedInt::Value(value) if value < 0 => errors.push(serde_json::json!({
                "type": "greater_than", "loc": ["query", "max_changes"],
                "msg": "Input should be greater than 0", "input": raw, "ctx": {"gt": 0},
            })),
            ParsedInt::Overflow(true) => {
                errors.push(serde_json::json!({
                    "type": "less_than_equal", "loc": ["query", "max_changes"],
                    "msg": "Input should be less than or equal to 5000", "input": raw,
                    "ctx": {"le": 5000},
                }));
            }
            ParsedInt::Value(value) if value > 5000 => {
                errors.push(serde_json::json!({
                    "type": "less_than_equal", "loc": ["query", "max_changes"],
                    "msg": "Input should be less than or equal to 5000", "input": raw,
                    "ctx": {"le": 5000},
                }));
            }
            ParsedInt::Value(value) => max_changes = value as i64,
        }
    }

    if !errors.is_empty() {
        return Err(json(
            StatusCode::UNPROCESSABLE_ENTITY,
            serde_json::json!({"detail": errors}).to_string(),
        ));
    }
    let base = versions[0].unwrap_or_default();
    let target = versions[1].unwrap_or_default();
    if base > i32::MAX as i128 || target > i32::MAX as i128 {
        return Err(json(
            StatusCode::BAD_REQUEST,
            r#"{"detail":"Dag version numbers must be positive integers not exceeding 2147483647"}"#
                .to_string(),
        ));
    }
    Ok(DiffQuery {
        base: base as i32,
        target: target as i32,
        max_changes,
    })
}

/// The pydantic answer for a non-integer path value.
fn path_int_error(name: &str, raw: &str) -> Response {
    json(
        StatusCode::UNPROCESSABLE_ENTITY,
        serde_json::json!({
            "detail": [{
                "type": "int_parsing",
                "loc": ["path", name],
                "msg": "Input should be a valid integer, unable to parse string as an integer",
                "input": raw,
            }]
        })
        .to_string(),
    )
}

fn missing_ti(dag_id: &str, run_id: &str, task_id: &str, map_index: i32) -> String {
    serde_json::json!({
        "detail": format!(
            "The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found"
        )
    })
    .to_string()
}

fn missing_mapped_ti(dag_id: &str, run_id: &str, task_id: &str, map_index: i32) -> String {
    serde_json::json!({
        "detail": format!(
            "The Mapped Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}`, and map_index: `{map_index}` was not found"
        )
    })
    .to_string()
}

fn missing_detail(id: &str) -> String {
    serde_json::json!({
        "detail": format!("Human-in-the-loop detail does not exist for Task Instance with id {id}")
    })
    .to_string()
}

fn state_store_error(err: airflow_dags::task_state_store::Error) -> Response {
    let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
    json(status, err.body())
}

fn missing_dag_run(dag_id: &str, run_id: &str) -> String {
    serde_json::json!({
        "detail": format!("No DagRun found for dag_id='{dag_id}' run_id='{run_id}'")
    })
    .to_string()
}

/// The first `name` query value, as sent.
fn query_param<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value)
}

/// Repeated `update_mask` query values, percent-decoded.
fn urlencoded_values(query: &str, name: &str) -> Vec<String> {
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .filter(|(key, _)| *key == name)
        .map(|(_, value)| value.to_string())
        .collect()
}

fn not_allowed() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [
            (header::ALLOW, "GET"),
            (header::CONTENT_TYPE, "application/json"),
        ],
        r#"{"detail":"Method Not Allowed"}"#,
    )
        .into_response()
}

/// PATCH/POST bodies are small JSON documents; the API's largest bodies are Dag run confs.
const BODY_LIMIT: usize = crate::original::MAX_PROXY_BODY;

/// `batch_is_authorized_dag` (`base_auth_manager.py:530-538`): every Dag in the file must pass, so
/// edit on one of several Dags defined in a file cannot reparse the others.
fn all_dags_editable(dag_ids: &[String], allowed: impl Fn(&str) -> bool) -> bool {
    dag_ids.iter().all(|dag_id| allowed(dag_id))
}

fn api_error(err: airflow_dags::ApiError) -> Response {
    if let airflow_dags::ApiError::Internal(message) = &err {
        return json(
            StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(message),
        );
    }
    json(
        StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        err.body(),
    )
}

fn scope_error(err: airflow_dags::task_scope::Error) -> Response {
    let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
    json(status, err.body())
}

fn core_api_error(err: airflow_api_core::ApiError) -> Response {
    json(
        StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        err.body(),
    )
}

fn hitl_rest_body(
    bytes: &[u8],
) -> Result<(Vec<String>, serde_json::Value, Option<String>), airflow_dags::ApiError> {
    use serde_json::{Value, json};
    let body = airflow_dags::api_error::parse_body(bytes)?;
    let mut errors = Vec::new();
    let chosen_options = match body.get("chosen_options") {
        None => {
            errors.push(json!({
                "type": "missing",
                "loc": ["body", "chosen_options"],
                "msg": "Field required",
                "input": Value::Object(body.clone()),
            }));
            None
        }
        Some(Value::Array(items)) => {
            let mut chosen = Vec::new();
            for (index, item) in items.iter().enumerate() {
                if let Value::String(option) = item {
                    chosen.push(option.clone());
                } else {
                    errors.push(json!({
                        "type": "string_type",
                        "loc": ["body", "chosen_options", index],
                        "msg": "Input should be a valid string",
                        "input": item,
                    }));
                }
            }
            if items.is_empty() {
                errors.push(json!({
                    "type": "too_short",
                    "loc": ["body", "chosen_options"],
                    "msg": "List should have at least 1 item after validation, not 0",
                    "input": items,
                    "ctx": { "field_type": "List", "min_length": 1, "actual_length": 0 },
                }));
            }
            Some(chosen)
        }
        Some(value) => {
            errors.push(json!({
                "type": "list_type",
                "loc": ["body", "chosen_options"],
                "msg": "Input should be a valid list",
                "input": value,
            }));
            None
        }
    };
    let params_input = match body.get("params_input") {
        None => json!({}),
        Some(Value::Object(_)) => {
            let value = body
                .get("params_input")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if let Some(found) = airflow_api_core::ui::hitl::reserved_keys(&value, "params_input") {
                errors.push(json!({
                    "type": "value_error",
                    "loc": ["body", "params_input"],
                    "msg": format!("Value error, {found}. These keys are reserved for internal use."),
                    "input": value,
                    "ctx": { "error": {} },
                }));
            }
            value
        }
        Some(value) => {
            errors.push(json!({
                "type": "mapping_type",
                "loc": ["body", "params_input"],
                "msg": "Input should be a valid dictionary",
                "input": value,
            }));
            json!({})
        }
    };
    let request_created_at = match body.get("request_created_at") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => match chrono::DateTime::parse_from_rfc3339(text) {
            Ok(_) => Some(text.clone()),
            Err(_) => {
                errors.push(json!({
                    "type": "datetime_parsing",
                    "loc": ["body", "request_created_at"],
                    "msg": "Input should be a valid datetime",
                    "input": text,
                }));
                None
            }
        },
        Some(value) => {
            errors.push(json!({
                "type": "datetime_type",
                "loc": ["body", "request_created_at"],
                "msg": "Input should be a valid datetime",
                "input": value,
            }));
            None
        }
    };
    if !errors.is_empty() {
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    Ok((
        chosen_options.unwrap_or_default(),
        params_input,
        request_created_at,
    ))
}

fn hitl_query_scope(query: &str) -> Result<(Option<uuid::Uuid>, Option<i32>), Response> {
    use airflow_dags::query::invalid_body;
    let pairs = airflow_dags::query::pairs(query);
    let mut errors = Vec::new();
    let region_id = match airflow_dags::query::last(&pairs, "region_id") {
        None => None,
        Some(raw) => match airflow_dags::hitl::uuid_value("region_id", raw) {
            Ok(id) => Some(id),
            Err(error) => {
                errors.push(error);
                None
            }
        },
    };
    let region_index = match airflow_dags::query::last(&pairs, "region_index") {
        None => None,
        Some(raw) => match airflow_dags::hitl::int_value("region_index", raw) {
            Ok(index) => Some(index),
            Err(error) => {
                errors.push(error);
                None
            }
        },
    };
    if !errors.is_empty() {
        return Err(json(
            StatusCode::UNPROCESSABLE_ENTITY,
            invalid_body(&errors),
        ));
    }
    Ok((region_id, region_index))
}

/// `get_xcom_entry`'s `XComEntryOptionsDep`: pydantic boolean query options in declaration order,
/// keeping parsed values and any `bool_parsing` errors for the handler's dependency ordering.
fn xcom_detail_options(
    query: &str,
) -> (
    airflow_dags::XcomDetailOptions,
    Vec<airflow_dags::query::QueryParamError>,
) {
    let pairs = airflow_dags::query::pairs(query);
    let mut option_errors = Vec::new();
    let flag =
        |name: &str, option_errors: &mut Vec<airflow_dags::query::QueryParamError>| -> bool {
            match airflow_dags::query::last(&pairs, name) {
                None => false,
                Some(raw) => match airflow_dags::query::bool_value(raw) {
                    Some(value) => value,
                    None => {
                        option_errors.push(airflow_dags::query::bool_parsing(name, raw));
                        false
                    }
                },
            }
        };
    let deserialize = flag("deserialize", &mut option_errors);
    let stringify = flag("stringify", &mut option_errors);
    (
        airflow_dags::XcomDetailOptions {
            deserialize,
            stringify,
        },
        option_errors,
    )
}

/// `POST dagRuns/list` and `POST taskInstances/list` (`dag_run.py`, `task_instances.py`). FastAPI
/// decodes the JSON body before any dependency, so a bad document answers before authentication.
pub async fn handle_batch(route: &str, params: HashMap<String, String>, req: Request) -> Response {
    let task_instances = route.ends_with("/taskInstances/list");
    let json_content = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            let media = value.split(';').next().unwrap_or_default().trim();
            let media = media.to_ascii_lowercase();
            media
                .strip_prefix("application/")
                .is_some_and(|sub| sub == "json" || sub.ends_with("+json"))
        });
    let token = crate::auth::token(&req);
    let caller = crate::auth::caller(&req);
    let query = req.uri().query().unwrap_or_default().to_string();
    let Ok(bytes) = axum::body::to_bytes(req.into_body(), BODY_LIMIT).await else {
        return json(
            StatusCode::BAD_REQUEST,
            r#"{"detail":"body too large"}"#.to_string(),
        );
    };
    let body = airflow_dags::batch::read_body(&bytes, json_content);
    if let Err(error) = &body
        && error.body().contains(r#""type":"json_invalid""#)
    {
        return json(StatusCode::UNPROCESSABLE_ENTITY, error.body());
    }
    if let Some(response) = crate::auth::require(token).await {
        return response;
    }
    if task_instances {
        // `action_logging()` comes before `requires_access_dag` on this route only.
        let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
        let log_body: &[u8] = if json_content { &bytes } else { &[] };
        crate::action_log::record_parts(
            "get_task_instances_batch",
            "POST",
            &query,
            &params,
            log_body,
            user_id.as_deref(),
        )
        .await;
    }
    if let Some(response) = crate::auth::authorize(route, "POST", caller.clone(), &params).await {
        return response;
    }
    let readable = match caller_readable_dags(caller).await {
        Ok(readable) => readable,
        Err(response) => return response,
    };
    let dag_id = params.get("dag_id").map_or("", String::as_str);
    let body = match body {
        Ok(body) => body,
        Err(error) => return api_error(error),
    };
    if task_instances {
        let run_id = params.get("dag_run_id").map_or("", String::as_str);
        let list = match airflow_dags::batch::task_instance_params(dag_id, run_id, &body) {
            Ok(list) => list,
            Err(error) => return api_error(error),
        };
        return match airflow_dags::task_instances_for_scoped("~", "~", &list, readable.as_ref())
            .await
        {
            Ok(tis) => json(StatusCode::OK, tis.to_json()),
            Err(error) => api_error(error),
        };
    }
    let list = match airflow_dags::batch::dag_run_params(dag_id, &body) {
        Ok(list) => list,
        Err(error) => return api_error(error),
    };
    match airflow_dags::dag_runs_scoped("~", &list, readable.as_ref()).await {
        Ok(runs) => json(StatusCode::OK, runs.to_json()),
        Err(error) => api_error(error),
    }
}

pub async fn handle(route: &str, params: HashMap<String, String>, req: Request) -> Response {
    let (method, path) = route.split_once(' ').unwrap_or(("GET", route));

    if method != "GET"
        && method != "PUT"
        && method != "PATCH"
        && method != "POST"
        && method != "DELETE"
    {
        return not_allowed();
    }

    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    if !logs_before_auth(route)
        && let Some(response) = crate::auth::authorize(
            route,
            req.method().as_str(),
            crate::auth::caller(&req),
            &params,
        )
        .await
    {
        return response;
    }

    if route
        == "POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries"
        || route
            == "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}"
        || route
            == "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}"
    {
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let caller = crate::auth::caller(&req);
        let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
        if method == "DELETE" {
            let Some(key) = params.get("xcom_key") else {
                return json(
                    StatusCode::NOT_FOUND,
                    r#"{"error":"API route not found"}"#.to_string(),
                );
            };
            let body = crate::action_log::json_body(req).await;
            crate::action_log::record_parts(
                "delete_xcom_entry",
                "DELETE",
                &query,
                &params,
                &body,
                user_id.as_deref(),
            )
            .await;
            if let Some(response) = crate::auth::authorize(route, "DELETE", caller, &params).await {
                return response;
            }
            return match airflow_dags::xcom_write::delete(dag_id, run_id, task_id, key, &query)
                .await
            {
                Ok(()) => StatusCode::NO_CONTENT.into_response(),
                Err(err) => api_error(err),
            };
        }
        let json_content = req
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.contains("application/json"));
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        let log_body: &[u8] = if json_content { &body } else { &[] };
        if method == "POST" {
            crate::action_log::record_parts(
                "create_xcom_entry",
                "POST",
                &query,
                &params,
                log_body,
                user_id.as_deref(),
            )
            .await;
            if let Some(response) = crate::auth::authorize(route, "POST", caller, &params).await {
                return response;
            }
            return match airflow_dags::xcom_write::create(dag_id, run_id, task_id, &body).await {
                Ok(body) => json(StatusCode::CREATED, body),
                Err(airflow_dags::ApiError::Internal(message))
                    if message == airflow_dags::xcom_write::EMPTY_KEY_ERROR =>
                {
                    (StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error").into_response()
                }
                Err(err) => api_error(err),
            };
        }
        let Some(key) = params.get("xcom_key") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        crate::action_log::record_parts(
            "update_xcom_entry",
            "PATCH",
            &query,
            &params,
            log_body,
            user_id.as_deref(),
        )
        .await;
        if let Some(response) = crate::auth::authorize(route, "PATCH", caller, &params).await {
            return response;
        }
        return match airflow_dags::xcom_write::update(dag_id, run_id, task_id, key, &body).await {
            Ok(body) => json(StatusCode::OK, body),
            Err(err) => api_error(err),
        };
    }

    if route
        == "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails"
    {
        let (Some(dag_id), Some(run_id), Some(task_id), Some(raw_index)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
            params.get("map_index"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let caller = crate::auth::caller(&req);
        let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
        let json_content = req
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.contains("application/json"));
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        let log_body: &[u8] = if json_content { &body } else { &[] };
        crate::action_log::record_parts(
            "update_hitl_detail",
            "PATCH",
            &query,
            &params,
            log_body,
            user_id.as_deref(),
        )
        .await;
        let Ok(map_index) = raw_index.parse::<i32>() else {
            return path_int_error("map_index", raw_index);
        };
        let (region_id, region_index) = match hitl_query_scope(&query) {
            Ok(scope) => scope,
            Err(response) => return response,
        };
        let (chosen_options, params_input, request_created_at) = match hitl_rest_body(&body) {
            Ok(body) => body,
            Err(err) => return api_error(err),
        };
        let scope = airflow_dags::task_scope::Scope {
            map_index,
            region_id,
            region_index,
        };
        let resolved =
            match airflow_dags::task_coordinates::resolve_scope(dag_id, run_id, task_id, scope)
                .await
            {
                Ok(resolved) => resolved,
                Err(err) => return scope_error(err),
            };
        let Some(user_id) = user_id else {
            return json(
                StatusCode::UNAUTHORIZED,
                r#"{"detail":"Not authenticated"}"#.to_string(),
            );
        };
        let Some(pool) = airflow_db::pool().await else {
            return json(
                StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body("database unavailable"),
            );
        };
        let user_name = match airflow_api_core::ui::hitl::user_display_name(pool, &user_id).await {
            Ok(name) => name,
            Err(err) => return core_api_error(err),
        };
        let region_id = resolved.region_id.to_string();
        return match airflow_api_core::ui::hitl::respond_rest(
            pool,
            dag_id,
            run_id,
            task_id,
            map_index,
            Some(&region_id),
            Some(resolved.region_index),
            chosen_options,
            params_input,
            request_created_at,
            &user_id,
            &user_name,
        )
        .await
        {
            Ok(body) => json(StatusCode::OK, body),
            Err(err) => core_api_error(err),
        };
    }

    if route == "DELETE /api/v2/dags/{dag_id}" {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let caller = crate::auth::caller(&req);
        let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
        let body = crate::action_log::json_body(req).await;
        crate::action_log::record_parts(
            "delete_dag",
            "DELETE",
            &query,
            &params,
            &body,
            user_id.as_deref(),
        )
        .await;
        return match airflow_dags::delete_dag(dag_id).await {
            Ok(()) => StatusCode::NO_CONTENT.into_response(),
            Err(airflow_dags::DeleteDagError::NotFound) => json(
                StatusCode::NOT_FOUND,
                serde_json::json!({ "detail": format!("Dag with id: {dag_id} was not found") })
                    .to_string(),
            ),
            Err(airflow_dags::DeleteDagError::Database(err)) => {
                json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err))
            }
            Err(airflow_dags::DeleteDagError::RunningTaskInstances) => json(
                StatusCode::CONFLICT,
                serde_json::json!({
                    "detail": format!(
                        "Task instances of dag with id: '{dag_id}' are still running"
                    )
                })
                .to_string(),
            ),
        };
    }

    if route == "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}" {
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let scope = match airflow_dags::task_scope::parse(
            query,
            airflow_dags::task_scope::MapIndex::QueryTwice,
            &[],
        ) {
            Ok(scope) => scope,
            Err(err) => return scope_error(err),
        };
        let resolved = match airflow_dags::resolve_scope(dag_id, run_id, task_id, scope).await {
            Ok(resolved) => resolved,
            Err(err) => return scope_error(err),
        };
        return match airflow_dags::delete_task_instance_attempts(
            dag_id,
            run_id,
            task_id,
            resolved.region_index,
            resolved.region_id,
        )
        .await
        {
            Ok(true) => json(StatusCode::OK, "null".to_string()),
            Ok(false) => json(
                StatusCode::NOT_FOUND,
                serde_json::json!({
                    "detail": format!(
                        "The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}` and map_index: `{}` was not found",
                        scope.map_index
                    )
                })
                .to_string(),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route == "POST /api/v2/dags/{dag_id}/favorite"
        || route == "POST /api/v2/dags/{dag_id}/unfavorite"
    {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let Some(user) = crate::auth::user_id(&req) else {
            return json(
                StatusCode::UNAUTHORIZED,
                r#"{"detail":"Unauthorized"}"#.to_string(),
            );
        };
        let favorite = route.ends_with("/favorite");
        let query = req.uri().query().unwrap_or_default().to_string();
        let body = crate::action_log::json_body(req).await;
        crate::action_log::record_parts(
            if favorite {
                "favorite_dag"
            } else {
                "unfavorite_dag"
            },
            "POST",
            &query,
            &params,
            &body,
            Some(&user),
        )
        .await;
        return match airflow_dags::set_favorite(dag_id, &user, favorite).await {
            Ok(()) => StatusCode::NO_CONTENT.into_response(),
            Err(err) => json(
                StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                err.body(dag_id),
            ),
        };
    }

    if route == "GET /api/v2/dagWarnings" {
        let query = req.uri().query().unwrap_or_default();
        return match airflow_dags::parse_warning_params(query) {
            Ok(params) => {
                let readable = match caller_readable_dags(crate::auth::caller(&req)).await {
                    Ok(readable) => readable,
                    Err(response) => return response,
                };
                match airflow_dags::warnings_scoped(&params, readable.as_ref()).await {
                    Ok(collection) => json(StatusCode::OK, collection.to_json()),
                    Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
                }
            }
            Err(err) => json(
                StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
                err.body(),
            ),
        };
    }

    if route == "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}" {
        let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let user = crate::auth::user_id(&req);
        let body = crate::action_log::json_body(req).await;
        crate::action_log::record_parts(
            "delete_dag_run",
            "DELETE",
            &query,
            &params,
            &body,
            user.as_deref(),
        )
        .await;
        return match airflow_dags::delete_run(dag_id, run_id).await {
            Ok(()) => StatusCode::NO_CONTENT.into_response(),
            Err(airflow_dags::DeleteRunError::NotFound) => json(
                StatusCode::NOT_FOUND,
                format!(
                    r#"{{"detail":"The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"}}"#
                ),
            ),
            Err(airflow_dags::DeleteRunError::NotMutable(state)) => json(
                StatusCode::CONFLICT,
                format!(
                    r#"{{"detail":"The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` cannot be deleted in {state} state"}}"#
                ),
            ),
            Err(airflow_dags::DeleteRunError::Database(err)) => {
                json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err))
            }
        };
    }

    if route == "PATCH /api/v2/dags/{dag_id}" {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let raw_query = req.uri().query().unwrap_or_default().to_string();
        let update_mask = req.uri().query().and_then(|query| {
            let mask: Vec<String> = urlencoded_values(query, "update_mask");
            (!mask.is_empty()).then_some(mask)
        });
        let user = crate::auth::user_id(&req);
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        crate::action_log::record_parts(
            "patch_dag",
            "PATCH",
            &raw_query,
            &params,
            &body,
            user.as_deref(),
        )
        .await;
        return match airflow_dags::patch_dag(dag_id, &body, update_mask).await {
            Ok(dag) => json(StatusCode::OK, dag),
            Err(err) => api_error(err),
        };
    }

    if route == "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries"
        || route
            == "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries"
    {
        let mapped = route.contains("/{map_index}/tries");
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let parsed = if mapped {
            let raw_index = params
                .get("map_index")
                .map(String::as_str)
                .unwrap_or_default();
            airflow_dags::task_scope::parse_mapped(query, raw_index, &[])
        } else {
            airflow_dags::task_scope::parse(
                query,
                airflow_dags::task_scope::MapIndex::QueryTwice,
                &[],
            )
        };
        let scope = match parsed {
            Ok(scope) => scope,
            Err(err) => return scope_error(err),
        };
        let map_index = scope.map_index;
        let resolved = match airflow_dags::resolve_scope(dag_id, run_id, task_id, scope).await {
            Ok(resolved) => resolved,
            Err(err) => return scope_error(err),
        };
        return match airflow_dags::task_instance_tries(
            dag_id,
            run_id,
            task_id,
            resolved.region_index,
            Some(resolved.region_id),
        )
        .await
        {
            Ok(collection) if collection.total_entries == 0 => json(
                StatusCode::NOT_FOUND,
                missing_ti(dag_id, run_id, task_id, map_index),
            ),
            Ok(collection) => json(StatusCode::OK, collection.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route
        == "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}"
        || route
            == "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries/{task_try_number}"
    {
        let mapped = route.contains("/{map_index}/tries/");
        let (Some(dag_id), Some(run_id), Some(task_id), Some(raw_try)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
            params.get("task_try_number"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let mut route_errors = Vec::new();
        let task_try_number = match raw_try.parse::<i32>() {
            Ok(value) => Some(value),
            Err(_) => {
                route_errors.push(airflow_dags::query::path_int_parsing(
                    "task_try_number",
                    raw_try,
                ));
                None
            }
        };
        let query = req.uri().query().unwrap_or_default();
        let parsed = if mapped {
            let raw_index = params
                .get("map_index")
                .map(String::as_str)
                .unwrap_or_default();
            airflow_dags::task_scope::parse_mapped(query, raw_index, &route_errors)
        } else {
            airflow_dags::task_scope::parse(
                query,
                airflow_dags::task_scope::MapIndex::QueryTwice,
                &route_errors,
            )
        };
        let scope = match parsed {
            Ok(scope) => scope,
            Err(err) => return scope_error(err),
        };
        let task_try_number =
            task_try_number.expect("parsed scope only succeeds without route errors");
        let map_index = scope.map_index;
        let resolved = match airflow_dags::resolve_scope(dag_id, run_id, task_id, scope).await {
            Ok(resolved) => resolved,
            Err(err) => return scope_error(err),
        };
        return match airflow_dags::task_instance_try(
            dag_id,
            run_id,
            task_id,
            task_try_number,
            resolved.region_index,
            Some(resolved.region_id),
        )
        .await
        {
            Ok(Some(history)) => json(StatusCode::OK, history.to_json()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                format!(
                    r#"{{"detail":"The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}`, try_number: `{task_try_number}` and map_index: `{map_index}` was not found"}}"#
                ),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route == "GET /api/v2/dagSources/{dag_id}" {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let accept = req
            .headers()
            .get(header::ACCEPT)
            .and_then(|value| value.to_str().ok());
        let accept = match airflow_dags::negotiate(accept) {
            Ok(accept) => accept,
            Err(err) => return api_error(err),
        };
        let query = req.uri().query().unwrap_or_default();
        let version_number = match query_int(query, "version_number") {
            Ok(value) => value,
            Err(()) => return query_int_error(query, "version_number"),
        };
        let readable = match caller_readable_dags(crate::auth::caller(&req)).await {
            Ok(readable) => readable,
            Err(response) => return response,
        };
        return match airflow_dags::dag_source(dag_id, version_number, readable.as_ref()).await {
            Ok(source) => match accept {
                airflow_dags::Accept::Json => json(StatusCode::OK, source.to_json()),
                airflow_dags::Accept::Text => {
                    let content = source.content.unwrap_or_default();
                    let eligible = content.len() >= GZIP_MINIMUM_SIZE;
                    let mut response = (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                        content,
                    )
                        .into_response();
                    if eligible {
                        response.headers_mut().insert(
                            header::VARY,
                            "Accept-Encoding".parse().expect("static header"),
                        );
                    }
                    response
                }
            },
            Err(err) => api_error(err),
        };
    }

    if route == "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}" {
        let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let raw_query = req.uri().query().unwrap_or_default().to_string();
        let update_mask = req.uri().query().and_then(|query| {
            let mask: Vec<String> = urlencoded_values(query, "update_mask");
            (!mask.is_empty()).then_some(mask)
        });
        let user = crate::auth::user_id(&req);
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        crate::action_log::record_parts(
            "patch_dag_run",
            "PATCH",
            &raw_query,
            &params,
            &body,
            user.as_deref(),
        )
        .await;
        return match airflow_dags::patch_dag_run(
            dag_id,
            run_id,
            &body,
            update_mask,
            user.as_deref(),
        )
        .await
        {
            Ok(run) => json(StatusCode::OK, run),
            Err(err) => api_error(err),
        };
    }

    if route == "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}"
        || route
            == "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run"
        || route
            == "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run"
        || route
            == "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}"
    {
        let dry_run = route.ends_with("/dry_run");
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let raw_query = req.uri().query().unwrap_or_default().to_string();
        let caller = crate::auth::caller(&req);
        let user = caller.as_ref().and_then(|caller| caller.sub.clone());
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        if !dry_run {
            crate::action_log::record_parts(
                "patch_task_instance",
                "PATCH",
                &raw_query,
                &params,
                &body,
                user.as_deref(),
            )
            .await;
            if let Some(response) = crate::auth::authorize(route, "PATCH", caller, &params).await {
                return response;
            }
        }
        let query = raw_query.as_str();
        let map_index = match params.get("map_index") {
            Some(raw) => match raw.parse::<i32>() {
                Ok(value) => Some(value),
                Err(_) => return path_int_error("map_index", raw),
            },
            None => match query_int(query, "map_index") {
                Ok(value) => value,
                Err(()) => return query_int_error(query, "map_index"),
            },
        };
        let region_index = match query_int(query, "region_index") {
            Ok(value) => value,
            Err(()) => return query_int_error(query, "region_index"),
        };
        let region_id = query_param(query, "region_id").map(str::to_string);
        let update_mask = {
            let mask: Vec<String> = urlencoded_values(query, "update_mask");
            (!mask.is_empty()).then_some(mask)
        };
        return match airflow_dags::patch_task_instance(
            dag_id,
            run_id,
            task_id,
            &body,
            update_mask,
            map_index,
            region_id.as_deref(),
            region_index,
            user.as_deref(),
            dry_run,
        )
        .await
        {
            Ok(collection) => json(StatusCode::OK, collection),
            Err(err) => api_error(err),
        };
    }

    if route == "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}"
        || route
            == "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run"
    {
        let dry_run = route.ends_with("/dry_run");
        let (Some(dag_id), Some(run_id), Some(group_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("group_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let raw_query = req.uri().query().unwrap_or_default().to_string();
        let caller = crate::auth::caller(&req);
        let user = caller.as_ref().and_then(|caller| caller.sub.clone());
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        if !dry_run {
            crate::action_log::record_parts(
                "patch_task_group_instances",
                "PATCH",
                &raw_query,
                &params,
                &body,
                user.as_deref(),
            )
            .await;
            if let Some(response) = crate::auth::authorize(route, "PATCH", caller, &params).await {
                return response;
            }
        }
        let query = raw_query.as_str();
        let region_index = match query_int(query, "region_index") {
            Ok(value) => value,
            Err(()) => return query_int_error(query, "region_index"),
        };
        let region_id = query_param(query, "region_id").map(str::to_string);
        let update_mask = {
            let mask: Vec<String> = urlencoded_values(query, "update_mask");
            (!mask.is_empty()).then_some(mask)
        };
        return match airflow_dags::patch_task_group(
            dag_id,
            run_id,
            group_id,
            &body,
            update_mask,
            region_id.as_deref(),
            region_index,
            user.as_deref(),
            dry_run,
        )
        .await
        {
            Ok(collection) => json(StatusCode::OK, collection),
            Err(err) => api_error(err),
        };
    }

    if route == "POST /api/v2/dags/{dag_id}/clearTaskInstances" {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let raw_query = req.uri().query().unwrap_or_default().to_string();
        let caller = crate::auth::caller(&req);
        let user = caller.as_ref().and_then(|caller| caller.sub.clone());
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        crate::action_log::record_parts(
            "post_clear_task_instances",
            "POST",
            &raw_query,
            &params,
            &body,
            user.as_deref(),
        )
        .await;
        if let Some(response) = crate::auth::authorize(route, "POST", caller, &params).await {
            return response;
        }
        return match airflow_dags::clear_task_instances(dag_id, &body, user.as_deref()).await {
            Ok(collection) => json(StatusCode::OK, collection),
            Err(err) => api_error(err),
        };
    }

    if route == "POST /api/v2/dags/{dag_id}/dagRuns" {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let triggered_by = if req.headers().contains_key("referer") {
            airflow_dags::TriggeredBy::Ui
        } else {
            airflow_dags::TriggeredBy::RestApi
        };
        let raw_query = req.uri().query().unwrap_or_default().to_string();
        let caller = crate::auth::caller(&req);
        let user = caller.as_ref().and_then(|caller| caller.sub.clone());
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        crate::action_log::record_parts(
            "trigger_dag_run",
            "POST",
            &raw_query,
            &params,
            &body,
            user.as_deref(),
        )
        .await;
        // `dag_run.py:834-843`: draining edits the Dag, so it needs the Dag edit permission on top
        // of the run-create one.
        if airflow_dags::dags_write::requests_drain(&body) {
            let Some(caller) = &caller else {
                return json(
                    StatusCode::FORBIDDEN,
                    r#"{"detail":"Forbidden"}"#.to_string(),
                );
            };
            let permissions = match airflow_fab::authorize::Permissions::for_claims(caller).await {
                Ok(permissions) => permissions,
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
            };
            if !airflow_fab::authorize::authorize_dag_or_missing(
                &permissions,
                "PUT",
                Some(dag_id),
                airflow_fab::authorize::Entity::None,
            )
            .await
            {
                return json(
                    StatusCode::FORBIDDEN,
                    serde_json::json!({
                        "detail": format!("Draining requires permission to edit Dag: {dag_id}")
                    })
                    .to_string(),
                );
            }
        }
        return match airflow_dags::create_dag_run(
            dag_id,
            &body,
            triggered_by,
            airflow_dags::RunKind::Manual,
            user.as_deref(),
        )
        .await
        {
            Ok(run) => json(StatusCode::OK, run),
            Err(err) => api_error(err),
        };
    }

    if path.ends_with("dagTags") {
        let readable = match caller_readable_dags(crate::auth::caller(&req)).await {
            Ok(readable) => readable,
            Err(response) => return response,
        };
        let query = req.uri().query().unwrap_or_default();
        return match airflow_dags::dag_tags_query(query, readable.as_ref()).await {
            Ok(tags) => json(StatusCode::OK, tags.to_json()),
            Err(err) => json(
                StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                err.body(),
            ),
        };
    }

    if path.ends_with("dagBundles") {
        return match airflow_dags::bundles().await {
            Ok(bundles) => json(StatusCode::OK, bundles.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route == "GET /api/v2/dags/{dag_id}/dagVersions/diff" {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let DiffQuery {
            base,
            target,
            max_changes,
        } = match diff_query(&query) {
            Ok(parsed) => parsed,
            Err(response) => return response,
        };
        // `values_status`: the diff discloses values only to a caller who may read the Dag's code
        // (`dag_versions.py:108-112`).
        let include_values = match crate::auth::caller(&req) {
            Some(caller) => match airflow_fab::authorize::Permissions::for_claims(&caller).await {
                Ok(permissions) => airflow_fab::authorize::authorize_dag(
                    &permissions,
                    "GET",
                    Some(dag_id),
                    airflow_fab::authorize::Entity::Code,
                ),
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
            },
            None => false,
        };
        return match airflow_dags::diff(dag_id, base, target, max_changes, include_values).await {
            Ok(body) => json(StatusCode::OK, body),
            Err(airflow_dags::DiffError::NotFound(detail)) => json(
                StatusCode::NOT_FOUND,
                serde_json::json!({"detail": detail}).to_string(),
            ),
            Err(airflow_dags::DiffError::BadRequest(detail)) => json(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"detail": detail}).to_string(),
            ),
            Err(airflow_dags::DiffError::Internal(detail)) => json(
                StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(&detail),
            ),
        };
    }

    if route == "GET /api/v2/dags/{dag_id}/dagVersions/{version_number}" {
        let (Some(dag_id), Some(raw)) = (params.get("dag_id"), params.get("version_number")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let Ok(version_number) = raw.parse::<i32>() else {
            return json(
                StatusCode::UNPROCESSABLE_ENTITY,
                serde_json::json!({
                    "detail": [{
                        "type": "int_parsing",
                        "loc": ["path", "version_number"],
                        "msg": "Input should be a valid integer, unable to parse string as an integer",
                        "input": raw,
                    }]
                })
                .to_string(),
            );
        };
        return match airflow_dags::dag_versions::dag_version(dag_id, version_number).await {
            Ok(Some(version)) => json(StatusCode::OK, version.to_json()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                format!(
                    r#"{{"detail":"The DagVersion with dag_id: `{dag_id}` and version_number: `{version_number}` was not found"}}"#
                ),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route == "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links" {
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let parsed = match airflow_dags::parse_extra_links_query(&query) {
            Ok(parsed) => parsed,
            Err(err) => return api_error(err),
        };
        return match airflow_dags::extra_links(dag_id, run_id, task_id, &parsed).await {
            Ok(body) => json(StatusCode::OK, body),
            Err(err) => api_error(err),
        };
    }

    if route == "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}"
    {
        let (Some(dag_id), Some(run_id), Some(task_id), Some(raw_index)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
            params.get("map_index"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let scope = match airflow_dags::task_scope::parse_mapped(query, raw_index, &[]) {
            Ok(scope) => scope,
            Err(err) => return scope_error(err),
        };
        let map_index = scope.map_index;
        let resolved = match airflow_dags::resolve_scope(dag_id, run_id, task_id, scope).await {
            Ok(resolved) => resolved,
            Err(err) => return scope_error(err),
        };
        return match airflow_dags::task_instances::dag_task_instance(
            dag_id,
            run_id,
            task_id,
            Some(resolved.region_index),
            Some(resolved.region_id),
        )
        .await
        {
            Ok(Some(task_instance)) => json(StatusCode::OK, task_instance.to_json()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                missing_mapped_ti(dag_id, run_id, task_id, map_index),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route == "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}" {
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let scope = match airflow_dags::task_scope::parse(
            query,
            airflow_dags::task_scope::MapIndex::Ignored,
            &[],
        ) {
            Ok(scope) => scope,
            Err(err) => return scope_error(err),
        };
        let resolved = match airflow_dags::resolve_scope(dag_id, run_id, task_id, scope).await {
            Ok(resolved) => resolved,
            Err(err) => return scope_error(err),
        };
        let map_index = if resolved.region_id == airflow_dags::task_scope::SENTINEL
            && resolved.region_index == -1
        {
            None
        } else {
            Some(resolved.region_index)
        };
        // shortcut: the React UI fetches the region-less detail of a sentinel mapped task on the
        // aggregate page and expects 200; only explicit region coordinates answer the reference
        // mapped-row 404 until that UI quirk is gone.
        let mapped_404 = scope.has_explicit_region();
        return match airflow_dags::task_instances::dag_task_instance(
            dag_id,
            run_id,
            task_id,
            map_index,
            Some(resolved.region_id),
        )
        .await
        {
            Ok(Some(task_instance)) if mapped_404 && task_instance.map_index != -1 => json(
                StatusCode::NOT_FOUND,
                r#"{"detail":"Task instance is mapped, add the map_index value to the URL"}"#
                    .to_string(),
            ),
            Ok(Some(task_instance)) => json(StatusCode::OK, task_instance.to_json()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                format!(
                    r#"{{"detail":"The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}` and task_id: `{task_id}` was not found"}}"#
                ),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.contains("/tasks/{task_id}") {
        let (Some(dag_id), Some(task_id)) = (params.get("dag_id"), params.get("task_id")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        return match airflow_dags::dag_task(dag_id, task_id).await {
            Ok(Some(task)) => json(StatusCode::OK, task.to_string()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                serde_json::json!({ "detail": format!("Task with task_id: `{task_id}` not found") })
                    .to_string(),
            ),
            Err(err) => json(
                StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(&err),
            ),
        };
    }

    if path.ends_with("tasks") {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        return match airflow_dags::dag_tasks(dag_id).await {
            Ok(tasks) => json(StatusCode::OK, tasks.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("details") {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let user_id = crate::auth::user_id(&req);
        return match airflow_dags::dag_details(dag_id, user_id.as_deref()).await {
            Ok(Some(body)) => json(StatusCode::OK, body),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                serde_json::json!({
                    "detail": format!("Unable to obtain dag with id {dag_id} from session")
                })
                .to_string(),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("dagStats") {
        let query = req.uri().query().unwrap_or_default();
        let dag_ids = match airflow_dags::parse_stats_params(query) {
            Ok(dag_ids) => dag_ids,
            Err(err) => {
                let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
                return json(status, err.body());
            }
        };
        let readable = match crate::auth::caller(&req) {
            Some(caller) => match airflow_fab::authorize::Permissions::for_claims(&caller).await {
                Ok(permissions) => permissions.readable_dags(),
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
            },
            None => {
                return json(
                    StatusCode::FORBIDDEN,
                    r#"{"detail":"Forbidden"}"#.to_string(),
                );
            }
        };
        return match airflow_dags::dag_stats(dag_ids.as_deref(), readable.as_ref()).await {
            Ok(stats) => json(StatusCode::OK, stats.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("/logs/{try_number}") {
        let (Some(dag_id), Some(run_id), Some(task_id), Some(raw_try)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
            params.get("try_number"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let accept = req
            .headers()
            .get(header::ACCEPT)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let Some(ndjson) = airflow_dags::logs::wants_ndjson(accept.as_deref()) else {
            return json(
                StatusCode::NOT_ACCEPTABLE,
                airflow_dags::logs::Errors::ACCEPT.to_string(),
            );
        };
        // FastAPI solves the accept header before `TaskScopeDep` and the route's own parameters.
        let resolved =
            match airflow_dags::logs::scope(dag_id, run_id, task_id, raw_try, &query).await {
                Ok(resolved) => resolved,
                Err(err) => return scope_error(err),
            };
        return match airflow_dags::logs::read(
            dag_id,
            run_id,
            task_id,
            raw_try,
            resolved.region_index,
            Some(resolved.region_id),
            ndjson,
            &query,
        )
        .await
        {
            Ok(answer) => {
                let mut response = (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, answer.content_type)],
                    axum::body::Body::from_stream(LogChunks(answer.body)),
                )
                    .into_response();
                if let Some(token) = answer.header_token {
                    response.headers_mut().insert(
                        HeaderName::from_static("airflow-continuation-token"),
                        HeaderValue::from_str(&token).expect("continuation token is ASCII"),
                    );
                }
                response
            }
            Err((status, body)) => {
                let status =
                    StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                // The reader's 500s can carry a database error; keep it in the log.
                let body = if status == StatusCode::INTERNAL_SERVER_ERROR {
                    crate::error::body(&body)
                } else {
                    body
                };
                json(status, body)
            }
        };
    }

    if path.ends_with("/externalLogUrl/{try_number}") {
        let (Some(dag_id), Some(run_id), Some(task_id), Some(raw_try)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
            params.get("try_number"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        return match airflow_dags::logs::external(dag_id, run_id, task_id, raw_try, &query).await {
            Err((status, body)) => {
                let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST);
                let body = if status == StatusCode::INTERNAL_SERVER_ERROR {
                    crate::error::body(&body)
                } else {
                    body
                };
                json(status, body)
            }
            Ok(()) => json(
                StatusCode::INTERNAL_SERVER_ERROR,
                r#"{"detail":"unexpected external log state"}"#.to_string(),
            ),
        };
    }

    if route == "POST /api/v2/dags/{dag_id}/clearPartitions" {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let user_id = crate::auth::user_id(&req);
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        crate::action_log::record_parts(
            "clear_dag_run_partitions",
            "POST",
            &query,
            &params,
            &body,
            user_id.as_deref(),
        )
        .await;
        return match airflow_dags::clear_partitions(dag_id, &body).await {
            Ok(body) => json(StatusCode::OK, body),
            Err(err) => api_error(err),
        };
    }

    if route == "POST /api/v2/dags/{dag_id}/clearDagRuns" {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let caller = crate::auth::caller(&req);
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        // FastAPI runs `action_logging()` even when the body fails validation; the body is
        // validated twice (dependency + endpoint), so the 422 error list is doubled. An unreadable
        // JSON body fails before dependencies, so it is returned without an audit row.
        if let Err(err) = airflow_dags::validate_bulk_clear(&body) {
            if !airflow_dags::bulk_clear_body_parse_failed(&err) {
                crate::action_log::record_parts(
                    "clear_dag_runs",
                    "POST",
                    &query,
                    &params,
                    &body,
                    caller.as_ref().and_then(|caller| caller.sub.as_deref()),
                )
                .await;
            }
            return api_error(err);
        }
        // `requires_access_dag_run_clear_bulk` runs before the handler's 400s (`security.py:1141`).
        let Some(caller) = caller else {
            return json(
                StatusCode::FORBIDDEN,
                r#"{"detail":"Forbidden"}"#.to_string(),
            );
        };
        let permissions = match airflow_fab::authorize::Permissions::for_claims(&caller).await {
            Ok(permissions) => permissions,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        for entity_dag_id in airflow_dags::bulk_clear_entities(dag_id, &body) {
            if !airflow_fab::authorize::authorize_dag_or_missing(
                &permissions,
                "PUT",
                Some(&entity_dag_id),
                airflow_fab::authorize::Entity::Run,
            )
            .await
            {
                return json(
                    StatusCode::FORBIDDEN,
                    r#"{"detail":"Forbidden"}"#.to_string(),
                );
            }
        }
        crate::action_log::record_parts(
            "clear_dag_runs",
            "POST",
            &query,
            &params,
            &body,
            caller.sub.as_deref(),
        )
        .await;
        return match airflow_dags::bulk_clear(dag_id, &body, caller.sub.as_deref()).await {
            Ok(runs) => json(StatusCode::OK, runs),
            Err(err) => api_error(err),
        };
    }

    if route == "POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear" {
        let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let user_id = crate::auth::user_id(&req);
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        crate::action_log::record_parts(
            "clear_dag_run",
            "POST",
            &query,
            &params,
            &body,
            user_id.as_deref(),
        )
        .await;
        return match airflow_dags::clear_run(dag_id, run_id, &body, user_id.as_deref()).await {
            Ok(run) => json(StatusCode::OK, run),
            Err(err) => api_error(err),
        };
    }

    if route == "POST /api/v2/assets/{asset_id}/materialize" {
        let Some(raw_id) = params.get("asset_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default().to_string();
        let caller = crate::auth::caller(&req);
        let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        crate::action_log::record_parts(
            "materialize_asset",
            "POST",
            &query,
            &params,
            &body,
            user_id.as_deref(),
        )
        .await;
        let Ok(asset_id) = raw_id.parse::<i32>() else {
            return path_int_error("asset_id", raw_id);
        };
        let dag_ids = match airflow_dags::dags_write::materializing_dags(asset_id).await {
            Ok(dag_ids) => dag_ids,
            Err(err) => return api_error(err),
        };
        let dag_id = match dag_ids.as_slice() {
            [] => {
                return json(
                    StatusCode::NOT_FOUND,
                    format!(r#"{{"detail":"No Dag materializes asset with ID: {asset_id}"}}"#),
                );
            }
            [dag_id] => dag_id.clone(),
            _ => {
                return json(
                    StatusCode::CONFLICT,
                    format!(
                        r#"{{"detail":"More than one Dag materializes asset with ID: {asset_id}"}}"#
                    ),
                );
            }
        };
        let Some(caller) = caller else {
            return json(
                StatusCode::FORBIDDEN,
                r#"{"detail":"Forbidden"}"#.to_string(),
            );
        };
        let permissions = match airflow_fab::authorize::Permissions::for_claims(&caller).await {
            Ok(permissions) => permissions,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        if !airflow_fab::authorize::authorize_dag(
            &permissions,
            "POST",
            Some(&dag_id),
            airflow_fab::authorize::Entity::Run,
        ) {
            return json(
                StatusCode::FORBIDDEN,
                serde_json::json!({
                    "detail": format!(
                        "User is not authorized to trigger a run for Dag: {dag_id} that materializes this asset"
                    )
                })
                .to_string(),
            );
        }
        if airflow_dags::dags_write::requests_drain(&body)
            && !airflow_fab::authorize::authorize_dag(
                &permissions,
                "PUT",
                Some(&dag_id),
                airflow_fab::authorize::Entity::None,
            )
        {
            return json(
                StatusCode::FORBIDDEN,
                serde_json::json!({
                    "detail": format!("Draining requires permission to edit Dag: {dag_id}")
                })
                .to_string(),
            );
        }
        return match airflow_dags::create_dag_run(
            &dag_id,
            &body,
            airflow_dags::TriggeredBy::RestApi,
            airflow_dags::RunKind::AssetMaterialization,
            user_id.as_deref(),
        )
        .await
        {
            Ok(run) => json(StatusCode::OK, run),
            Err(err) => api_error(err),
        };
    }

    if route == "PUT /api/v2/parseDagFile/{file_token}" {
        let Some(token) = params.get("file_token") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let Some(secret) = airflow_config::secret("api", "secret_key") else {
            // `get_mandatory_value`: an unset or placeholder key never signs/verifies a file token.
            return json(
                StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body("[api] secret_key is not configured"),
            );
        };
        let Some(payload) = airflow_dags::parse::decode(&secret, token) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"detail":"File not found"}"#.to_string(),
            );
        };
        let Some(caller) = crate::auth::caller(&req) else {
            return json(
                StatusCode::FORBIDDEN,
                r#"{"detail":"Forbidden"}"#.to_string(),
            );
        };
        let permissions = match airflow_fab::authorize::Permissions::for_claims(&caller).await {
            Ok(permissions) => permissions,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        let Some(pool) = airflow_db::pool().await else {
            return json(
                StatusCode::INTERNAL_SERVER_ERROR,
                r#"{"detail":"database unavailable"}"#.to_string(),
            );
        };
        let dag_ids = match airflow_dags::parse::dag_ids(pool, &payload).await {
            Ok(ids) => ids,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        if dag_ids.is_empty() {
            if !permissions.has("can_read", "All Reparses") {
                return json(
                    StatusCode::FORBIDDEN,
                    r#"{"detail":"You do not have permission to reparse files with no registered Dag"}"#
                        .to_string(),
                );
            }
            match airflow_dags::parse::has_import_error(pool, &payload).await {
                Ok(true) => {}
                Ok(false) => {
                    return json(
                        StatusCode::NOT_FOUND,
                        r#"{"detail":"File not found"}"#.to_string(),
                    );
                }
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
            }
        } else if !all_dags_editable(&dag_ids, |dag_id| {
            airflow_fab::authorize::authorize_dag(
                &permissions,
                "PUT",
                Some(dag_id),
                airflow_fab::authorize::Entity::None,
            )
        }) {
            return json(
                StatusCode::FORBIDDEN,
                r#"{"detail":"Forbidden"}"#.to_string(),
            );
        }
        // `secrets_masker` redacts the token-named path parameter in the audit row.
        let mut logged = params.clone();
        if let Some(token) = logged.get_mut("file_token") {
            *token = "***".to_string();
        }
        let query = req.uri().query().unwrap_or_default().to_string();
        let body = crate::action_log::json_body(req).await;
        crate::action_log::record_parts(
            "reparse_dag_file",
            "PUT",
            &query,
            &logged,
            &body,
            caller.sub.as_deref(),
        )
        .await;
        return match airflow_dags::parse::insert(pool, &payload).await {
            Ok(()) => json(StatusCode::CREATED, "null".to_string()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("/listMapped") {
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let list_params = match airflow_dags::parse_mapped_list_params(query) {
            Ok(list_params) => list_params,
            Err(err) => {
                let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
                return json(status, err.body());
            }
        };
        return match airflow_dags::mapped_task_instances(dag_id, run_id, task_id, &list_params)
            .await
        {
            Ok(instances) => json(StatusCode::OK, instances.to_json()),
            Err(err) => api_error(err),
        };
    }

    if path.ends_with("/dependencies") && path.contains("/taskInstances/{task_id}") {
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let parsed = match params.get("map_index") {
            Some(raw) => airflow_dags::task_scope::parse_mapped(query, raw, &[]),
            None => airflow_dags::task_scope::parse(
                query,
                airflow_dags::task_scope::MapIndex::QueryTwice,
                &[],
            ),
        };
        let scope = match parsed {
            Ok(scope) => scope,
            Err(err) => return scope_error(err),
        };
        let map_index = scope.map_index;
        let resolved = match airflow_dags::resolve_scope(dag_id, run_id, task_id, scope).await {
            Ok(resolved) => resolved,
            Err(err) => return scope_error(err),
        };
        return match airflow_dags::dependencies::read(
            dag_id,
            run_id,
            task_id,
            resolved.region_index,
            Some(resolved.region_id),
        )
        .await
        {
            Ok(Some(dependencies)) => json(StatusCode::OK, dependencies.to_json()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                airflow_dags::dependencies::missing(dag_id, run_id, task_id, map_index),
            ),
            Err(err) => {
                eprintln!("airflow: internal error: {err}");
                (StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error").into_response()
            }
        };
    }

    if path.ends_with("/state-store") && path.contains("/taskInstances/{task_id}") {
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let scope = match airflow_dags::task_state_store::scope(dag_id, run_id, task_id, query) {
            Ok(scope) => scope,
            Err(err) => return state_store_error(err),
        };
        if method == "DELETE" {
            let all_map_indices = match airflow_dags::task_state_store::all_map_indices(query) {
                Ok(all) => all,
                Err(err) => return state_store_error(err),
            };
            let pool = match airflow_dags::task_state_store::db().await {
                Ok(pool) => pool,
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
            };
            match airflow_dags::task_state_store::task_instance_exists(
                pool,
                &scope,
                all_map_indices,
            )
            .await
            {
                Ok(true) => {}
                Ok(false) => {
                    return json(
                        StatusCode::NOT_FOUND,
                        airflow_dags::task_state_store::missing_task_instance(
                            &scope,
                            all_map_indices,
                        ),
                    );
                }
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
            }
            return match airflow_dags::task_state_store::clear(pool, &scope, all_map_indices).await
            {
                Ok(()) => StatusCode::NO_CONTENT.into_response(),
                Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
            };
        }
        let (limit, offset) = match airflow_dags::task_state_store::page(query) {
            Ok(page) => page,
            Err(err) => return state_store_error(err),
        };
        let pool = match airflow_dags::task_state_store::db().await {
            Ok(pool) => pool,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        return match airflow_dags::task_state_store::list(pool, &scope, limit, offset).await {
            Ok(entries) => json(StatusCode::OK, entries.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("/state-store/{*key}") {
        let (Some(dag_id), Some(run_id), Some(task_id), Some(key)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
            params.get("key"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let scope = match airflow_dags::task_state_store::scope(dag_id, run_id, task_id, query) {
            Ok(scope) => scope,
            Err(err) => return state_store_error(err),
        };
        let pool = match airflow_dags::task_state_store::db().await {
            Ok(pool) => pool,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        if method == "GET" {
            return match airflow_dags::task_state_store::get(pool, &scope, key).await {
                Ok(Some(entry)) => json(StatusCode::OK, entry.to_json()),
                Ok(None) => json(
                    StatusCode::NOT_FOUND,
                    airflow_dags::task_state_store::missing_key(key),
                ),
                Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
            };
        }
        if method == "DELETE" {
            match airflow_dags::task_state_store::task_instance_exists(pool, &scope, false).await {
                Ok(true) => {}
                Ok(false) => {
                    return json(
                        StatusCode::NOT_FOUND,
                        airflow_dags::task_state_store::missing_task_instance(&scope, false),
                    );
                }
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
            }
            return match airflow_dags::task_state_store::delete_key(pool, &scope, key).await {
                Ok(()) => StatusCode::NO_CONTENT.into_response(),
                Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
            };
        }
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        match airflow_dags::task_state_store::task_instance_exists(pool, &scope, false).await {
            Ok(true) => {}
            Ok(false) => {
                return json(
                    StatusCode::NOT_FOUND,
                    airflow_dags::task_state_store::missing_task_instance(&scope, false),
                );
            }
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        }
        if method == "PUT" {
            let (value, expiry) = match airflow_dags::task_state_store::put_body(&body) {
                Ok(body) => body,
                Err(err) => return state_store_error(err),
            };
            let expires_at = match airflow_dags::task_state_store::resolve_expiry(&expiry) {
                Ok(expires_at) => expires_at,
                Err(err) => return state_store_error(err),
            };
            return match airflow_dags::task_state_store::put(pool, &scope, key, &value, expires_at)
                .await
            {
                Ok(true) => StatusCode::NO_CONTENT.into_response(),
                Ok(false) => json(StatusCode::NOT_FOUND, missing_dag_run(dag_id, run_id)),
                Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
            };
        }
        let value = match airflow_dags::task_state_store::patch_body(&body) {
            Ok(value) => value,
            Err(err) => return state_store_error(err),
        };
        return match airflow_dags::task_state_store::patch(pool, &scope, key, &value).await {
            Ok(airflow_dags::task_state_store::Patch::Stored) => {
                json(StatusCode::OK, "null".into())
            }
            Ok(airflow_dags::task_state_store::Patch::NoKey) => json(
                StatusCode::NOT_FOUND,
                airflow_dags::task_state_store::missing_key(key),
            ),
            Ok(airflow_dags::task_state_store::Patch::NoRun) => {
                json(StatusCode::NOT_FOUND, missing_dag_run(dag_id, run_id))
            }
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("/hitlDetails") && path.contains("/taskInstances/{task_id}/{map_index}") {
        let (Some(dag_id), Some(run_id), Some(task_id), Some(raw_index)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
            params.get("map_index"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let Ok(map_index) = raw_index.parse::<i32>() else {
            return path_int_error("map_index", raw_index);
        };
        let query = req.uri().query().unwrap_or_default();
        let address = match airflow_dags::hitl::address(map_index, query) {
            Ok(address) => address,
            Err(err) => {
                let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
                return json(status, err.body());
            }
        };
        return match airflow_dags::hitl::one(dag_id, run_id, task_id, address).await {
            Ok(airflow_dags::hitl::Lookup::Found(detail)) => json(StatusCode::OK, detail.to_json()),
            Ok(airflow_dags::hitl::Lookup::NoTaskInstance) => json(
                StatusCode::NOT_FOUND,
                missing_ti(dag_id, run_id, task_id, map_index),
            ),
            Ok(airflow_dags::hitl::Lookup::NoDetail(id)) => {
                json(StatusCode::NOT_FOUND, missing_detail(&id))
            }
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("/hitlDetails/tries/{try_number}") {
        let (Some(dag_id), Some(run_id), Some(task_id), Some(raw_index), Some(raw_try)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
            params.get("map_index"),
            params.get("try_number"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let Ok(map_index) = raw_index.parse::<i32>() else {
            return path_int_error("map_index", raw_index);
        };
        let Ok(try_number) = raw_try.parse::<i32>() else {
            return path_int_error("try_number", raw_try);
        };
        let query = req.uri().query().unwrap_or_default();
        let address = match airflow_dags::hitl::address(map_index, query) {
            Ok(address) => address,
            Err(err) => {
                let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
                return json(status, err.body());
            }
        };
        return match airflow_dags::hitl::one_try(dag_id, run_id, task_id, address, try_number).await
        {
            Ok(airflow_dags::hitl::Lookup::Found(detail)) => json(StatusCode::OK, detail.to_json()),
            Ok(airflow_dags::hitl::Lookup::NoTaskInstance) => json(
                StatusCode::NOT_FOUND,
                missing_ti(dag_id, run_id, task_id, map_index),
            ),
            Ok(airflow_dags::hitl::Lookup::NoDetail(id)) => {
                json(StatusCode::NOT_FOUND, missing_detail(&id))
            }
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route == "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails" {
        let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let list_params = match airflow_dags::hitl::parse_params(query) {
            Ok(list_params) => list_params,
            Err(err) => {
                let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
                return json(status, err.body());
            }
        };
        let readable = match caller_readable_dags(crate::auth::caller(&req)).await {
            Ok(readable) => readable,
            Err(response) => return response,
        };
        return match airflow_dags::hitl::hitl_details_scoped(
            dag_id,
            run_id,
            &list_params,
            readable.as_ref(),
        )
        .await
        {
            Ok(details) => json(StatusCode::OK, details.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("taskInstances") {
        let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let list_params = match airflow_dags::parse_ti_list_params_unchecked(query) {
            Ok(list_params) => list_params,
            Err(err) => {
                let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
                return json(status, err.body());
            }
        };
        // Route body checks in declaration order, before the Dag/run lookups and sorting.
        if list_params.iteration.is_some() && list_params.loop_id.is_none() {
            return json(
                StatusCode::BAD_REQUEST,
                r#"{"detail":"iteration requires loop_id"}"#.to_string(),
            );
        }
        if list_params.loop_id.is_some() && (dag_id == "~" || run_id == "~") {
            return json(
                StatusCode::BAD_REQUEST,
                r#"{"detail":"loop_id requires a specific Dag run"}"#.to_string(),
            );
        }
        if list_params.region_index.is_some() && list_params.region_id.is_none() {
            return json(
                StatusCode::BAD_REQUEST,
                r#"{"detail":"region_index requires region_id"}"#.to_string(),
            );
        }
        // `DagRunDep`: a concrete run answers 404 when absent; `~` skips both the lookup and the
        // filter. A run id requires a concrete dag id (`task_instances.py:709-720`).
        if run_id != "~" {
            if dag_id == "~" {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"dag_id is required when dag_run_id is specified"}"#.to_string(),
                );
            }
            match airflow_dags::dag_run(dag_id, run_id).await {
                Ok(None) => {
                    return json(
                        StatusCode::NOT_FOUND,
                        format!(
                            r#"{{"detail":"DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"}}"#
                        ),
                    );
                }
                Ok(Some(_)) => {}
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
            }
        }
        // `QueryTaskInstanceTaskGroupFilter.to_orm` raises `ValueError` when no concrete Dag was
        // resolved; Starlette answers its plain 500 body instead of the JSON internal error.
        if dag_id == "~" && list_params.task_group_id.is_some() {
            return (StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error").into_response();
        }
        if dag_id != "~" {
            match airflow_dags::has_serialized_dag(dag_id).await {
                Ok(true) => {}
                Ok(false) => {
                    return json(
                        StatusCode::NOT_FOUND,
                        format!(r#"{{"detail":"The Dag with ID: `{dag_id}` was not found"}}"#),
                    );
                }
                Err(err) => {
                    return json(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        crate::error::body(err.to_string()),
                    );
                }
            }
        }
        let readable = match caller_readable_dags(crate::auth::caller(&req)).await {
            Ok(readable) => readable,
            Err(response) => return response,
        };
        return match airflow_dags::task_instances_for_scoped(
            dag_id,
            run_id,
            &list_params,
            readable.as_ref(),
        )
        .await
        {
            Ok(instances) => json(StatusCode::OK, instances.to_json()),
            Err(err) => api_error(err),
        };
    }

    if route.starts_with(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/",
    ) {
        let (Some(dag_id), Some(run_id), Some(task_id), Some(key)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
            params.get("xcom_key"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let (options, option_errors) = xcom_detail_options(query);
        // FastAPI validates `TaskScopeDep` first: a pydantic array is combined with the option
        // errors, while the dependency's own 400/422 runs before options validation.
        let scope = match airflow_dags::task_scope::parse(
            query,
            airflow_dags::task_scope::MapIndex::Query,
            &[],
        ) {
            Err(err) if err.is_query_validation() => {
                let err = airflow_dags::task_scope::parse(
                    query,
                    airflow_dags::task_scope::MapIndex::Query,
                    &option_errors,
                )
                .expect_err("scope field validation still fails");
                return scope_error(err);
            }
            Err(err) => return scope_error(err),
            Ok(scope) => scope,
        };
        let resolved = match airflow_dags::resolve_scope(dag_id, run_id, task_id, scope).await {
            Ok(resolved) => resolved,
            Err(err) => return scope_error(err),
        };
        if !option_errors.is_empty() {
            return json(
                StatusCode::UNPROCESSABLE_ENTITY,
                airflow_dags::query::invalid_body(&option_errors),
            );
        }
        return match airflow_dags::xcom_detail_scoped(
            dag_id,
            run_id,
            task_id,
            key,
            resolved.region_id,
            resolved.region_index,
            options,
        )
        .await
        {
            Ok(Some(detail)) => json(StatusCode::OK, detail.to_json()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                serde_json::json!({ "detail": format!("XCom entry with key: `{key}` not found") })
                    .to_string(),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("xcomEntries") {
        let (Some(dag_id), Some(run_id), Some(task_id)) = (
            params.get("dag_id"),
            params.get("dag_run_id"),
            params.get("task_id"),
        ) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let list_params = match airflow_dags::parse_xcom_params(query) {
            Ok(list_params) => list_params,
            Err(err) => {
                let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
                return json(status, err.body());
            }
        };
        let readable = match caller_readable_dags(crate::auth::caller(&req)).await {
            Ok(readable) => readable,
            Err(response) => return response,
        };
        return match airflow_dags::xcom_entries_scoped(
            dag_id,
            run_id,
            task_id,
            &list_params,
            readable.as_ref(),
        )
        .await
        {
            Ok(entries) => json(StatusCode::OK, entries.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("dagRuns") {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let list_params = match airflow_dags::parse_run_params_unchecked(query) {
            Ok(list_params) => list_params,
            Err(err) => {
                let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
                return json(status, err.body());
            }
        };
        if dag_id != "~" {
            match airflow_dags::has_serialized_dag(dag_id).await {
                Ok(true) => {}
                Ok(false) => {
                    return json(
                        StatusCode::NOT_FOUND,
                        format!(r#"{{"detail":"The Dag with ID: `{dag_id}` was not found"}}"#),
                    );
                }
                Err(err) => {
                    return json(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        crate::error::body(err.to_string()),
                    );
                }
            }
        }
        let readable = match caller_readable_dags(crate::auth::caller(&req)).await {
            Ok(readable) => readable,
            Err(response) => return response,
        };
        return match airflow_dags::dag_runs_scoped(dag_id, &list_params, readable.as_ref()).await {
            Ok(runs) => json(StatusCode::OK, runs.to_json()),
            Err(err) => api_error(err),
        };
    }

    if route == "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait" {
        let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        return dag_run_wait_response(
            dag_id,
            run_id,
            req.uri().query().unwrap_or_default(),
            crate::auth::caller(&req),
        )
        .await;
    }

    if path.contains("/dagRuns/{dag_run_id}") {
        let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        return match airflow_dags::dag_run(dag_id, run_id).await {
            Ok(Some(run)) => json(StatusCode::OK, run.to_json()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                format!(
                    r#"{{"detail":"The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"}}"#
                ),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if path.ends_with("dagVersions") {
        let Some(dag_id) = params.get("dag_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let query = req.uri().query().unwrap_or_default();
        let list_params = match airflow_dags::parse_version_params(query) {
            Ok(list_params) => list_params,
            Err(err) => {
                let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
                return json(status, err.body());
            }
        };
        if dag_id != "~" {
            match airflow_dags::dag_exists::serialized_dag_exists(dag_id).await {
                Ok(true) => {}
                Ok(false) => {
                    return json(
                        StatusCode::NOT_FOUND,
                        serde_json::json!({
                            "detail": format!("The Dag with ID: `{dag_id}` was not found")
                        })
                        .to_string(),
                    );
                }
                Err(err) => return api_error(err),
            }
        }
        let readable = match caller_readable_dags(crate::auth::caller(&req)).await {
            Ok(readable) => readable,
            Err(response) => return response,
        };
        return match airflow_dags::dag_versions_scoped(dag_id, &list_params, readable.as_ref())
            .await
        {
            Ok(versions) => json(StatusCode::OK, versions.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if let Some(dag_id) = params.get("dag_id") {
        return match airflow_dags::get_dag(dag_id).await {
            Ok(Some(dag)) => json(StatusCode::OK, dag.to_json()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                serde_json::json!({ "detail": format!("The Dag with ID: `{dag_id}` was not found") })
                    .to_string(),
            ),
            Err(err) => json(
                StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(&err),
            ),
        };
    }

    let query = req.uri().query().unwrap_or_default();
    let params = match airflow_api_core::dags::parse_list_query(query) {
        Ok(params) => params,
        Err(err) => {
            let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
            return json(status, err.body());
        }
    };

    let readable = match caller_readable_dags(crate::auth::caller(&req)).await {
        Ok(readable) => readable,
        Err(response) => return response,
    };
    let user_id = crate::auth::user_id(&req);
    match airflow_api_core::dags::list_query(&params, user_id.as_deref(), readable.as_ref()).await {
        Ok(dags) => json(StatusCode::OK, dags.to_json()),
        Err(err) => json(
            StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            err.body(),
        ),
    }
}

/// Python's `float()` spellings that Rust's parser also takes; FastAPI validates `interval` with
/// pydantic before the handler runs.
fn wait_query_float(raw: &str) -> Option<f64> {
    raw.parse::<f64>().ok()
}

/// The pydantic answer for a bad `interval` (`float_parsing` / `greater_than`).
fn wait_interval_error(
    kind: &str,
    msg: &str,
    input: serde_json::Value,
    gt: Option<f64>,
) -> Response {
    let mut item = serde_json::json!({
        "type": kind,
        "loc": ["query", "interval"],
        "msg": msg,
        "input": input,
    });
    if let Some(gt) = gt {
        item["ctx"] = serde_json::json!({ "gt": gt });
    }
    json(
        StatusCode::UNPROCESSABLE_ENTITY,
        serde_json::json!({ "detail": [item] }).to_string(),
    )
}

/// `GET …/dagRuns/{dag_run_id}/wait` (`routes/public/dag_run.py:878-953`,
/// `services/public/dag_run.py:258-361`): the experimental NDJSON long poll. Validation and the
/// XCom authorization run before the run lookup; the stream then repeats the state every
/// `interval` seconds until the run finishes.
async fn dag_run_wait_response(
    dag_id: &str,
    run_id: &str,
    query: &str,
    caller: Option<airflow_auth::Claims>,
) -> Response {
    let Some(raw_interval) = query_param(query, "interval") else {
        return wait_interval_error("missing", "Field required", serde_json::Value::Null, None);
    };
    let Some(interval) = wait_query_float(raw_interval) else {
        return wait_interval_error(
            "float_parsing",
            "Input should be a valid number, unable to parse string as a number",
            serde_json::json!(raw_interval),
            None,
        );
    };
    if interval.is_nan() || interval <= 0.0 {
        return wait_interval_error(
            "greater_than",
            "Input should be greater than 0",
            serde_json::json!(raw_interval),
            Some(0.0),
        );
    }
    // `asyncio.sleep` with a non-finite interval never yields another line; a day-long cap keeps
    // the timer finite.
    let interval = interval.min(86_400.0);

    let values = urlencoded_values(query, "result");
    let result_task_ids = (!values.is_empty()).then_some(values);
    if result_task_ids.is_some() {
        let Some(caller) = &caller else {
            return json(
                StatusCode::FORBIDDEN,
                r#"{"detail":"Forbidden"}"#.to_string(),
            );
        };
        match airflow_fab::authorize::Permissions::for_claims(caller).await {
            Ok(permissions) => {
                if !permissions.has("can_read", "XComs") {
                    return json(
                        StatusCode::FORBIDDEN,
                        r#"{"detail":"User is not authorized to read XCom data for this Dag"}"#
                            .to_string(),
                    );
                }
            }
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        }
    }

    match airflow_dags::dag_run(dag_id, run_id).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return json(
                StatusCode::NOT_FOUND,
                format!(
                    r#"{{"detail":"The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"}}"#
                ),
            );
        }
        Err(err) => {
            return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
        }
    }

    let (sender, receiver) = tokio::sync::mpsc::channel::<axum::body::Bytes>(4);
    let dag_id = dag_id.to_string();
    let run_id = run_id.to_string();
    tokio::spawn(async move {
        loop {
            match airflow_dags::wait_line(&dag_id, &run_id, result_task_ids.as_deref()).await {
                Ok(Some(line)) => {
                    if sender
                        .send(axum::body::Bytes::from(format!("{}\n", line.text)))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    if line.finished {
                        break;
                    }
                }
                _ => break,
            }
            tokio::time::sleep(std::time::Duration::from_secs_f64(interval)).await;
        }
    });
    let mut response = Response::new(axum::body::Body::from_stream(WaitStream(receiver)));
    response.headers_mut().insert(
        header::VARY,
        "Accept-Encoding".parse().expect("static header"),
    );
    response
}

/// The body half of the wait poller; the spawned task owns the database loop.
struct WaitStream(tokio::sync::mpsc::Receiver<axum::body::Bytes>);

impl futures_core::Stream for WaitStream {
    type Item = Result<axum::body::Bytes, std::convert::Infallible>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.get_mut().0.poll_recv(cx).map(|line| line.map(Ok))
    }
}

/// A task log body; an error cuts the response short instead of ending it cleanly.
struct LogChunks(airflow_dags::logs::Body);

impl futures_core::Stream for LogChunks {
    type Item = std::io::Result<String>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.get_mut().0.poll_recv(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reparse_requires_every_dag_in_the_file() {
        let dags = vec!["a".to_string(), "b".to_string()];
        assert!(!all_dags_editable(&dags, |dag_id| dag_id == "a"));
        assert!(all_dags_editable(&dags, |_| true));
        assert!(all_dags_editable(&[], |_| false));
    }

    #[test]
    fn xcom_detail_options_collect_scope_then_option_errors() {
        let query = "map_index=x&deserialize=bogus&stringify=bogus";
        let (_, option_errors) = xcom_detail_options(query);
        assert_eq!(option_errors.len(), 2);
        let scope_err =
            airflow_dags::task_scope::parse(query, airflow_dags::task_scope::MapIndex::Query, &[])
                .expect_err("scope validation fails");
        assert!(scope_err.is_query_validation());
        let err = airflow_dags::task_scope::parse(
            query,
            airflow_dags::task_scope::MapIndex::Query,
            &option_errors,
        )
        .expect_err("all invalid parameters are reported");
        assert_eq!(err.status(), 422);
        let body: serde_json::Value = serde_json::from_str(&err.body()).expect("JSON body");
        let fields: Vec<&str> = body["detail"]
            .as_array()
            .expect("detail array")
            .iter()
            .map(|error| error["loc"][1].as_str().expect("query field"))
            .collect();
        assert_eq!(fields, vec!["map_index", "deserialize", "stringify"]);

        let (options, option_errors) =
            xcom_detail_options("deserialize=false&deserialize=true&stringify=off");
        assert!(option_errors.is_empty());
        assert_eq!(
            options,
            airflow_dags::XcomDetailOptions {
                deserialize: true,
                stringify: false,
            }
        );

        let (_, bare_errors) = xcom_detail_options("deserialize");
        assert_eq!(bare_errors.len(), 1);
        let bare = airflow_dags::query::invalid_body(&bare_errors);
        let body: serde_json::Value = serde_json::from_str(&bare).expect("JSON body");
        assert_eq!(body["detail"][0]["type"], "bool_parsing");
        assert_eq!(body["detail"][0]["input"], "");

        let below = airflow_dags::task_scope::parse(
            "map_index=-2",
            airflow_dags::task_scope::MapIndex::Query,
            &[],
        )
        .expect_err("below -1");
        assert!(!below.is_query_validation());
        assert_eq!(
            below.body(),
            r#"{"detail":"map_index must be greater than or equal to -1"}"#
        );
        let unpaired = airflow_dags::task_scope::parse(
            "region_index=3",
            airflow_dags::task_scope::MapIndex::Query,
            &[],
        )
        .expect_err("region_index needs region_id");
        assert!(!unpaired.is_query_validation());
        assert_eq!(unpaired.status(), 400);
        assert_eq!(
            unpaired.body(),
            r#"{"detail":"region_index requires region_id"}"#
        );
    }

    #[test]
    fn hitl_rest_body_matches_the_payload_model() {
        let (chosen, params, created) = hitl_rest_body(
            br#"{"chosen_options":["Approve"],"params_input":{"note":"x"},"ignored":1}"#,
        )
        .expect("valid body");
        assert_eq!(chosen, vec!["Approve"]);
        assert_eq!(params, serde_json::json!({"note": "x"}));
        assert_eq!(created, None);

        let err = hitl_rest_body(br#"{"chosen_options":[]}"#).expect_err("empty");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("too_short"));

        let err = hitl_rest_body(br#"{"chosen_options":["Approve"],"params_input":{"__var":1}}"#)
            .expect_err("reserved");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("params_input contains reserved"));

        assert!(hitl_rest_body(br#"{"chosen_options":["Approve"],"request_created_at":"2026-01-15T11:56:20+00:00"}"#)
            .is_ok());
        assert!(
            hitl_rest_body(
                br#"{"chosen_options":["Approve"],"request_created_at":"2026-01-15T11:56:20"}"#
            )
            .is_err()
        );
    }
}
