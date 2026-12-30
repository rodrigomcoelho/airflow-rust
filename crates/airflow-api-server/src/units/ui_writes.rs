//! Bridge from the Dioxus `/ui/api/*` single-resource writes to the native REST routes.
//!
//! Under `SimpleAuthManager` + `core.multi_team` the Rust UI server functions would bypass the
//! REST team gate, validation order and `action_log` rows. These routes are served in-process by
//! translating the Dioxus args (query/path params plus a `{"body": …}` / `{"request": …}` envelope)
//! into the equivalent `/api/v2` request and dispatching it through [`super::router`], so the REST
//! handler remains the single owner of authorization, validation, team checks and auditing.
//!
//! FAB + `multi_team` and non-`multi_team` deployments never enter this bridge: they keep the
//! existing server functions (or reference proxy) byte for byte.

use std::collections::HashMap;

use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};

use super::Original;

/// The body cap the REST handlers and the Dioxus bridge already enforce.
const BODY_LIMIT: usize = crate::original::MAX_PROXY_BODY;

/// Every Dioxus write route in the bridge, matched against raw path segments.
pub(crate) const WRITE_ROUTES: &[(&str, &str)] = &[
    ("PATCH", "/ui/api/dags"),
    ("DELETE", "/ui/api/dags"),
    ("POST", "/ui/api/dags/favorite"),
    ("POST", "/ui/api/dags/unfavorite"),
    ("POST", "/ui/api/dags/dag_runs"),
    ("POST", "/ui/api/dags/parse"),
    ("PATCH", "/ui/api/detail/dag/{dag_id}"),
    ("POST", "/ui/api/detail/dag/{dag_id}/runs"),
    ("POST", "/ui/api/dag_runs/patch"),
    ("POST", "/ui/api/dag_runs/bulk"),
    ("POST", "/ui/api/dag_runs/clear"),
    ("POST", "/ui/api/task_instances/patch"),
    ("POST", "/ui/api/task_instances/bulk"),
    ("POST", "/ui/api/task_instances/clear"),
    ("POST", "/ui/api/required_actions/respond"),
    ("POST", "/ui/api/variables"),
    ("DELETE", "/ui/api/variables"),
    ("PATCH", "/ui/api/variables"),
    ("PATCH", "/ui/api/variables/bulk"),
    ("POST", "/ui/api/task_instance/xcom/create"),
    ("POST", "/ui/api/task_instance/xcom/update"),
    ("POST", "/ui/api/task_instance/xcom/delete"),
    ("POST", "/ui/api/task_instance/state_store/set"),
    ("POST", "/ui/api/task_instance/state_store/delete"),
    ("POST", "/ui/api/connections"),
    ("PATCH", "/ui/api/connections"),
    ("DELETE", "/ui/api/connections"),
    ("POST", "/ui/api/connections/bulk_delete"),
    ("POST", "/ui/api/connections/test"),
    ("POST", "/ui/api/pools"),
    ("PATCH", "/ui/api/pools"),
    ("DELETE", "/ui/api/pools"),
    ("PUT", "/ui/api/assets/state-store"),
    ("DELETE", "/ui/api/assets/state-store"),
    ("POST", "/ui/api/assets/events"),
    ("POST", "/ui/api/assets/materialize"),
    ("POST", "/ui/api/backfills"),
    ("POST", "/ui/api/backfills/dry_run"),
    ("PUT", "/ui/api/backfills/{backfill_id}/pause"),
    ("PUT", "/ui/api/backfills/{backfill_id}/unpause"),
    ("PUT", "/ui/api/backfills/{backfill_id}/cancel"),
];

/// Whether `(method, path)` is one of the bridged UI writes.
pub(crate) fn is_write_route(method: &str, path: &str) -> bool {
    route_pattern(method, path).is_some()
}

fn route_pattern(method: &str, path: &str) -> Option<&'static str> {
    WRITE_ROUTES
        .iter()
        .find(|(expected, pattern)| *expected == method && super::path_matches(pattern, path))
        .map(|(_, pattern)| *pattern)
}

struct Mapped {
    method: &'static str,
    path: String,
    query: String,
    body: Vec<u8>,
    trigger: bool,
}

/// Intercept a bridged UI write and answer it from the REST router. `Err(request)` means the
/// request is not a bridged write (or not in Simple + multi_team + rust UI mode).
pub(crate) async fn dispatch(original: Original, req: Request) -> Result<Response, Box<Request>> {
    if !super::airflow_ui::mode().is_rust() {
        return Err(Box::new(req));
    }
    let req = if super::simple_auth::multi_team_enabled() {
        req
    } else {
        only_the_reference_answers(req).await?
    };
    let method = req.method().as_str().to_string();
    let path = req.uri().path().to_string();
    let Some(pattern) = route_pattern(&method, &path) else {
        return Err(Box::new(req));
    };
    if !::airflow_ui::data::auth::same_origin(req.headers()) {
        return Ok(error_response(StatusCode::FORBIDDEN, "Forbidden"));
    }
    let token = crate::auth::token(&req);
    let params = super::path_params(pattern, &path);
    let query = req.uri().query().unwrap_or_default().to_string();
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(_) => {
            if let Some(auth) = crate::auth::require(token.clone()).await {
                return Ok(error_from_rest(auth).await);
            }
            return Ok(error_response(StatusCode::BAD_REQUEST, "body too large"));
        }
    };
    let mapped = if pattern == "/ui/api/task_instances/clear" {
        match map_task_instance_clear(&bytes) {
            Ok(mapped) => mapped,
            Err(response) => {
                if let Some(auth) = crate::auth::require(token).await {
                    return Ok(error_from_rest(auth).await);
                }
                return Ok(response);
            }
        }
    } else {
        match map_write(&method, pattern, &params, &query, &bytes).await {
            Ok(mapped) => vec![mapped],
            Err(response) => {
                // A body the UI envelope cannot parse still has to answer the REST auth failure first.
                if let Some(auth) = crate::auth::require(token).await {
                    return Ok(error_from_rest(auth).await);
                }
                return Ok(response);
            }
        }
    };
    let sequence = pattern == "/ui/api/task_instances/clear";
    let mut merged_instances: Vec<Value> = Vec::new();
    let total = mapped.len();
    use tower::ServiceExt;
    for (index, mapped) in mapped.into_iter().enumerate() {
        let uri = if mapped.query.is_empty() {
            mapped.path
        } else {
            format!("{}?{}", mapped.path, mapped.query)
        };
        let mut builder = Request::builder().method(mapped.method).uri(uri);
        {
            let headers = builder.headers_mut().expect("request builder headers");
            for name in [header::AUTHORIZATION, header::COOKIE] {
                for value in parts.headers.get_all(&name) {
                    headers.append(name.clone(), value.clone());
                }
            }
            if !mapped.body.is_empty() {
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
            }
            if mapped.trigger {
                // `POST /dags/{dag_id}/dagRuns` records `triggered_by=UI` when a referer is present.
                headers.insert(
                    header::REFERER,
                    HeaderValue::from_static("http://airflow-ui/"),
                );
            }
        }
        let rest_req = builder
            .body(Body::from(mapped.body))
            .expect("mapped REST request is valid");
        let response = match super::router()
            .with_state(original.clone())
            .oneshot(rest_req)
            .await
        {
            Ok(response) => response,
            Err(never) => match never {},
        };
        if !response.status().is_success() {
            return Ok(error_from_rest(response).await);
        }
        if sequence {
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap_or_default();
            let parsed: Value = match serde_json::from_slice(&body) {
                Ok(parsed) => parsed,
                Err(_) => {
                    return Ok(error_response(
                        StatusCode::BAD_GATEWAY,
                        "Invalid response from REST",
                    ));
                }
            };
            if let Some(items) = parsed.get("task_instances").and_then(Value::as_array) {
                merged_instances.extend(items.iter().cloned());
            }
        } else if index + 1 == total {
            return Ok(response);
        }
    }
    if sequence {
        let mut body = Map::new();
        let count = merged_instances.len() as i64;
        body.insert("task_instances".to_string(), Value::Array(merged_instances));
        body.insert("total_entries".to_string(), json!(count));
        body.insert("total_entries_limit".to_string(), Value::Null);
        body.insert("next_cursor".to_string(), Value::Null);
        body.insert("previous_cursor".to_string(), Value::Null);
        return Ok((
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            Value::Object(body).to_string(),
        )
            .into_response());
    }
    Ok(error_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        "empty mapped request",
    ))
}

/// Without multi_team the server functions answer themselves. `Ok` hands back a clear or state
/// patch they would refuse with 501, for the REST route to send to the reference; the check writes
/// nothing, and covers every run of the request before the first one is changed.
async fn only_the_reference_answers(req: Request) -> Result<Request, Box<Request>> {
    let pattern = route_pattern(req.method().as_str(), req.uri().path());
    let Some(
        pattern @ ("/ui/api/dag_runs/clear"
        | "/ui/api/task_instances/clear"
        | "/ui/api/task_instances/patch"),
    ) = pattern
    else {
        return Err(Box::new(req));
    };
    // Read up front: the request body is not `Sync`.
    let token = crate::auth::token(&req);
    if !::airflow_ui::data::auth::same_origin(req.headers())
        || crate::auth::require(token).await.is_some()
    {
        return Err(Box::new(req));
    }
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, BODY_LIMIT).await else {
        return Err(Box::new(Request::from_parts(parts, Body::empty())));
    };
    let needed = needs_reference(pattern, &bytes).await;
    let req = Request::from_parts(parts, Body::from(bytes));
    if needed { Ok(req) } else { Err(Box::new(req)) }
}

/// An unreadable request or a failed check stays native, which reports its own error.
async fn needs_reference(pattern: &str, bytes: &[u8]) -> bool {
    let clears: Vec<(String, Vec<u8>)> = match pattern {
        "/ui/api/task_instances/patch" => {
            let Ok(patch) = map_write("POST", pattern, &HashMap::new(), "", bytes).await else {
                return false;
            };
            let params = super::path_params(
                "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
                &patch.path,
            );
            return ::airflow_dags::patch_needs_proxy(
                &params["dag_id"],
                &params["dag_run_id"],
                &patch.body,
                false,
            )
            .await
            .unwrap_or(false);
        }
        "/ui/api/task_instances/clear" => map_task_instance_clear(bytes)
            .unwrap_or_default()
            .into_iter()
            .map(|clear| {
                let params =
                    super::path_params("/api/v2/dags/{dag_id}/clearTaskInstances", &clear.path);
                (params["dag_id"].clone(), clear.body)
            })
            .collect(),
        _ => dag_run_clears(bytes),
    };
    for (dag_id, body) in clears {
        if ::airflow_dags::clear_task_instances_needs_proxy(&dag_id, &body)
            .await
            .unwrap_or(false)
        {
            return true;
        }
    }
    false
}

/// The `(dag_id, clear body)` the server function builds for each run of a Dag run clear
/// (`airflow_api_core::ui::runs::clear_dag_runs`).
fn dag_run_clears(bytes: &[u8]) -> Vec<(String, Vec<u8>)> {
    let Ok(request) = wrapped_value(bytes, "request") else {
        return Vec::new();
    };
    let Some(runs) = request["dag_runs"].as_array() else {
        return Vec::new();
    };
    runs.iter()
        .filter_map(|run| {
            let body = json!({
                "dry_run": request["dry_run"],
                "only_failed": request["only_failed"].as_bool().unwrap_or(false),
                "dag_run_id": run["dag_run_id"].as_str()?,
                "run_on_latest_version": request["run_on_latest_version"],
            });
            Some((run["dag_id"].as_str()?.to_string(), json_bytes(&body)))
        })
        .collect()
}

fn error_response(status: StatusCode, message: &str) -> Response {
    let body = json!({"message": message, "code": status.as_u16()}).to_string();
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

async fn error_from_rest(response: Response) -> Response {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    let message = match serde_json::from_slice::<Value>(&bytes) {
        Ok(value) => match value.get("detail") {
            Some(Value::String(text)) => text.clone(),
            Some(detail) => detail.to_string(),
            None => String::from_utf8_lossy(&bytes).into_owned(),
        },
        Err(_) => String::from_utf8_lossy(&bytes).into_owned(),
    };
    error_response(status, &message)
}

fn invalid_body() -> Response {
    error_response(StatusCode::BAD_REQUEST, "Invalid request body")
}

fn encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn encode_pairs(pairs: &[(&str, String)]) -> String {
    let mut serializer = form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        serializer.append_pair(key, value);
    }
    serializer.finish()
}

fn last_query_value(query: &str, name: &str) -> Option<String> {
    form_urlencoded::parse(query.as_bytes())
        .filter(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
        .last()
}

fn json_bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_default()
}

fn parse_root(bytes: &[u8]) -> Result<Map<String, Value>, Response> {
    match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Object(map)) => Ok(map),
        _ => Err(invalid_body()),
    }
}

/// The Dioxus server-function body envelope: one named param serialized as `{name: value}`.
fn wrapped_value(bytes: &[u8], key: &str) -> Result<Value, Response> {
    let mut root = parse_root(bytes)?;
    root.remove(key).ok_or_else(invalid_body)
}

fn wrapped_object(bytes: &[u8], key: &str) -> Result<Map<String, Value>, Response> {
    match wrapped_value(bytes, key)? {
        Value::Object(map) => Ok(map),
        _ => Err(invalid_body()),
    }
}

fn required_string(map: &Map<String, Value>, name: &str) -> Result<String, Response> {
    map.get(name)
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(invalid_body)
}

fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn map_index_text(map: &Map<String, Value>) -> String {
    map.get("map_index")
        .map(scalar_text)
        .unwrap_or_else(|| "-1".to_string())
}

fn required_query(query: &str, name: &str) -> Result<String, Response> {
    last_query_value(query, name).ok_or_else(invalid_body)
}

fn string_list(value: Option<&Value>) -> Result<Vec<String>, Response> {
    match value {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| item.as_str().map(str::to_string).ok_or_else(invalid_body))
            .collect(),
        Some(_) => Err(invalid_body()),
    }
}

async fn map_write(
    method: &str,
    pattern: &str,
    params: &HashMap<String, String>,
    query: &str,
    bytes: &[u8],
) -> Result<Mapped, Response> {
    let param = |name: &str| -> Result<String, Response> {
        params
            .get(name)
            .map(|value| encode(value))
            .ok_or_else(invalid_body)
    };
    match (method, pattern) {
        ("PATCH", "/ui/api/dags") => {
            let dag_id = encode(&required_query(query, "dag_id")?);
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "PATCH",
                path: format!("/api/v2/dags/{dag_id}"),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("DELETE", "/ui/api/dags") => {
            let dag_id = encode(&required_query(query, "dag_id")?);
            Ok(Mapped {
                method: "DELETE",
                path: format!("/api/v2/dags/{dag_id}"),
                query: String::new(),
                body: Vec::new(),
                trigger: false,
            })
        }
        ("POST", "/ui/api/dags/favorite") | ("POST", "/ui/api/dags/unfavorite") => {
            let dag_id = encode(&required_query(query, "dag_id")?);
            let action = if pattern.ends_with("/favorite") {
                "favorite"
            } else {
                "unfavorite"
            };
            Ok(Mapped {
                method: "POST",
                path: format!("/api/v2/dags/{dag_id}/{action}"),
                query: String::new(),
                body: Vec::new(),
                trigger: false,
            })
        }
        ("POST", "/ui/api/dags/dag_runs") => {
            let dag_id = encode(&required_query(query, "dag_id")?);
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "POST",
                path: format!("/api/v2/dags/{dag_id}/dagRuns"),
                query: String::new(),
                body: json_bytes(&body),
                trigger: true,
            })
        }
        ("POST", "/ui/api/dags/parse") => {
            let token = encode(&required_query(query, "file_token")?);
            Ok(Mapped {
                method: "PUT",
                path: format!("/api/v2/parseDagFile/{token}"),
                query: String::new(),
                body: Vec::new(),
                trigger: false,
            })
        }
        ("PATCH", "/ui/api/detail/dag/{dag_id}") => {
            let dag_id = param("dag_id")?;
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "PATCH",
                path: format!("/api/v2/dags/{dag_id}"),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("POST", "/ui/api/detail/dag/{dag_id}/runs") => {
            let dag_id = param("dag_id")?;
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "POST",
                path: format!("/api/v2/dags/{dag_id}/dagRuns"),
                query: String::new(),
                body: json_bytes(&body),
                trigger: true,
            })
        }
        ("POST", "/ui/api/dag_runs/patch") => {
            let inner = wrapped_object(bytes, "request")?;
            let dag_id = encode(&required_string(&inner, "dag_id")?);
            let run_id = encode(&required_string(&inner, "dag_run_id")?);
            let mut body = Map::new();
            if let Some(state) = inner.get("state").filter(|value| !value.is_null()) {
                body.insert("state".to_string(), state.clone());
            }
            if let Some(note) = inner.get("note").filter(|value| !value.is_null()) {
                body.insert("note".to_string(), note.clone());
            }
            Ok(Mapped {
                method: "PATCH",
                path: format!("/api/v2/dags/{dag_id}/dagRuns/{run_id}"),
                query: String::new(),
                body: json_bytes(&Value::Object(body)),
                trigger: false,
            })
        }
        ("POST", "/ui/api/dag_runs/bulk") => {
            let inner = wrapped_object(bytes, "request")?;
            let action = required_string(&inner, "action")?;
            let entities = inner
                .get("entities")
                .and_then(Value::as_array)
                .cloned()
                .ok_or_else(invalid_body)?;
            let mut entry = Map::new();
            entry.insert("action".to_string(), json!(action));
            entry.insert("entities".to_string(), Value::Array(entities));
            if action == "update" {
                if let Some(mask) = inner.get("update_mask").filter(|value| !value.is_null()) {
                    let Value::Array(items) = mask else {
                        return Err(invalid_body());
                    };
                    entry.insert("update_mask".to_string(), Value::Array(items.clone()));
                }
            } else if inner
                .get("update_mask")
                .is_some_and(|value| !value.is_null())
            {
                return Err(invalid_body());
            }
            Ok(Mapped {
                method: "PATCH",
                path: "/api/v2/dags/~/dagRuns".to_string(),
                query: String::new(),
                body: json_bytes(&json!({"actions": [Value::Object(entry)]})),
                trigger: false,
            })
        }
        ("POST", "/ui/api/dag_runs/clear") => {
            let body = wrapped_value(bytes, "request")?;
            if !body.is_object() {
                return Err(invalid_body());
            }
            Ok(Mapped {
                method: "POST",
                path: "/api/v2/dags/~/clearDagRuns".to_string(),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("POST", "/ui/api/task_instances/bulk") => {
            let inner = wrapped_object(bytes, "request")?;
            let action = required_string(&inner, "action")?;
            let raw_entities = inner
                .get("entities")
                .and_then(Value::as_array)
                .cloned()
                .ok_or_else(invalid_body)?;
            let mut entities = Vec::with_capacity(raw_entities.len());
            for entity in &raw_entities {
                let Value::Object(map) = entity else {
                    return Err(invalid_body());
                };
                let mut out = Map::new();
                for key in ["dag_id", "dag_run_id", "task_id"] {
                    if let Some(value) = map.get(key).filter(|value| !value.is_null()) {
                        out.insert(key.to_string(), value.clone());
                    }
                }
                for key in [
                    "map_index",
                    "region_id",
                    "region_index",
                    "new_state",
                    "note",
                ] {
                    if let Some(value) = map.get(key).filter(|value| !value.is_null()) {
                        out.insert(key.to_string(), value.clone());
                    }
                }
                for flag in [
                    "include_upstream",
                    "include_downstream",
                    "include_future",
                    "include_past",
                ] {
                    if map.get(flag) == Some(&Value::Bool(true)) {
                        out.insert(flag.to_string(), Value::Bool(true));
                    }
                }
                entities.push(Value::Object(out));
            }
            let mut entry = Map::new();
            entry.insert("action".to_string(), json!(action));
            entry.insert("entities".to_string(), Value::Array(entities));
            if action == "update" {
                if let Some(mask) = inner.get("update_mask").filter(|value| !value.is_null()) {
                    let Value::Array(items) = mask else {
                        return Err(invalid_body());
                    };
                    entry.insert("update_mask".to_string(), Value::Array(items.clone()));
                }
            } else if inner
                .get("update_mask")
                .is_some_and(|value| !value.is_null())
            {
                return Err(invalid_body());
            }
            Ok(Mapped {
                method: "PATCH",
                path: "/api/v2/dags/~/dagRuns/~/taskInstances".to_string(),
                query: String::new(),
                body: json_bytes(&json!({"actions": [Value::Object(entry)]})),
                trigger: false,
            })
        }
        ("POST", "/ui/api/task_instances/patch") => {
            let inner = wrapped_object(bytes, "request")?;
            let dag_id = encode(&required_string(&inner, "dag_id")?);
            let run_id = encode(&required_string(&inner, "dag_run_id")?);
            let task_id = encode(&required_string(&inner, "task_id")?);
            let mut body = Map::new();
            if let Some(state) = inner.get("state").filter(|value| !value.is_null()) {
                body.insert("new_state".to_string(), state.clone());
            }
            if let Some(note) = inner.get("note").filter(|value| !value.is_null()) {
                body.insert("note".to_string(), note.clone());
            }
            for flag in ["include_upstream", "include_downstream"] {
                if inner.get(flag) == Some(&Value::Bool(true)) {
                    body.insert(flag.to_string(), Value::Bool(true));
                }
            }
            let map_index = match inner.get("map_index") {
                None | Some(Value::Null) => None,
                Some(value) => Some(
                    value
                        .as_i64()
                        .and_then(|index| i32::try_from(index).ok())
                        .ok_or_else(invalid_body)?,
                ),
            };
            let query = map_index
                .filter(|index| *index >= 0)
                .map(|index| format!("map_index={index}"))
                .unwrap_or_default();
            Ok(Mapped {
                method: "PATCH",
                path: format!("/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}"),
                query,
                body: json_bytes(&Value::Object(body)),
                trigger: false,
            })
        }
        ("POST", "/ui/api/required_actions/respond") => {
            let inner = wrapped_object(bytes, "request")?;
            let dag_id = encode(&required_string(&inner, "dag_id")?);
            let run_id = encode(&required_string(&inner, "dag_run_id")?);
            let task_id = encode(&required_string(&inner, "task_id")?);
            let map_index = match inner.get("map_index") {
                None => -1,
                Some(value) => value
                    .as_i64()
                    .and_then(|index| i32::try_from(index).ok())
                    .ok_or_else(invalid_body)?,
            };
            let mut pairs: Vec<(&str, String)> = Vec::new();
            if let Some(region_id) = inner.get("region_id").filter(|value| !value.is_null()) {
                pairs.push(("region_id", scalar_text(region_id)));
            }
            if let Some(region_index) = inner.get("region_index").filter(|value| !value.is_null()) {
                pairs.push(("region_index", scalar_text(region_index)));
            }
            let mut body = Map::new();
            for (key, value) in &inner {
                if matches!(
                    key.as_str(),
                    "chosen_options" | "params_input" | "request_created_at"
                ) {
                    body.insert(key.clone(), value.clone());
                }
            }
            Ok(Mapped {
                method: "PATCH",
                path: format!(
                    "/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/{map_index}/hitlDetails"
                ),
                query: encode_pairs(&pairs),
                body: json_bytes(&Value::Object(body)),
                trigger: false,
            })
        }
        ("POST", "/ui/api/variables") => {
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "POST",
                path: "/api/v2/variables".to_string(),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("DELETE", "/ui/api/variables") => {
            let key = encode(&required_query(query, "variable_key")?);
            Ok(Mapped {
                method: "DELETE",
                path: format!("/api/v2/variables/{key}"),
                query: String::new(),
                body: Vec::new(),
                trigger: false,
            })
        }
        ("PATCH", "/ui/api/variables") => {
            let key = encode(&required_query(query, "variable_key")?);
            let mut body = wrapped_object(bytes, "body")?;
            let mask = string_list(body.remove("update_mask").as_ref())?;
            let pairs: Vec<(&str, String)> = mask
                .iter()
                .map(|item| ("update_mask", item.clone()))
                .collect();
            Ok(Mapped {
                method: "PATCH",
                path: format!("/api/v2/variables/{key}"),
                query: encode_pairs(&pairs),
                body: json_bytes(&Value::Object(body)),
                trigger: false,
            })
        }
        ("POST", "/ui/api/task_instance/xcom/create") => {
            let inner = wrapped_object(bytes, "request")?;
            let dag_id = encode(&required_string(&inner, "dag_id")?);
            let run_id = encode(&required_string(&inner, "dag_run_id")?);
            let task_id = encode(&required_string(&inner, "task_id")?);
            let mut body = Map::new();
            body.insert(
                "key".to_string(),
                inner.get("key").cloned().unwrap_or(Value::Null),
            );
            body.insert(
                "value".to_string(),
                inner.get("value").cloned().unwrap_or(Value::Null),
            );
            body.insert(
                "map_index".to_string(),
                inner.get("map_index").cloned().unwrap_or(json!(-1)),
            );
            Ok(Mapped {
                method: "POST",
                path: format!(
                    "/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/xcomEntries"
                ),
                query: String::new(),
                body: json_bytes(&Value::Object(body)),
                trigger: false,
            })
        }
        ("POST", "/ui/api/task_instance/xcom/update") => {
            let inner = wrapped_object(bytes, "request")?;
            let dag_id = encode(&required_string(&inner, "dag_id")?);
            let run_id = encode(&required_string(&inner, "dag_run_id")?);
            let task_id = encode(&required_string(&inner, "task_id")?);
            let key = encode(&required_string(&inner, "key")?);
            let mut body = Map::new();
            body.insert(
                "value".to_string(),
                inner.get("value").cloned().unwrap_or(Value::Null),
            );
            body.insert(
                "map_index".to_string(),
                inner.get("map_index").cloned().unwrap_or(json!(-1)),
            );
            Ok(Mapped {
                method: "PATCH",
                path: format!(
                    "/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/xcomEntries/{key}"
                ),
                query: String::new(),
                body: json_bytes(&Value::Object(body)),
                trigger: false,
            })
        }
        ("POST", "/ui/api/task_instance/xcom/delete") => {
            let inner = wrapped_object(bytes, "request")?;
            let dag_id = encode(&required_string(&inner, "dag_id")?);
            let run_id = encode(&required_string(&inner, "dag_run_id")?);
            let task_id = encode(&required_string(&inner, "task_id")?);
            let key = encode(&required_string(&inner, "key")?);
            let query = encode_pairs(&[("map_index", map_index_text(&inner))]);
            Ok(Mapped {
                method: "DELETE",
                path: format!(
                    "/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/xcomEntries/{key}"
                ),
                query,
                body: Vec::new(),
                trigger: false,
            })
        }
        ("POST", "/ui/api/task_instance/state_store/set") => {
            let inner = wrapped_object(bytes, "request")?;
            let dag_id = encode(&required_string(&inner, "dag_id")?);
            let run_id = encode(&required_string(&inner, "dag_run_id")?);
            let task_id = encode(&required_string(&inner, "task_id")?);
            let key = encode(&required_string(&inner, "key")?);
            let query = encode_pairs(&[("map_index", map_index_text(&inner))]);
            let mut body = Map::new();
            body.insert(
                "value".to_string(),
                inner.get("value").cloned().unwrap_or(Value::Null),
            );
            body.insert(
                "expires_at".to_string(),
                inner.get("expires_at").cloned().unwrap_or(Value::Null),
            );
            Ok(Mapped {
                method: "PUT",
                path: format!(
                    "/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/state-store/{key}"
                ),
                query,
                body: json_bytes(&Value::Object(body)),
                trigger: false,
            })
        }
        ("POST", "/ui/api/task_instance/state_store/delete") => {
            let inner = wrapped_object(bytes, "request")?;
            let dag_id = encode(&required_string(&inner, "dag_id")?);
            let run_id = encode(&required_string(&inner, "dag_run_id")?);
            let task_id = encode(&required_string(&inner, "task_id")?);
            let query = encode_pairs(&[("map_index", map_index_text(&inner))]);
            let key = match inner.get("key") {
                None | Some(Value::Null) => String::new(),
                Some(Value::String(key)) => format!("/{}", encode(key)),
                Some(_) => return Err(invalid_body()),
            };
            Ok(Mapped {
                method: "DELETE",
                path: format!(
                    "/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/state-store{key}"
                ),
                query,
                body: Vec::new(),
                trigger: false,
            })
        }
        ("PATCH", "/ui/api/variables/bulk") => {
            let body = wrapped_value(bytes, "body")?;
            if !body.is_object() {
                return Err(invalid_body());
            }
            Ok(Mapped {
                method: "PATCH",
                path: "/api/v2/variables".to_string(),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("POST", "/ui/api/connections") => {
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "POST",
                path: "/api/v2/connections".to_string(),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("POST", "/ui/api/connections/bulk_delete") => {
            let inner = wrapped_object(bytes, "body")?;
            let ids = inner
                .get("connection_ids")
                .and_then(Value::as_array)
                .cloned()
                .ok_or_else(invalid_body)?;
            let mut entities = Vec::with_capacity(ids.len());
            for id in ids {
                if !id.is_string() {
                    return Err(invalid_body());
                }
                entities.push(id);
            }
            Ok(Mapped {
                method: "PATCH",
                path: "/api/v2/connections".to_string(),
                query: String::new(),
                body: json_bytes(&json!({
                    "actions": [{"action": "delete", "entities": entities}]
                })),
                trigger: false,
            })
        }
        ("PATCH", "/ui/api/connections") => {
            let connection_id = encode(&required_query(query, "connection_id")?);
            let inner = wrapped_object(bytes, "body")?;
            let connection = inner.get("connection").cloned().ok_or_else(invalid_body)?;
            let mask = string_list(inner.get("update_mask"))?;
            let pairs: Vec<(&str, String)> = mask
                .iter()
                .map(|item| ("update_mask", item.clone()))
                .collect();
            Ok(Mapped {
                method: "PATCH",
                path: format!("/api/v2/connections/{connection_id}"),
                query: if mask.is_empty() {
                    String::new()
                } else {
                    encode_pairs(&pairs)
                },
                body: json_bytes(&connection),
                trigger: false,
            })
        }
        ("DELETE", "/ui/api/connections") => {
            let connection_id = encode(&required_query(query, "connection_id")?);
            Ok(Mapped {
                method: "DELETE",
                path: format!("/api/v2/connections/{connection_id}"),
                query: String::new(),
                body: Vec::new(),
                trigger: false,
            })
        }
        ("POST", "/ui/api/connections/test") => {
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "POST",
                path: "/api/v2/connections/test".to_string(),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("POST", "/ui/api/pools") => {
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "POST",
                path: "/api/v2/pools".to_string(),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("PATCH", "/ui/api/pools") => {
            let pool_name = required_query(query, "pool_name")?;
            let inner = wrapped_object(bytes, "body")?;
            let current = airflow_conn::pool(&pool_name).await.ok().flatten();
            let slots_present = inner.get("slots").is_some_and(|value| !value.is_null());
            let slots = if slots_present {
                inner.get("slots").cloned()
            } else {
                current.as_ref().map(|pool| json!(pool.slots))
            };
            let include_present = inner
                .get("include_deferred")
                .is_some_and(|value| !value.is_null());
            let include_deferred = if include_present {
                inner.get("include_deferred").cloned()
            } else {
                current.as_ref().map(|pool| json!(pool.include_deferred))
            };
            let clear = inner.get("clear_description") == Some(&Value::Bool(true));
            let description = inner
                .get("description")
                .filter(|value| !value.is_null())
                .cloned();
            let description_changed = clear || description.is_some();
            let team_name = if inner.get("clear_team") == Some(&Value::Bool(true)) {
                Some(Value::Null)
            } else {
                inner
                    .get("team_name")
                    .filter(|value| !value.is_null())
                    .cloned()
            };
            let mut body = Map::new();
            if let Some(name) = inner.get("name") {
                body.insert("pool".to_string(), name.clone());
            }
            if let Some(value) = slots {
                body.insert("slots".to_string(), value);
            }
            if description_changed {
                body.insert(
                    "description".to_string(),
                    if clear {
                        Value::Null
                    } else {
                        description.unwrap_or(Value::Null)
                    },
                );
            }
            if let Some(value) = include_deferred {
                body.insert("include_deferred".to_string(), value);
            }
            if let Some(value) = &team_name {
                body.insert("team_name".to_string(), value.clone());
            }
            let mut mask: Vec<(&str, String)> = Vec::new();
            if slots_present {
                mask.push(("update_mask", "slots".to_string()));
            }
            if description_changed {
                mask.push(("update_mask", "description".to_string()));
            }
            if include_present {
                mask.push(("update_mask", "include_deferred".to_string()));
            }
            if team_name.is_some() {
                mask.push(("update_mask", "team_name".to_string()));
            }
            Ok(Mapped {
                method: "PATCH",
                path: format!("/api/v2/pools/{}", encode(&pool_name)),
                query: encode_pairs(&mask),
                body: json_bytes(&Value::Object(body)),
                trigger: false,
            })
        }
        ("DELETE", "/ui/api/pools") => {
            let pool_name = encode(&required_query(query, "pool_name")?);
            Ok(Mapped {
                method: "DELETE",
                path: format!("/api/v2/pools/{pool_name}"),
                query: String::new(),
                body: Vec::new(),
                trigger: false,
            })
        }
        ("PUT", "/ui/api/assets/state-store") => {
            let asset_id = encode(&required_query(query, "asset_id")?);
            let key = encode(&required_query(query, "key")?);
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "PUT",
                path: format!("/api/v2/assets/{asset_id}/state-store/{key}"),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("DELETE", "/ui/api/assets/state-store") => {
            let asset_id = encode(&required_query(query, "asset_id")?);
            let key = last_query_value(query, "key").filter(|value| !value.is_empty());
            let path = match key {
                Some(key) => format!("/api/v2/assets/{asset_id}/state-store/{}", encode(&key)),
                None => format!("/api/v2/assets/{asset_id}/state-store"),
            };
            Ok(Mapped {
                method: "DELETE",
                path,
                query: String::new(),
                body: Vec::new(),
                trigger: false,
            })
        }
        ("POST", "/ui/api/assets/events") => {
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "POST",
                path: "/api/v2/assets/events".to_string(),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("POST", "/ui/api/assets/materialize") => {
            let asset_id = encode(&required_query(query, "asset_id")?);
            Ok(Mapped {
                method: "POST",
                path: format!("/api/v2/assets/{asset_id}/materialize"),
                query: String::new(),
                body: json_bytes(&json!({})),
                trigger: false,
            })
        }
        ("POST", "/ui/api/backfills") => {
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "POST",
                path: "/api/v2/backfills".to_string(),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        ("POST", "/ui/api/backfills/dry_run") => {
            let body = wrapped_value(bytes, "body")?;
            Ok(Mapped {
                method: "POST",
                path: "/api/v2/backfills/dry_run".to_string(),
                query: String::new(),
                body: json_bytes(&body),
                trigger: false,
            })
        }
        (
            "PUT",
            "/ui/api/backfills/{backfill_id}/pause"
            | "/ui/api/backfills/{backfill_id}/unpause"
            | "/ui/api/backfills/{backfill_id}/cancel",
        ) => {
            let backfill_id = param("backfill_id")?;
            let action = pattern
                .rsplit('/')
                .next()
                .filter(|action| matches!(*action, "pause" | "unpause" | "cancel"))
                .ok_or_else(invalid_body)?;
            Ok(Mapped {
                method: "PUT",
                path: format!("/api/v2/backfills/{backfill_id}/{action}"),
                query: String::new(),
                body: Vec::new(),
                trigger: false,
            })
        }
        _ => Err(invalid_body()),
    }
}

fn map_task_instance_clear(bytes: &[u8]) -> Result<Vec<Mapped>, Response> {
    let request = wrapped_object(bytes, "request")?;
    let targets = request
        .get("task_instances")
        .and_then(Value::as_array)
        .ok_or_else(invalid_body)?;
    let mut order: Vec<(String, String)> = Vec::new();
    let mut groups: HashMap<(String, String), Vec<Value>> = HashMap::new();
    for target in targets {
        let Value::Object(map) = target else {
            return Err(invalid_body());
        };
        let dag_id = map
            .get("dag_id")
            .and_then(Value::as_str)
            .ok_or_else(invalid_body)?;
        let run_id = map
            .get("dag_run_id")
            .and_then(Value::as_str)
            .ok_or_else(invalid_body)?;
        let task_id = map
            .get("task_id")
            .and_then(Value::as_str)
            .ok_or_else(invalid_body)?;
        let map_index = map.get("map_index").and_then(Value::as_i64).unwrap_or(-1);
        let marker = if map_index >= 0 {
            json!([task_id, map_index])
        } else {
            json!(task_id)
        };
        let key = (dag_id.to_string(), run_id.to_string());
        if !groups.contains_key(&key) {
            order.push(key.clone());
        }
        groups.entry(key).or_default().push(marker);
    }
    let flag = |name: &str| request.get(name).and_then(Value::as_bool).unwrap_or(false);
    let note = request
        .get("note")
        .filter(|value| !value.is_null())
        .and_then(Value::as_str)
        .map(str::to_string);
    let dry_run = flag("dry_run");
    let mut mapped = Vec::with_capacity(order.len());
    for (dag_id, run_id) in order {
        let markers = groups
            .remove(&(dag_id.clone(), run_id.clone()))
            .unwrap_or_default();
        let mut body = Map::new();
        body.insert("dag_run_id".to_string(), json!(run_id));
        body.insert("task_ids".to_string(), Value::Array(markers));
        body.insert("dry_run".to_string(), json!(dry_run));
        body.insert("only_failed".to_string(), json!(flag("only_failed")));
        body.insert(
            "include_upstream".to_string(),
            json!(flag("include_upstream")),
        );
        body.insert(
            "include_downstream".to_string(),
            json!(flag("include_downstream")),
        );
        body.insert("include_future".to_string(), json!(flag("include_future")));
        body.insert("include_past".to_string(), json!(flag("include_past")));
        if flag("prevent_running_task") {
            body.insert("prevent_running_task".to_string(), json!(true));
        }
        if let Some(note) = &note {
            body.insert("note".to_string(), json!(note));
        }
        mapped.push(Mapped {
            method: "POST",
            path: format!("/api/v2/dags/{}/clearTaskInstances", encode(&dag_id)),
            query: String::new(),
            body: json_bytes(&Value::Object(body)),
            trigger: false,
        });
    }
    Ok(mapped)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to_params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    async fn mapped(
        method: &str,
        pattern: &str,
        query: &str,
        params: &[(&str, &str)],
        body: &str,
    ) -> Mapped {
        map_write(method, pattern, &to_params(params), query, body.as_bytes())
            .await
            .expect("route maps")
    }

    #[test]
    fn all_write_routes_are_allowlisted_and_reads_stay_out() {
        assert_eq!(WRITE_ROUTES.len(), 41);
        for (method, path) in [
            ("PATCH", "/ui/api/dags"),
            ("DELETE", "/ui/api/dags"),
            ("POST", "/ui/api/dags/favorite"),
            ("POST", "/ui/api/dags/unfavorite"),
            ("POST", "/ui/api/dags/dag_runs"),
            ("POST", "/ui/api/dags/parse"),
            ("PATCH", "/ui/api/detail/dag/d"),
            ("POST", "/ui/api/detail/dag/d/runs"),
            ("POST", "/ui/api/dag_runs/patch"),
            ("POST", "/ui/api/dag_runs/bulk"),
            ("POST", "/ui/api/dag_runs/clear"),
            ("POST", "/ui/api/task_instances/patch"),
            ("POST", "/ui/api/task_instances/bulk"),
            ("POST", "/ui/api/task_instances/clear"),
            ("POST", "/ui/api/required_actions/respond"),
            ("POST", "/ui/api/variables"),
            ("DELETE", "/ui/api/variables"),
            ("PATCH", "/ui/api/variables"),
            ("PATCH", "/ui/api/variables/bulk"),
            ("POST", "/ui/api/task_instance/xcom/create"),
            ("POST", "/ui/api/task_instance/xcom/update"),
            ("POST", "/ui/api/task_instance/xcom/delete"),
            ("POST", "/ui/api/task_instance/state_store/set"),
            ("POST", "/ui/api/task_instance/state_store/delete"),
            ("POST", "/ui/api/connections"),
            ("PATCH", "/ui/api/connections"),
            ("DELETE", "/ui/api/connections"),
            ("POST", "/ui/api/connections/bulk_delete"),
            ("POST", "/ui/api/connections/test"),
            ("POST", "/ui/api/pools"),
            ("PATCH", "/ui/api/pools"),
            ("DELETE", "/ui/api/pools"),
            ("PUT", "/ui/api/assets/state-store"),
            ("DELETE", "/ui/api/assets/state-store"),
            ("POST", "/ui/api/assets/events"),
            ("POST", "/ui/api/assets/materialize"),
            ("POST", "/ui/api/backfills"),
            ("POST", "/ui/api/backfills/dry_run"),
            ("PUT", "/ui/api/backfills/1/pause"),
            ("PUT", "/ui/api/backfills/1/unpause"),
            ("PUT", "/ui/api/backfills/1/cancel"),
        ] {
            assert!(is_write_route(method, path), "{method} {path}");
        }
        for (method, path) in [
            ("GET", "/ui/api/dags"),
            ("POST", "/ui/api/auth/token"),
            ("POST", "/ui/api/pools/extra"),
        ] {
            assert!(!is_write_route(method, path), "{method} {path}");
        }
    }

    #[test]
    fn a_dag_run_clear_is_checked_run_by_run() {
        let clears = dag_run_clears(
            br#"{"request":{"dag_runs":[{"dag_id":"d","dag_run_id":"r"},{"dag_id":"e","dag_run_id":"s"}],"dry_run":true}}"#,
        );
        assert_eq!(clears.len(), 2);
        assert_eq!(clears[1].0, "e");
        assert_eq!(
            clears[1].1,
            br#"{"dry_run":true,"only_failed":false,"dag_run_id":"s","run_on_latest_version":null}"#
        );
        assert!(dag_run_clears(b"{}").is_empty());
    }

    #[tokio::test]
    async fn bulk_routes_build_the_rest_request() {
        let request = mapped(
            "POST",
            "/ui/api/dag_runs/bulk",
            "",
            &[],
            r#"{"request":{"action":"update","entities":[{"dag_id":"d","dag_run_id":"r","state":"success","note":"n"}],"update_mask":["state"]}}"#,
        )
        .await;
        assert_eq!(request.method, "PATCH");
        assert_eq!(request.path, "/api/v2/dags/~/dagRuns");
        assert_eq!(
            request.body,
            br#"{"actions":[{"action":"update","entities":[{"dag_id":"d","dag_run_id":"r","state":"success","note":"n"}],"update_mask":["state"]}]}"#
        );

        let request = mapped(
            "POST",
            "/ui/api/dag_runs/clear",
            "",
            &[],
            r#"{"request":{"dag_runs":[{"dag_id":"d","dag_run_id":"r"}],"dry_run":true}}"#,
        )
        .await;
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/api/v2/dags/~/clearDagRuns");
        assert_eq!(
            request.body,
            br#"{"dag_runs":[{"dag_id":"d","dag_run_id":"r"}],"dry_run":true}"#
        );

        let request = mapped(
            "POST",
            "/ui/api/task_instances/bulk",
            "",
            &[],
            r#"{"request":{"action":"delete","entities":[{"dag_id":"d","dag_run_id":"r","task_id":"t","id":"uuid","map_index":null,"region_id":null,"region_index":null,"new_state":null,"note":null,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}],"update_mask":null}}"#,
        )
        .await;
        assert_eq!(request.method, "PATCH");
        assert_eq!(request.path, "/api/v2/dags/~/dagRuns/~/taskInstances");
        assert_eq!(
            request.body,
            br#"{"actions":[{"action":"delete","entities":[{"dag_id":"d","dag_run_id":"r","task_id":"t"}]}]}"#
        );

        let request = mapped(
            "PATCH",
            "/ui/api/variables/bulk",
            "",
            &[],
            r#"{"body":{"actions":[{"action":"delete","action_on_non_existence":"fail","entities":["k"]}]}}"#,
        )
        .await;
        assert_eq!(request.method, "PATCH");
        assert_eq!(request.path, "/api/v2/variables");
        assert_eq!(
            request.body,
            br#"{"actions":[{"action":"delete","action_on_non_existence":"fail","entities":["k"]}]}"#
        );

        let request = mapped(
            "POST",
            "/ui/api/connections/bulk_delete",
            "",
            &[],
            r#"{"body":{"connection_ids":["a","b"]}}"#,
        )
        .await;
        assert_eq!(request.method, "PATCH");
        assert_eq!(request.path, "/api/v2/connections");
        assert_eq!(
            request.body,
            br#"{"actions":[{"action":"delete","entities":["a","b"]}]}"#
        );

        let clear = map_task_instance_clear(
            br#"{"request":{"task_instances":[{"dag_id":"d","dag_run_id":"r","task_id":"t","map_index":1},{"dag_id":"d","dag_run_id":"r2","task_id":"u","map_index":-1},{"dag_id":"d","dag_run_id":"r","task_id":"v","map_index":0}],"dry_run":false,"only_failed":true,"include_upstream":false,"include_downstream":true,"include_future":false,"include_past":false,"prevent_running_task":true,"note":"n"}}"#,
        )
        .expect("maps");
        assert_eq!(clear.len(), 2);
        assert_eq!(clear[0].path, "/api/v2/dags/d/clearTaskInstances");
        assert_eq!(
            clear[0].body,
            br#"{"dag_run_id":"r","task_ids":[["t",1],["v",0]],"dry_run":false,"only_failed":true,"include_upstream":false,"include_downstream":true,"include_future":false,"include_past":false,"prevent_running_task":true,"note":"n"}"#
        );
        assert_eq!(clear[1].path, "/api/v2/dags/d/clearTaskInstances");
        assert_eq!(
            clear[1].body,
            br#"{"dag_run_id":"r2","task_ids":["u"],"dry_run":false,"only_failed":true,"include_upstream":false,"include_downstream":true,"include_future":false,"include_past":false,"prevent_running_task":true,"note":"n"}"#
        );
    }

    #[tokio::test]
    async fn transformed_routes_build_the_rest_request() {
        let request = mapped(
            "POST",
            "/ui/api/dag_runs/patch",
            "",
            &[],
            r#"{"request":{"dag_id":"d","dag_run_id":"r","state":"success","note":null}}"#,
        )
        .await;
        assert_eq!(request.method, "PATCH");
        assert_eq!(request.path, "/api/v2/dags/d/dagRuns/r");
        assert_eq!(request.body, br#"{"state":"success"}"#);

        let request = mapped(
            "POST",
            "/ui/api/task_instances/patch",
            "",
            &[],
            r#"{"request":{"dag_id":"d","dag_run_id":"r","task_id":"t","map_index":2,"state":"failed","note":"n","include_upstream":true,"include_downstream":false}}"#,
        )
        .await;
        assert_eq!(request.path, "/api/v2/dags/d/dagRuns/r/taskInstances/t");
        assert_eq!(request.query, "map_index=2");
        assert_eq!(
            request.body,
            br#"{"new_state":"failed","note":"n","include_upstream":true}"#
        );

        let request = mapped(
            "POST",
            "/ui/api/required_actions/respond",
            "",
            &[],
            r#"{"request":{"dag_id":"d","dag_run_id":"r","task_id":"t","map_index":1,"region_id":"00000000-0000-0000-0000-000000000000","region_index":1,"chosen_options":["Approve"],"params_input":{},"request_created_at":null}}"#,
        )
        .await;
        assert_eq!(
            request.path,
            "/api/v2/dags/d/dagRuns/r/taskInstances/t/1/hitlDetails"
        );
        assert_eq!(
            request.query,
            "region_id=00000000-0000-0000-0000-000000000000&region_index=1"
        );
        assert_eq!(
            request.body,
            br#"{"chosen_options":["Approve"],"params_input":{},"request_created_at":null}"#
        );

        let request = mapped(
            "PATCH",
            "/ui/api/variables",
            "variable_key=a%2Fb",
            &[],
            r#"{"body":{"key":"a/b","value":"v","description":null,"team_name":null,"update_mask":["value","description"]}}"#,
        )
        .await;
        assert_eq!(request.path, "/api/v2/variables/a%2Fb");
        assert_eq!(request.query, "update_mask=value&update_mask=description");
        assert_eq!(
            request.body,
            br#"{"key":"a/b","value":"v","description":null,"team_name":null}"#
        );

        let request = mapped(
            "PATCH",
            "/ui/api/connections",
            "connection_id=c",
            &[],
            r#"{"body":{"connection":{"connection_id":"c","conn_type":"http","host":"h"},"update_mask":["host"]}}"#,
        )
        .await;
        assert_eq!(request.path, "/api/v2/connections/c");
        assert_eq!(request.query, "update_mask=host");
        assert_eq!(
            request.body,
            br#"{"connection_id":"c","conn_type":"http","host":"h"}"#
        );

        let request = mapped(
            "POST",
            "/ui/api/task_instance/xcom/create",
            "",
            &[],
            r#"{"request":{"dag_id":"d","dag_run_id":"r","task_id":"t","key":"a/b","value":{"x":1}}}"#,
        )
        .await;
        assert_eq!(
            request.path,
            "/api/v2/dags/d/dagRuns/r/taskInstances/t/xcomEntries"
        );
        assert_eq!(
            request.body,
            br#"{"key":"a/b","value":{"x":1},"map_index":-1}"#
        );

        let request = mapped(
            "POST",
            "/ui/api/task_instance/xcom/delete",
            "",
            &[],
            r#"{"request":{"dag_id":"d","dag_run_id":"r","task_id":"t","key":"k","map_index":3}}"#,
        )
        .await;
        assert_eq!(request.method, "DELETE");
        assert_eq!(
            request.path,
            "/api/v2/dags/d/dagRuns/r/taskInstances/t/xcomEntries/k"
        );
        assert_eq!(request.query, "map_index=3");

        let request = mapped(
            "POST",
            "/ui/api/task_instance/state_store/delete",
            "",
            &[],
            r#"{"request":{"dag_id":"d","dag_run_id":"r","task_id":"t","key":"k","map_index":-1}}"#,
        )
        .await;
        assert_eq!(
            request.path,
            "/api/v2/dags/d/dagRuns/r/taskInstances/t/state-store/k"
        );
        assert_eq!(request.query, "map_index=-1");
        let clear = mapped(
            "POST",
            "/ui/api/task_instance/state_store/delete",
            "",
            &[],
            r#"{"request":{"dag_id":"d","dag_run_id":"r","task_id":"t","key":null,"map_index":0}}"#,
        )
        .await;
        assert_eq!(
            clear.path,
            "/api/v2/dags/d/dagRuns/r/taskInstances/t/state-store"
        );

        let request = mapped(
            "PUT",
            "/ui/api/assets/state-store",
            "asset_id=7&key=a%2Fb",
            &[],
            r#"{"body":{"value":{"x":1}}}"#,
        )
        .await;
        assert_eq!(request.path, "/api/v2/assets/7/state-store/a%2Fb");
        assert_eq!(request.body, br#"{"value":{"x":1}}"#);

        let clear = mapped(
            "DELETE",
            "/ui/api/assets/state-store",
            "asset_id=7&key=",
            &[],
            "",
        )
        .await;
        assert_eq!(clear.path, "/api/v2/assets/7/state-store");
        let one = mapped(
            "DELETE",
            "/ui/api/assets/state-store",
            "asset_id=7&key=k",
            &[],
            "",
        )
        .await;
        assert_eq!(one.path, "/api/v2/assets/7/state-store/k");

        let request = mapped(
            "POST",
            "/ui/api/assets/materialize",
            "asset_id=7",
            &[],
            "{}",
        )
        .await;
        assert_eq!(request.path, "/api/v2/assets/7/materialize");
        assert_eq!(request.body, br#"{}"#);

        let request = mapped(
            "PUT",
            "/ui/api/backfills/{backfill_id}/pause",
            "",
            &[("backfill_id", "9")],
            "",
        )
        .await;
        assert_eq!(request.path, "/api/v2/backfills/9/pause");
        let request = mapped(
            "POST",
            "/ui/api/dags/dag_runs",
            "dag_id=d",
            &[],
            r#"{"body":{"conf":{}}}"#,
        )
        .await;
        assert!(request.trigger);
        assert_eq!(request.path, "/api/v2/dags/d/dagRuns");
    }

    #[tokio::test]
    async fn pools_patch_maps_the_form_fields_to_a_masked_rest_patch() {
        let request = mapped(
            "PATCH",
            "/ui/api/pools",
            "pool_name=p",
            &[],
            r#"{"body":{"name":"p","slots":5,"description":null,"clear_description":true,"include_deferred":null,"team_name":null}}"#,
        )
        .await;
        assert_eq!(request.path, "/api/v2/pools/p");
        assert_eq!(request.query, "update_mask=slots&update_mask=description");
        assert_eq!(
            request.body,
            br#"{"pool":"p","slots":5,"description":null}"#
        );
        let request = mapped(
            "PATCH",
            "/ui/api/pools",
            "pool_name=p",
            &[],
            r#"{"body":{"name":"p","slots":null,"description":"d","clear_description":false,"include_deferred":true,"team_name":"team_a"}}"#,
        )
        .await;
        assert_eq!(
            request.query,
            "update_mask=description&update_mask=include_deferred&update_mask=team_name"
        );
        assert_eq!(
            request.body,
            br#"{"pool":"p","description":"d","include_deferred":true,"team_name":"team_a"}"#
        );
        let request = mapped(
            "PATCH",
            "/ui/api/pools",
            "pool_name=p",
            &[],
            r#"{"body":{"name":"p","slots":null,"description":null,"clear_description":false,"include_deferred":null,"team_name":null,"clear_team":true}}"#,
        )
        .await;
        assert_eq!(request.query, "update_mask=team_name");
        assert_eq!(request.body, br#"{"pool":"p","team_name":null}"#);
    }

    #[tokio::test]
    async fn the_error_payload_matches_the_dioxus_shape() {
        let response = (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"detail":"Forbidden"}"#,
        )
            .into_response();
        let converted = error_from_rest(response).await;
        assert_eq!(converted.status(), StatusCode::FORBIDDEN);
        let body = axum::body::to_bytes(converted.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(
            String::from_utf8_lossy(&body),
            r#"{"message":"Forbidden","code":403}"#
        );
        let detail = json!({"detail": [{"loc": ["body", "x"]}]});
        let response = (
            StatusCode::UNPROCESSABLE_ENTITY,
            [(header::CONTENT_TYPE, "application/json")],
            detail.to_string(),
        )
            .into_response();
        let converted = error_from_rest(response).await;
        let body = axum::body::to_bytes(converted.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(
            String::from_utf8_lossy(&body),
            r#"{"message":"[{\"loc\":[\"body\",\"x\"]}]","code":422}"#
        );
    }
}
