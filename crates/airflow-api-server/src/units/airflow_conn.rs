//! Glue from the front door to `airflow-conn`: pools, variables and connections.
//!
//! Auth is enforced here (ADR-027); masking and redaction live in the unit.

use std::collections::HashMap;

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::request::Parts;
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::Value;

fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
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

fn detail(message: &str) -> String {
    format!(
        r#"{{"detail":{}}}"#,
        serde_json::to_string(message).unwrap_or_default()
    )
}

fn not_found_connection(name: &str) -> String {
    detail(&format!(
        "The Connection with connection_id: `{name}` was not found"
    ))
}

fn not_found_variable(name: &str) -> String {
    detail(&format!("The Variable with key: `{name}` was not found"))
}

fn not_found_pool(name: &str) -> String {
    detail(&format!("The Pool with name: `{name}` was not found"))
}

fn forbidden() -> Response {
    json(StatusCode::FORBIDDEN, detail("Forbidden"))
}

fn server_error(err: String) -> Response {
    json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err))
}

pub async fn handle(route: &str, params: HashMap<String, String>, req: Request) -> Response {
    if req.method() != Method::GET {
        return not_allowed();
    }
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let team_scope = super::simple_auth::row_scope(caller.as_ref());
    if let Some(response) =
        crate::auth::authorize(route, req.method().as_str(), caller, &params).await
    {
        return response;
    }
    let query = req.uri().query().unwrap_or_default().to_string();

    if route.contains("connections/{*connection_id}") {
        let name = params
            .get("connection_id")
            .map(String::as_str)
            .unwrap_or_default();
        return match airflow_conn::connection(name).await {
            Ok(Some(connection)) => {
                if super::simple_auth::team_forbidden(&team_scope, connection.team_name.as_deref())
                {
                    return forbidden();
                }
                json(
                    StatusCode::OK,
                    serde_json::to_string(&connection)
                        .expect("ConnectionResponse always serialises"),
                )
            }
            Ok(None) => json(StatusCode::NOT_FOUND, not_found_connection(name)),
            Err(err) => server_error(err),
        };
    }

    if route.contains("variables/{*variable_key}") {
        let name = params
            .get("variable_key")
            .map(String::as_str)
            .unwrap_or_default();
        return match airflow_conn::variable(name).await {
            Ok(Some(variable)) => {
                if super::simple_auth::team_forbidden(&team_scope, variable.team_name.as_deref()) {
                    return forbidden();
                }
                json(
                    StatusCode::OK,
                    serde_json::to_string(&variable).expect("VariableResponse always serialises"),
                )
            }
            Ok(None) => json(StatusCode::NOT_FOUND, not_found_variable(name)),
            Err(err) => server_error(err),
        };
    }

    if route.ends_with("{pool_name}") {
        let name = params
            .get("pool_name")
            .map(String::as_str)
            .unwrap_or_default();
        return match airflow_conn::pool(name).await {
            Ok(Some(pool)) => {
                if super::simple_auth::team_forbidden(&team_scope, pool.team_name.as_deref()) {
                    return forbidden();
                }
                json(
                    StatusCode::OK,
                    // INFALLIBLE: strings, integers and nulls always serialise.
                    serde_json::to_string(&pool).expect("PoolResponse always serialises"),
                )
            }
            Ok(None) => json(StatusCode::NOT_FOUND, not_found_pool(name)),
            Err(err) => server_error(err),
        };
    }

    // The application layer both REST and the Dioxus server functions call (decision 12).
    let body = if route.ends_with("pools") {
        match airflow_conn::PoolListParams::parse(&query) {
            Ok(list) => airflow_api_core::admin::pools_page_scoped(&list, team_scope.as_deref())
                .await
                .map(|pools| pools.to_json()),
            Err(err) => {
                return json(
                    StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
                    err.body(),
                );
            }
        }
    } else if route.ends_with("variables") {
        match airflow_conn::VariableListParams::parse(&query) {
            Ok(list) => {
                airflow_api_core::admin::variables_page_scoped(&list, team_scope.as_deref())
                    .await
                    .map(|vars| vars.to_json())
            }
            Err(err) => {
                return json(
                    StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
                    err.body(),
                );
            }
        }
    } else {
        match airflow_conn::ConnectionListParams::parse(&query) {
            Ok(list) => {
                airflow_api_core::admin::connections_page_scoped(&list, team_scope.as_deref())
                    .await
                    .map(|conns| conns.to_json())
            }
            Err(err) => {
                return json(
                    StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
                    err.body(),
                );
            }
        }
    };

    match body {
        Ok(body) => json(StatusCode::OK, body),
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

/// `POST /api/v2/connections/defaults` (`connections.py`, `create_default_connections`).
pub async fn handle_default_connections(req: Request) -> Response {
    let claims = match crate::auth::claims(crate::auth::token(&req)).await {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let resource = super::simple_auth::TeamResource::Connection;
    if let Err(error) = authorize_single(Some(&claims), "POST", resource, None, &[]).await {
        return auth_error_response(error);
    }
    let query = req.uri().query().unwrap_or_default().to_string();
    let body = crate::action_log::json_body(req).await;
    crate::action_log::record_parts(
        "create_default_connections",
        "POST",
        &query,
        &HashMap::new(),
        &body,
        claims.sub.as_deref(),
    )
    .await;
    match airflow_conn::create_default_connections().await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => server_error(err),
    }
}

const TEST_TOKEN_HEADER: &str = "Airflow-Connection-Test-Token";

/// `GET /api/v2/connections/enqueue-test`: the status of an enqueued test, by its token.
pub async fn handle_connection_test_status(req: Request) -> Response {
    let claims = match crate::auth::claims(crate::auth::token(&req)).await {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let Some(token) = req
        .headers()
        .get(TEST_TOKEN_HEADER)
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
    else {
        return api_response(airflow_dags::api_error::unprocessable(vec![
            serde_json::json!({
                "type": "missing",
                "loc": ["header", TEST_TOKEN_HEADER],
                "msg": "Field required",
                "input": null,
            }),
        ]));
    };
    let not_found = || {
        json(
            StatusCode::NOT_FOUND,
            detail(&format!("No connection test found for token: `{token}`")),
        )
    };
    let test = match airflow_conn::connection_test_by_token(&token).await {
        Ok(Some(test)) => test,
        Ok(None) => return not_found(),
        Err(err) => return server_error(err),
    };
    let access = match airflow_api_core::admin::connection_test_permissions(&claims).await {
        Ok(permissions) => permissions.access,
        Err(error) => {
            return json(
                StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(&error),
            );
        }
    };
    // A caller who may not read the connection gets the same answer as for an unknown token.
    let in_scope = match (&test.team_name, &access.team_scope) {
        (Some(team), Some(scope)) => scope.contains(team),
        _ => true,
    };
    if !access.can_read || !in_scope {
        return not_found();
    }
    let body = serde_json::json!({
        "token": token,
        "connection_id": test.connection_id,
        "state": test.state,
        "result_message": test.result_message,
        "created_at": pydantic_datetime(test.created_at),
    });
    json(StatusCode::OK, body.to_string())
}

fn pydantic_datetime(value: chrono::DateTime<chrono::Utc>) -> String {
    let format = if value.timestamp_subsec_micros() == 0 {
        "%Y-%m-%dT%H:%M:%SZ"
    } else {
        "%Y-%m-%dT%H:%M:%S%.6fZ"
    };
    value.format(format).to_string()
}

/// `_ensure_executor_is_configured`: the alias, module path or class name of a configured executor.
fn unconfigured_executor(
    requested: &str,
    configured: &[airflow_config::executor::ExecutorName],
) -> Option<String> {
    let known = configured.iter().any(|name| {
        name.alias.as_deref() == Some(requested)
            || name.module_path == requested
            || name.class_name() == requested
    });
    if known {
        return None;
    }
    let names = configured
        .iter()
        .map(|name| Value::from(name.alias.as_deref().unwrap_or(&name.module_path)))
        .collect();
    Some(format!(
        "Executor '{requested}' is not configured. Configured executors: {}",
        airflow_dags::stringify::python_repr(&Value::Array(names))
    ))
}

/// `POST /api/v2/connections/enqueue-test`: stores a `pending` test for a worker and returns the
/// token that polls it.
pub async fn handle_enqueue_connection_test(req: Request) -> Response {
    let claims = match crate::auth::claims(crate::auth::token(&req)).await {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let query = req.uri().query().unwrap_or_default().to_string();
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, BODY_LIMIT).await else {
        return json(StatusCode::BAD_REQUEST, detail("body too large"));
    };
    if serde_json::from_slice::<Value>(&bytes).is_err()
        && let Some(response) = json_parse_error(&bytes)
    {
        return response;
    }
    crate::action_log::record_parts(
        "enqueue_connection_test",
        "POST",
        &query,
        &HashMap::new(),
        audit_log_body(&parts.headers, &bytes),
        claims.sub.as_deref(),
    )
    .await;
    let parsed = airflow_dags::api_error::parse_body(&bytes)
        .and_then(|map| airflow_api_core::admin_write::parse_connection_test_request(&map));
    let (input, options) = match parsed {
        Ok(parsed) => parsed,
        Err(err) => return api_response(err),
    };
    if let Err(error) = airflow_api_core::admin::ensure_test_connection_enabled() {
        return json(StatusCode::FORBIDDEN, detail(&error.message));
    }
    if let Some(requested) = &options.executor {
        let configured = match airflow_config::executor::executor_names() {
            Ok(configured) => configured,
            Err(err) => return server_error(err.to_string()),
        };
        if let Some(message) = unconfigured_executor(requested, &configured) {
            return json(StatusCode::UNPROCESSABLE_ENTITY, detail(&message));
        }
    }

    let connection_id = input.connection_id.as_str();
    let existing = match airflow_conn::stored_connection_team(connection_id).await {
        Ok(existing) => existing,
        Err(err) => return server_error(err),
    };
    let body_team = input.team_name.clone().flatten();
    if let Some(team) = &existing
        && body_team.is_some()
        && *team != body_team
    {
        return json(
            StatusCode::FORBIDDEN,
            detail(&format!(
                "team_name `{}` does not match the team of connection `{connection_id}`.",
                body_team.unwrap_or_default()
            )),
        );
    }
    let commit_allows_update = existing.is_some() && options.commit_on_success;
    let team_name = existing.unwrap_or(body_team);
    let method = if commit_allows_update { "PUT" } else { "POST" };
    let team_body = serde_json::json!({ "team_name": team_name }).to_string();
    match authorize_single(
        Some(&claims),
        method,
        super::simple_auth::TeamResource::Connection,
        Some(connection_id),
        team_body.as_bytes(),
    )
    .await
    {
        Ok(()) => {}
        Err(AuthError::Forbidden) => {
            return json(
                StatusCode::FORBIDDEN,
                detail(&format!(
                    "You are not authorized to test connection `{connection_id}`."
                )),
            );
        }
        Err(error) => return auth_error_response(error),
    }

    let id = uuid::Uuid::now_v7().to_string();
    // Two v4 UUIDs: 244 random bits, within the column's 64 characters.
    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let test = airflow_conn::NewConnectionTest {
        id: &id,
        token: &token,
        connection_id,
        conn_type: &input.conn_type,
        host: input.host.as_ref().and_then(Option::as_deref),
        login: input.login.as_ref().and_then(Option::as_deref),
        password: input.password.as_deref(),
        schema: input.schema.as_ref().and_then(Option::as_deref),
        port: input.port.flatten(),
        extra: input.extra.as_ref().and_then(Option::as_deref),
        commit_on_success: options.commit_on_success,
        commit_allows_update,
        executor: options.executor.as_deref(),
        queue: options.queue.as_deref(),
        team_name: team_name.as_deref(),
    };
    match airflow_conn::insert_connection_test(test).await {
        Ok(()) => json(
            StatusCode::ACCEPTED,
            serde_json::json!({
                "token": token,
                "connection_id": connection_id,
                "state": "pending",
            })
            .to_string(),
        ),
        Err(err) if is_unique_violation(&err) => json(
            StatusCode::CONFLICT,
            detail(&format!(
                "An active connection test already exists for connection_id `{connection_id}`."
            )),
        ),
        Err(err) => server_error(err),
    }
}

/// `POST /api/v2/connections/test` (`routes/public/connections.py:324-390`).
///
/// Validation and provider hooks live in the Python metadata child; this handler owns the route
/// authorization, the multi-team body-team checks and the stored-only readability gate.
pub async fn handle_test_connection(req: Request) -> Result<Response, Box<Request>> {
    let claims = match crate::auth::claims(crate::auth::token(&req)).await {
        Ok(claims) => claims,
        Err(response) => return Ok(response),
    };
    let multi_team = airflow_config::multi_team();
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 1 << 20).await else {
        return Err(Box::new(Rebuilt::new(&parts, Bytes::new()).request()));
    };
    let decline = |parts: &Parts| Err(Box::new(Rebuilt::new(parts, bytes.clone()).request()));
    let mut parsed = None;
    let mut body_team = None;
    if multi_team {
        if bytes.is_empty() {
            return decline(&parts);
        }
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            return decline(&parts);
        };
        if let serde_json::Value::Object(map) = &value {
            let raw = match map.get("team_name") {
                None | Some(serde_json::Value::Null) => None,
                Some(serde_json::Value::String(name)) => Some(name.clone()),
                Some(_) => {
                    return Ok(json(
                        StatusCode::BAD_REQUEST,
                        detail("'team_name' must be a string"),
                    ));
                }
            };
            if let Some(name) = raw.as_deref().filter(|name| !name.is_empty()) {
                match airflow_conn::team_exists(name).await {
                    Ok(true) => {}
                    Ok(false) => {
                        return Ok(json(
                            StatusCode::BAD_REQUEST,
                            detail(&format!("Team '{name}' does not exist")),
                        ));
                    }
                    Err(err) => return Ok(server_error(err)),
                }
            }
            body_team = raw;
        }
        parsed = Some(value);
    }

    let permissions = match airflow_api_core::admin::connection_test_permissions(&claims).await {
        Ok(permissions) => permissions,
        Err(error) => {
            return Ok(json(
                StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(&error),
            ));
        }
    };
    if !permissions.route_allowed {
        return Ok(forbidden());
    }
    if multi_team
        && let Some(team) = body_team.as_deref().filter(|team| !team.is_empty())
        && let Some(scope) = permissions.access.team_scope.as_deref()
        && !scope.iter().any(|item| item == team)
    {
        return Ok(forbidden());
    }

    let value = match parsed {
        Some(value) => value,
        None => {
            if bytes.is_empty() {
                return decline(&parts);
            }
            let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
                return decline(&parts);
            };
            value
        }
    };
    match airflow_api_core::admin::test_connection(value, &permissions.access).await {
        Ok(response) => Ok(json(
            StatusCode::OK,
            serde_json::to_string(&response).expect("ConnectionTestResponse always serialises"),
        )),
        Err(error) => {
            let status =
                StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            match error.body {
                Some(body) => Ok(json(
                    status,
                    serde_json::to_string(&body)
                        .unwrap_or_else(|_| detail("Internal Server Error")),
                )),
                None => Ok(json(status, detail(&error.message))),
            }
        }
    }
}

use airflow_api_core::admin_write::{ParsedBulkAction, PoolPatchInput, TeamBody};
use airflow_auth::Claims;
use airflow_dags::bulk::{ActionKind, BulkActionError, BulkEnvelope};

const BODY_LIMIT: usize = 1 << 20;

pub(super) fn is_json_content_type(headers: &axum::http::HeaderMap) -> bool {
    match headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
    {
        None => true,
        Some(value) => {
            let media = value
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase();
            media == "application/json" || media.ends_with("+json")
        }
    }
}

fn audit_log_body<'a>(headers: &axum::http::HeaderMap, bytes: &'a [u8]) -> &'a [u8] {
    let json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("application/json"));
    if json { bytes } else { &[] }
}

fn json_parse_error(bytes: &[u8]) -> Option<Response> {
    airflow_dags::api_error::parse_body(bytes)
        .err()
        .map(api_response)
        .filter(|response| response.status() == StatusCode::UNPROCESSABLE_ENTITY)
}

fn unique_violation_response() -> Response {
    let id: String = uuid::Uuid::new_v4()
        .simple()
        .to_string()
        .chars()
        .take(8)
        .collect();
    let detail = serde_json::json!({
        "reason": "Unique constraint violation",
        "statement": "hidden",
        "orig_error": "hidden",
        "message": format!(
            "Serious error when handling your request. Check logs for more details - you will find it in api server when you look for ID {id}"
        ),
    });
    json(
        StatusCode::CONFLICT,
        serde_json::json!({ "detail": detail }).to_string(),
    )
}

fn is_unique_violation(message: &str) -> bool {
    message.contains("duplicate key value violates unique constraint")
        || message.contains("violates unique constraint")
}

fn write_db_error(message: String) -> Response {
    if is_unique_violation(&message) {
        unique_violation_response()
    } else {
        server_error(message)
    }
}

fn api_response(error: airflow_dags::ApiError) -> Response {
    let status = StatusCode::from_u16(error.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json(status, error.body())
}

fn server_500() -> Response {
    json(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"detail":"Internal Server Error"}"#.to_string(),
    )
}

#[derive(Debug)]
enum AuthError {
    BadRequest(String),
    Forbidden,
    Internal(String),
}

impl From<super::simple_auth::TeamWriteError> for AuthError {
    fn from(error: super::simple_auth::TeamWriteError) -> Self {
        match error {
            super::simple_auth::TeamWriteError::BadRequest(message) => {
                AuthError::BadRequest(message)
            }
            super::simple_auth::TeamWriteError::Forbidden => AuthError::Forbidden,
            super::simple_auth::TeamWriteError::Internal(message) => AuthError::Internal(message),
        }
    }
}

fn auth_error_response(error: AuthError) -> Response {
    match error {
        AuthError::BadRequest(message) => json(StatusCode::BAD_REQUEST, detail(&message)),
        AuthError::Forbidden => forbidden(),
        AuthError::Internal(message) => server_error(message),
    }
}

fn team_resource_name(resource: super::simple_auth::TeamResource) -> &'static str {
    match resource {
        super::simple_auth::TeamResource::Pool => "Pools",
        super::simple_auth::TeamResource::Variable => "Variables",
        super::simple_auth::TeamResource::Connection => "Connections",
    }
}

async fn authorize_single(
    caller: Option<&Claims>,
    method: &str,
    resource: super::simple_auth::TeamResource,
    path_id: Option<&str>,
    body: &[u8],
) -> Result<(), AuthError> {
    if airflow_auth::simple::enabled() {
        let Some(caller) = caller else {
            return Err(AuthError::Forbidden);
        };
        let Some(user) = airflow_auth::simple::User::from_claims(caller) else {
            return Err(AuthError::Forbidden);
        };
        if super::simple_auth::multi_team_enabled() {
            return super::simple_auth::authorize_team_write(
                &user, method, resource, path_id, body,
            )
            .await
            .map_err(AuthError::from);
        }
        if airflow_fab::authorize::can_write_team_resource(&user.role) {
            Ok(())
        } else {
            Err(AuthError::Forbidden)
        }
    } else {
        let Some(caller) = caller else {
            return Err(AuthError::Forbidden);
        };
        let permissions = airflow_fab::authorize::Permissions::for_claims(caller)
            .await
            .map_err(AuthError::Internal)?;
        if permissions.has(
            airflow_fab::authorize::action(method),
            team_resource_name(resource),
        ) {
            Ok(())
        } else {
            Err(AuthError::Forbidden)
        }
    }
}

async fn authorize_bulk(
    caller: Option<&Claims>,
    resource: super::simple_auth::TeamResource,
    requirements: &[(String, Option<String>)],
) -> Result<(), AuthError> {
    if airflow_auth::simple::enabled() {
        let Some(caller) = caller else {
            return Err(AuthError::Forbidden);
        };
        let Some(user) = airflow_auth::simple::User::from_claims(caller) else {
            return Err(AuthError::Forbidden);
        };
        return super::simple_auth::authorize_bulk_team(&user, requirements)
            .map_err(AuthError::from);
    }
    let Some(caller) = caller else {
        return Err(AuthError::Forbidden);
    };
    if requirements.is_empty() {
        return Ok(());
    }
    let permissions = airflow_fab::authorize::Permissions::for_claims(caller)
        .await
        .map_err(AuthError::Internal)?;
    let resource_name = team_resource_name(resource);
    let mut methods = std::collections::BTreeSet::new();
    for (method, _) in requirements {
        methods.insert(method.as_str());
    }
    for method in methods {
        if !permissions.has(airflow_fab::authorize::action(method), resource_name) {
            return Err(AuthError::Forbidden);
        }
    }
    Ok(())
}

struct BulkAuthPlan {
    lookup_ids: Vec<String>,
    existing: Vec<(String, String)>,
    destinations: Vec<(String, String, String)>,
}

impl BulkAuthPlan {
    fn new<T>(
        actions: &[ParsedBulkAction<T>],
        id: impl Fn(&T) -> &str,
        team: impl Fn(&T) -> Option<String>,
    ) -> Self {
        let mut plan = BulkAuthPlan {
            lookup_ids: Vec::new(),
            existing: Vec::new(),
            destinations: Vec::new(),
        };
        for action in actions {
            let needs_lookup = action.action != ActionKind::Create
                || action.on_existence == airflow_conn::BulkOnExistence::Overwrite;
            let methods: Vec<&'static str> = match action.action {
                ActionKind::Create => {
                    if action.on_existence == airflow_conn::BulkOnExistence::Overwrite {
                        vec!["POST", "PUT"]
                    } else {
                        vec!["POST"]
                    }
                }
                ActionKind::Update => vec!["PUT"],
                ActionKind::Delete => vec!["DELETE"],
            };
            if action.action == ActionKind::Delete {
                for key in &action.keys {
                    if needs_lookup {
                        plan.lookup_ids.push(key.clone());
                    }
                    for method in &methods {
                        plan.existing.push(((*method).to_string(), key.clone()));
                    }
                }
            } else {
                for entity in &action.entities {
                    let key = id(entity).to_string();
                    if needs_lookup {
                        plan.lookup_ids.push(key.clone());
                    }
                    for method in &methods {
                        plan.existing.push(((*method).to_string(), key.clone()));
                    }
                    if matches!(action.action, ActionKind::Create | ActionKind::Update)
                        && let Some(dest) = team(entity)
                    {
                        for method in &methods {
                            plan.destinations.push((
                                (*method).to_string(),
                                key.clone(),
                                dest.clone(),
                            ));
                        }
                    }
                }
            }
        }
        plan
    }

    async fn requirements(
        &self,
        resource: super::simple_auth::TeamResource,
    ) -> Result<Vec<(String, Option<String>)>, AuthError> {
        let teams = if self.lookup_ids.is_empty() {
            HashMap::new()
        } else {
            super::simple_auth::existing_team_names(resource, &self.lookup_ids)
                .await
                .map_err(AuthError::from)?
        };
        let mut requirements = Vec::new();
        for (method, id) in &self.existing {
            requirements.push((method.clone(), teams.get(id).cloned().flatten()));
        }
        for (method, id, dest) in &self.destinations {
            let existing = teams.get(id).cloned().flatten();
            if Some(dest.clone()) != existing {
                requirements.push((method.clone(), Some(dest.clone())));
            }
        }
        Ok(requirements)
    }
}

/// Non-GET writes for pools, variables and connections, for every auth manager.
pub async fn handle_write(
    route: &str,
    params: HashMap<String, String>,
    req: Request,
) -> Result<Response, Box<Request>> {
    use super::simple_auth::TeamResource;

    let token = crate::auth::token(&req);
    let method = req.method().clone();
    let query = req.uri().query().unwrap_or_default().to_string();
    let caller = crate::auth::caller(&req);
    let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, BODY_LIMIT).await else {
        return Ok(json(
            StatusCode::BAD_REQUEST,
            r#"{"detail":"body too large"}"#.to_string(),
        ));
    };
    if !bytes.is_empty()
        && is_json_content_type(&parts.headers)
        && serde_json::from_slice::<Value>(&bytes).is_err()
        && let Some(response) = json_parse_error(&bytes)
    {
        return Ok(response);
    }
    if let Some(response) = crate::auth::require(token).await {
        return Ok(response);
    }
    let resource = if route.contains("connections") {
        TeamResource::Connection
    } else if route.contains("variables") {
        TeamResource::Variable
    } else {
        TeamResource::Pool
    };
    let path_key = match resource {
        TeamResource::Pool => "pool_name",
        TeamResource::Variable => "variable_key",
        TeamResource::Connection => "connection_id",
    };
    let path_name = params.get(path_key).cloned().unwrap_or_default();
    let path_id = params.get(path_key).map(String::as_str);
    let resource_method = match method {
        Method::POST => "POST",
        Method::PATCH | Method::PUT => "PUT",
        Method::DELETE => "DELETE",
        _ => {
            return Ok(json(
                StatusCode::METHOD_NOT_ALLOWED,
                detail("Method Not Allowed"),
            ));
        }
    };
    let event = match (resource, method.as_str()) {
        (TeamResource::Pool, "POST") => "post_pool",
        (TeamResource::Pool, "PATCH") => "patch_pool",
        (TeamResource::Pool, "DELETE") => "delete_pool",
        (TeamResource::Variable, "POST") => "post_variable",
        (TeamResource::Variable, "PATCH") => "patch_variable",
        (TeamResource::Variable, "DELETE") => "delete_variable",
        (TeamResource::Connection, "POST") => "post_connection",
        (TeamResource::Connection, "PATCH") => "patch_connection",
        (TeamResource::Connection, "DELETE") => "delete_connection",
        _ => {
            return Ok(json(
                StatusCode::METHOD_NOT_ALLOWED,
                detail("Method Not Allowed"),
            ));
        }
    };
    let log_body = audit_log_body(&parts.headers, &bytes);
    let update_mask = airflow_api_core::admin_write::parse_update_mask(&query);

    if method == Method::DELETE {
        if resource == TeamResource::Variable {
            crate::action_log::record_parts(
                event,
                "DELETE",
                &query,
                &params,
                log_body,
                user_id.as_deref(),
            )
            .await;
            if let Err(error) =
                authorize_single(caller.as_ref(), "DELETE", resource, path_id, &[]).await
            {
                return Ok(auth_error_response(error));
            }
        } else {
            if let Err(error) =
                authorize_single(caller.as_ref(), "DELETE", resource, path_id, &[]).await
            {
                return Ok(auth_error_response(error));
            }
            crate::action_log::record_parts(
                event,
                "DELETE",
                &query,
                &params,
                log_body,
                user_id.as_deref(),
            )
            .await;
        }
        return Ok(match resource {
            TeamResource::Connection => match airflow_conn::delete_connection_row(&path_name).await
            {
                Ok(true) => StatusCode::NO_CONTENT.into_response(),
                Ok(false) => json(StatusCode::NOT_FOUND, not_found_connection(&path_name)),
                Err(err) => server_error(err),
            },
            TeamResource::Variable => match airflow_conn::delete_variable_row(&path_name).await {
                Ok(true) => StatusCode::NO_CONTENT.into_response(),
                Ok(false) => json(StatusCode::NOT_FOUND, not_found_variable(&path_name)),
                Err(err) => server_error(err),
            },
            TeamResource::Pool => {
                if path_name == "default_pool" {
                    json(
                        StatusCode::BAD_REQUEST,
                        detail("Default Pool can't be deleted"),
                    )
                } else {
                    match airflow_conn::delete_pool(&path_name).await {
                        Ok(true) => StatusCode::NO_CONTENT.into_response(),
                        Ok(false) => json(StatusCode::NOT_FOUND, not_found_pool(&path_name)),
                        Err(err) => server_error(err),
                    }
                }
            }
        });
    }

    if resource == TeamResource::Variable {
        crate::action_log::record_parts(
            event,
            method.as_str(),
            &query,
            &params,
            log_body,
            user_id.as_deref(),
        )
        .await;
        if let Err(error) =
            authorize_single(caller.as_ref(), resource_method, resource, path_id, &bytes).await
        {
            return Ok(auth_error_response(error));
        }
    } else {
        if let Err(error) =
            authorize_single(caller.as_ref(), resource_method, resource, path_id, &bytes).await
        {
            return Ok(auth_error_response(error));
        }
        crate::action_log::record_parts(
            event,
            method.as_str(),
            &query,
            &params,
            log_body,
            user_id.as_deref(),
        )
        .await;
    }

    let map = match airflow_dags::api_error::parse_body(&bytes) {
        Ok(map) => map,
        Err(err) => return Ok(api_response(err)),
    };
    let parsed = match (resource, method.as_str()) {
        (TeamResource::Pool, "POST") => airflow_api_core::admin_write::parse_pool_post(&map),
        (TeamResource::Pool, "PATCH") => {
            airflow_api_core::admin_write::parse_pool_patch(&map, update_mask)
        }
        (TeamResource::Variable, "POST") => {
            airflow_api_core::admin_write::parse_variable_input(&map, false, None)
        }
        (TeamResource::Variable, "PATCH") => {
            airflow_api_core::admin_write::parse_variable_input(&map, true, update_mask)
        }
        (TeamResource::Connection, "POST") => {
            airflow_api_core::admin_write::parse_connection_input(&map, None)
                .map(TeamBody::ConnectionPost)
        }
        (TeamResource::Connection, "PATCH") => {
            airflow_api_core::admin_write::parse_connection_input(&map, update_mask)
                .map(TeamBody::ConnectionPatch)
        }
        _ => {
            return Ok(json(
                StatusCode::METHOD_NOT_ALLOWED,
                detail("Method Not Allowed"),
            ));
        }
    };
    let parsed = match parsed {
        Ok(body) => body,
        Err(err) => return Ok(api_response(err)),
    };

    Ok(match parsed {
        TeamBody::PoolPost {
            name,
            slots,
            description,
            include_deferred,
            team_name,
        } => match airflow_conn::pool_exists(&name).await {
            Ok(true) => unique_violation_response(),
            Ok(false) => match airflow_conn::insert_pool(
                &name,
                slots,
                description.as_deref(),
                include_deferred,
                team_name.as_deref(),
            )
            .await
            {
                Ok(pool) => json(
                    StatusCode::CREATED,
                    serde_json::to_string(&pool).expect("PoolResponse always serialises"),
                ),
                Err(err) => write_db_error(err),
            },
            Err(err) => server_error(err),
        },
        TeamBody::PoolPatch(input) => {
            if let Some(Some(pool)) = &input.pool
                && pool != &path_name
            {
                return Ok(json(
                    StatusCode::BAD_REQUEST,
                    detail("Invalid body, pool name from request body doesn't match uri parameter"),
                ));
            }
            match airflow_conn::pool_exists(&path_name).await {
                Ok(false) => json(StatusCode::NOT_FOUND, not_found_pool(&path_name)),
                Ok(true) => {
                    let mask_truthy = input
                        .update_mask
                        .as_ref()
                        .is_some_and(|mask| !mask.is_empty());
                    let default_pool = path_name == "default_pool";
                    if default_pool {
                        let allowed = input.update_mask.as_ref().is_some_and(|mask| {
                            !mask.is_empty()
                                && mask.iter().all(|field| {
                                    matches!(field.trim(), "slots" | "include_deferred")
                                })
                        });
                        if !allowed {
                            return Ok(json(
                                StatusCode::BAD_REQUEST,
                                detail(
                                    "Only slots and included_deferred can be modified on Default Pool",
                                ),
                            ));
                        }
                    } else {
                        let input_value = pool_patch_value(&input);
                        let mut errors = Vec::new();
                        let pydantic_url =
                            |kind: &str| format!("https://errors.pydantic.dev/2.14/v/{kind}");
                        match &input.pool {
                            None => errors.push(serde_json::json!({
                                "type": "missing",
                                "loc": ["pool"],
                                "msg": "Field required",
                                "input": input_value,
                                "url": pydantic_url("missing"),
                            })),
                            Some(None) => errors.push(serde_json::json!({
                                "type": "string_type",
                                "loc": ["pool"],
                                "msg": "Input should be a valid string",
                                "input": null,
                                "url": pydantic_url("string_type"),
                            })),
                            Some(Some(_)) => {}
                        }
                        match &input.slots {
                            None => errors.push(serde_json::json!({
                                "type": "missing",
                                "loc": ["slots"],
                                "msg": "Field required",
                                "input": input_value,
                                "url": pydantic_url("missing"),
                            })),
                            Some(None) => errors.push(serde_json::json!({
                                "type": "int_type",
                                "loc": ["slots"],
                                "msg": "Input should be a valid integer",
                                "input": null,
                                "url": pydantic_url("int_type"),
                            })),
                            Some(Some(_)) => {}
                        }
                        match &input.include_deferred {
                            None => errors.push(serde_json::json!({
                                "type": "missing",
                                "loc": ["include_deferred"],
                                "msg": "Field required",
                                "input": input_value,
                                "url": pydantic_url("missing"),
                            })),
                            Some(None) => errors.push(serde_json::json!({
                                "type": "bool_type",
                                "loc": ["include_deferred"],
                                "msg": "Input should be a valid boolean",
                                "input": null,
                                "url": pydantic_url("bool_type"),
                            })),
                            Some(Some(_)) => {}
                        }
                        if !errors.is_empty() {
                            return Ok(api_response(airflow_dags::api_error::unprocessable(
                                errors,
                            )));
                        }
                    }
                    let mut fields = input.present();
                    if mask_truthy {
                        let mask = input.update_mask.as_ref().expect("mask");
                        let allowed: std::collections::HashSet<&str> =
                            mask.iter().map(String::as_str).collect();
                        fields.retain(|field| allowed.contains(field));
                    }
                    let slots = if fields.contains("slots") {
                        input.slots.flatten()
                    } else {
                        None
                    };
                    let description = if fields.contains("description") {
                        input.description.as_ref().map(|value| value.as_deref())
                    } else {
                        None
                    };
                    let include_deferred = if fields.contains("include_deferred") {
                        input.include_deferred.flatten()
                    } else {
                        None
                    };
                    let team_name = if fields.contains("team_name") {
                        input.team_name.as_ref().map(|value| value.as_deref())
                    } else {
                        None
                    };
                    match airflow_conn::update_pool(
                        &path_name,
                        slots,
                        description,
                        include_deferred,
                        team_name,
                    )
                    .await
                    {
                        Ok(pool) => json(
                            StatusCode::OK,
                            serde_json::to_string(&pool).expect("PoolResponse always serialises"),
                        ),
                        Err(err) => server_error(err),
                    }
                }
                Err(err) => server_error(err),
            }
        }
        TeamBody::VariablePost {
            key,
            value,
            description,
            team_name,
        } => match airflow_conn::variable_exists(&key).await {
            Ok(true) => json(
                StatusCode::CONFLICT,
                detail(&format!("The Variable with key: `{key}` already exists")),
            ),
            Ok(false) => match airflow_conn::insert_variable(
                &key,
                &value,
                description.as_deref(),
                team_name.as_deref(),
            )
            .await
            {
                Ok(variable) => json(
                    StatusCode::CREATED,
                    serde_json::to_string(&variable).expect("VariableResponse always serialises"),
                ),
                Err(err) => write_db_error(err),
            },
            Err(err) => server_error(err),
        },
        TeamBody::VariablePatch(input) => {
            if input.key != path_name {
                return Ok(json(
                    StatusCode::BAD_REQUEST,
                    detail("Invalid body, key from request body doesn't match uri parameter"),
                ));
            }
            match airflow_conn::variable(&path_name).await {
                Ok(None) => json(StatusCode::NOT_FOUND, not_found_variable(&path_name)),
                Ok(Some(_)) => {
                    let mut fields: std::collections::HashSet<&str> =
                        ["key", "value"].into_iter().collect();
                    if input.description.is_some() {
                        fields.insert("description");
                    }
                    if input.team_name.is_some() {
                        fields.insert("team_name");
                    }
                    let mask_truthy = input
                        .update_mask
                        .as_ref()
                        .is_some_and(|mask| !mask.is_empty());
                    if mask_truthy {
                        let mask = input.update_mask.as_ref().expect("mask");
                        if mask.iter().any(|field| field == "key") {
                            return Ok(json(
                                StatusCode::BAD_REQUEST,
                                detail(
                                    "Update not allowed: the following fields are immutable and cannot be modified: {'key'}",
                                ),
                            ));
                        }
                        let allowed: std::collections::HashSet<&str> =
                            mask.iter().map(String::as_str).collect();
                        fields.retain(|field| allowed.contains(field));
                    }
                    fields.remove("key");
                    let value = fields.contains("value").then_some(input.value.as_str());
                    let description = if fields.contains("description") {
                        input.description.as_ref().map(|value| value.as_deref())
                    } else {
                        None
                    };
                    let team_name = if fields.contains("team_name") {
                        input.team_name.as_ref().map(|value| value.as_deref())
                    } else {
                        None
                    };
                    match airflow_conn::update_variable_masked(
                        &path_name,
                        value,
                        description,
                        team_name,
                    )
                    .await
                    {
                        Ok(Some(variable)) => json(
                            StatusCode::OK,
                            serde_json::to_string(&variable)
                                .expect("VariableResponse always serialises"),
                        ),
                        Ok(None) => json(StatusCode::NOT_FOUND, not_found_variable(&path_name)),
                        Err(err) => server_error(err),
                    }
                }
                Err(err) => server_error(err),
            }
        }
        TeamBody::ConnectionPost(input) => {
            let description = input.description.flatten();
            let host = input.host.flatten();
            let login = input.login.flatten();
            let schema = input.schema.flatten();
            let extra = input.extra.flatten();
            let team_name = input.team_name.flatten();
            match airflow_conn::insert_connection(
                &input.connection_id,
                &input.conn_type,
                description.as_deref(),
                host.as_deref(),
                login.as_deref(),
                input.password.as_deref(),
                schema.as_deref(),
                input.port.flatten(),
                extra.as_deref(),
                team_name.as_deref(),
            )
            .await
            {
                Ok(connection) => json(
                    StatusCode::CREATED,
                    serde_json::to_string(&connection)
                        .expect("ConnectionResponse always serialises"),
                ),
                Err(err) => write_db_error(err),
            }
        }
        TeamBody::ConnectionPatch(input) => {
            if input.connection_id != path_name {
                return Ok(json(
                    StatusCode::BAD_REQUEST,
                    detail(
                        "The connection_id in the request body does not match the URL parameter",
                    ),
                ));
            }
            match airflow_conn::connection_exists(&path_name).await {
                Ok(false) => json(StatusCode::NOT_FOUND, not_found_connection(&path_name)),
                Ok(true) => {
                    let present = input.present();
                    let mask_truthy = input
                        .update_mask
                        .as_ref()
                        .is_some_and(|mask| !mask.is_empty());
                    let mask = input.update_mask.as_ref();
                    let mut fields = present.clone();
                    fields.remove("connection_id");
                    fields.remove("password");
                    fields.remove("extra");
                    if mask_truthy {
                        let allowed: std::collections::HashSet<&str> =
                            mask.expect("mask").iter().map(String::as_str).collect();
                        fields.retain(|field| allowed.contains(field));
                    }
                    let masked = |field: &str| -> bool {
                        if mask_truthy {
                            mask.expect("mask").iter().any(|item| item == field)
                        } else {
                            present.contains(field)
                        }
                    };
                    let conn_type = fields
                        .contains("conn_type")
                        .then_some(input.conn_type.as_str());
                    let field_string =
                        |field: &str, value: &Option<Option<String>>| -> Option<Option<String>> {
                            if fields.contains(field) {
                                value.clone()
                            } else {
                                None
                            }
                        };
                    let description = field_string("description", &input.description);
                    let host = field_string("host", &input.host);
                    let login = field_string("login", &input.login);
                    let schema = field_string("schema", &input.schema);
                    let port = if fields.contains("port") {
                        input.port
                    } else {
                        None
                    };
                    let team_name = field_string("team_name", &input.team_name);
                    let password = masked("password")
                        .then_some(input.password.as_deref())
                        .flatten();
                    let extra = if masked("extra") {
                        match &input.extra {
                            Some(Some(text)) => Some(Some(text.as_str())),
                            _ => Some(None),
                        }
                    } else {
                        None
                    };
                    match airflow_conn::update_connection_masked(
                        &path_name,
                        conn_type,
                        description.as_ref().map(|value| value.as_deref()),
                        host.as_ref().map(|value| value.as_deref()),
                        login.as_ref().map(|value| value.as_deref()),
                        password,
                        schema.as_ref().map(|value| value.as_deref()),
                        port,
                        extra,
                        team_name.as_ref().map(|value| value.as_deref()),
                    )
                    .await
                    {
                        Ok(connection) => json(
                            StatusCode::OK,
                            serde_json::to_string(&connection)
                                .expect("ConnectionResponse always serialises"),
                        ),
                        Err(err) => server_error(err),
                    }
                }
                Err(err) => server_error(err),
            }
        }
    })
}

fn pool_patch_value(input: &PoolPatchInput) -> serde_json::Value {
    let mut body_dict = serde_json::Map::new();
    if let Some(pool) = &input.pool {
        body_dict.insert(
            "pool".to_string(),
            pool.clone()
                .map_or(serde_json::Value::Null, serde_json::Value::String),
        );
    }
    if let Some(slots) = &input.slots {
        body_dict.insert(
            "slots".to_string(),
            slots.map_or(serde_json::Value::Null, |value| serde_json::json!(value)),
        );
    }
    if let Some(description) = &input.description {
        body_dict.insert(
            "description".to_string(),
            description
                .clone()
                .map_or(serde_json::Value::Null, serde_json::Value::String),
        );
    }
    if let Some(include_deferred) = &input.include_deferred {
        body_dict.insert(
            "include_deferred".to_string(),
            include_deferred.map_or(serde_json::Value::Null, serde_json::Value::Bool),
        );
    }
    if let Some(team_name) = &input.team_name {
        body_dict.insert(
            "team_name".to_string(),
            team_name
                .clone()
                .map_or(serde_json::Value::Null, serde_json::Value::String),
        );
    }
    serde_json::Value::Object(body_dict)
}

fn to_bulk_result(result: airflow_conn::OpResult) -> airflow_dags::bulk::BulkActionResult {
    airflow_dags::bulk::BulkActionResult {
        success: result.success,
        errors: result
            .errors
            .into_iter()
            .map(|error| BulkActionError {
                error: error.error,
                status_code: error.status_code,
            })
            .collect(),
    }
}

fn extend_result(
    slot: &mut Option<airflow_dags::bulk::BulkActionResult>,
    result: airflow_conn::OpResult,
) {
    let target = slot.get_or_insert_with(Default::default);
    let converted = to_bulk_result(result);
    target.success.extend(converted.success);
    target.errors.extend(converted.errors);
}

fn bulk_failure_response(failure: airflow_conn::BulkFailure) -> Response {
    match failure {
        airflow_conn::BulkFailure::UniqueViolation => unique_violation_response(),
        airflow_conn::BulkFailure::Validation(errors) => {
            api_response(airflow_dags::api_error::unprocessable(errors))
        }
        airflow_conn::BulkFailure::Database(err) => {
            eprintln!("airflow: bulk write failed: {err}");
            server_500()
        }
    }
}

enum BulkResource {
    Pool,
    Variable,
    Connection,
}

enum BulkParsed {
    Pools(Vec<ParsedBulkAction<airflow_conn::RestPoolEntity>>),
    Variables(Vec<ParsedBulkAction<airflow_conn::RestVariableEntity>>),
    Connections(Vec<ParsedBulkAction<airflow_conn::ConnectionBulkBody>>),
}

fn parse_bulk(resource: &BulkResource, bytes: &[u8]) -> Result<BulkParsed, airflow_dags::ApiError> {
    match resource {
        BulkResource::Pool => {
            airflow_api_core::admin_write::parse_pool_actions(bytes).map(BulkParsed::Pools)
        }
        BulkResource::Variable => {
            airflow_api_core::admin_write::parse_variable_actions(bytes).map(BulkParsed::Variables)
        }
        BulkResource::Connection => airflow_api_core::admin_write::parse_connection_actions(bytes)
            .map(BulkParsed::Connections),
    }
}

async fn bulk_requirements(
    parsed: &BulkParsed,
) -> Result<
    (
        super::simple_auth::TeamResource,
        Vec<(String, Option<String>)>,
    ),
    AuthError,
> {
    use super::simple_auth::TeamResource;
    match parsed {
        BulkParsed::Pools(actions) => {
            let plan = BulkAuthPlan::new(
                actions,
                |entity| entity.name.as_str(),
                |entity| entity.team_name.clone().flatten(),
            );
            Ok((
                TeamResource::Pool,
                plan.requirements(TeamResource::Pool).await?,
            ))
        }
        BulkParsed::Variables(actions) => {
            let plan = BulkAuthPlan::new(
                actions,
                |entity| entity.key.as_str(),
                |entity| entity.team_name.clone().flatten(),
            );
            Ok((
                TeamResource::Variable,
                plan.requirements(TeamResource::Variable).await?,
            ))
        }
        BulkParsed::Connections(actions) => {
            let plan = BulkAuthPlan::new(
                actions,
                |entity| entity.connection_id.as_str(),
                |entity| entity.team_name.clone().flatten(),
            );
            Ok((
                TeamResource::Connection,
                plan.requirements(TeamResource::Connection).await?,
            ))
        }
    }
}

async fn apply_bulk(parsed: BulkParsed) -> Result<BulkEnvelope, airflow_conn::BulkFailure> {
    let mut db = airflow_conn::begin_bulk().await?;
    let mut envelope = BulkEnvelope::default();
    match parsed {
        BulkParsed::Variables(actions) => {
            for action in actions {
                let result = match action.action {
                    ActionKind::Create => {
                        airflow_conn::bulk_create_variables(
                            &mut db,
                            &action.entities,
                            action.on_existence,
                        )
                        .await?
                    }
                    ActionKind::Update => {
                        airflow_conn::bulk_update_variables(
                            &mut db,
                            &action.entities,
                            action.update_mask.as_deref(),
                            action.on_non_existence,
                        )
                        .await?
                    }
                    ActionKind::Delete => {
                        airflow_conn::bulk_delete_variables(
                            &mut db,
                            &action.keys,
                            action.on_non_existence,
                        )
                        .await?
                    }
                };
                match action.action {
                    ActionKind::Create => extend_result(&mut envelope.create, result),
                    ActionKind::Update => extend_result(&mut envelope.update, result),
                    ActionKind::Delete => extend_result(&mut envelope.delete, result),
                }
            }
        }
        BulkParsed::Connections(actions) => {
            for action in actions {
                let result = match action.action {
                    ActionKind::Create => {
                        airflow_conn::bulk_create_connections(
                            &mut db,
                            &action.entities,
                            action.on_existence,
                        )
                        .await?
                    }
                    ActionKind::Update => {
                        airflow_conn::bulk_update_connections(
                            &mut db,
                            &action.entities,
                            action.on_non_existence,
                        )
                        .await?
                    }
                    ActionKind::Delete => {
                        airflow_conn::bulk_delete_connections(
                            &mut db,
                            &action.keys,
                            action.on_non_existence,
                        )
                        .await?
                    }
                };
                match action.action {
                    ActionKind::Create => extend_result(&mut envelope.create, result),
                    ActionKind::Update => extend_result(&mut envelope.update, result),
                    ActionKind::Delete => extend_result(&mut envelope.delete, result),
                }
            }
        }
        BulkParsed::Pools(actions) => {
            for action in actions {
                let result = match action.action {
                    ActionKind::Create => {
                        airflow_conn::bulk_create_pools(
                            &mut db,
                            &action.entities,
                            action.on_existence,
                        )
                        .await?
                    }
                    ActionKind::Update => {
                        airflow_conn::bulk_update_pools(
                            &mut db,
                            &action.entities,
                            action.update_mask.as_deref(),
                            action.on_non_existence,
                        )
                        .await?
                    }
                    ActionKind::Delete => {
                        airflow_conn::bulk_delete_pools(
                            &mut db,
                            &action.keys,
                            action.on_non_existence,
                        )
                        .await?
                    }
                };
                match action.action {
                    ActionKind::Create => extend_result(&mut envelope.create, result),
                    ActionKind::Update => extend_result(&mut envelope.update, result),
                    ActionKind::Delete => extend_result(&mut envelope.delete, result),
                }
            }
        }
    }
    db.commit().await?;
    Ok(envelope)
}

/// `PATCH /api/v2/{pools,variables,connections}` bulk writes for every auth manager.
pub async fn handle_bulk_write(route: &str, req: Request) -> Result<Response, Box<Request>> {
    let token = crate::auth::token(&req);
    let query = req.uri().query().unwrap_or_default().to_string();
    let caller = crate::auth::caller(&req);
    let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, BODY_LIMIT).await else {
        return Ok(json(
            StatusCode::BAD_REQUEST,
            r#"{"detail":"body too large"}"#.to_string(),
        ));
    };
    if !bytes.is_empty()
        && is_json_content_type(&parts.headers)
        && serde_json::from_slice::<Value>(&bytes).is_err()
        && let Some(response) = json_parse_error(&bytes)
    {
        return Ok(response);
    }
    if let Some(response) = crate::auth::require(token).await {
        return Ok(response);
    }
    let resource = if route.ends_with("/pools") {
        BulkResource::Pool
    } else if route.ends_with("/variables") {
        BulkResource::Variable
    } else {
        BulkResource::Connection
    };
    let event = match resource {
        BulkResource::Pool => "bulk_pools",
        BulkResource::Variable => "bulk_variables",
        BulkResource::Connection => "bulk_connections",
    };
    let log_body = audit_log_body(&parts.headers, &bytes);
    let is_variables = matches!(resource, BulkResource::Variable);

    if is_variables {
        // `variables.py`: action_logging runs before requires_access_variable_bulk.
        crate::action_log::record_parts(
            event,
            "PATCH",
            &query,
            &HashMap::new(),
            log_body,
            user_id.as_deref(),
        )
        .await;
    }
    let parsed = match parse_bulk(&resource, &bytes) {
        Ok(parsed) => parsed,
        Err(error) => {
            if !is_variables {
                // `connections.py`/`pools.py`: body validation happens in the auth dependency,
                // then action_logging still records the rejected request.
                crate::action_log::record_parts(
                    event,
                    "PATCH",
                    &query,
                    &HashMap::new(),
                    log_body,
                    user_id.as_deref(),
                )
                .await;
            }
            return Ok(api_response(error));
        }
    };
    let (team_resource, requirements) = match bulk_requirements(&parsed).await {
        Ok(result) => result,
        Err(error) => return Ok(auth_error_response(error)),
    };
    if let Err(error) = authorize_bulk(caller.as_ref(), team_resource, &requirements).await {
        return Ok(auth_error_response(error));
    }
    if !is_variables {
        // `connections.py`/`pools.py`: auth runs before action_logging.
        crate::action_log::record_parts(
            event,
            "PATCH",
            &query,
            &HashMap::new(),
            log_body,
            user_id.as_deref(),
        )
        .await;
    }
    match apply_bulk(parsed).await {
        Ok(envelope) => Ok(json(StatusCode::OK, envelope.to_json())),
        Err(failure) => Ok(bulk_failure_response(failure)),
    }
}

/// Rebuilds a request whose body was read, keeping method, URI and headers for the reference.
struct Rebuilt<'a> {
    parts: &'a Parts,
    body: Bytes,
}

impl<'a> Rebuilt<'a> {
    fn new(parts: &'a Parts, body: Bytes) -> Self {
        Self { parts, body }
    }

    fn request(self) -> Request {
        let mut request = Request::builder()
            .method(self.parts.method.clone())
            .uri(self.parts.uri.clone())
            .version(self.parts.version);
        for (name, value) in &self.parts.headers {
            request = request.header(name, value);
        }
        request
            .body(Body::from(self.body))
            .unwrap_or_else(|_| Request::new(Body::empty()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_requested_executor_matches_alias_path_or_class() {
        let configured =
            airflow_config::executor::parse_executor_names("LocalExecutor,mine:a.b.Custom", false)
                .expect("valid executors");
        for name in ["LocalExecutor", "mine", "a.b.Custom", "Custom"] {
            assert_eq!(unconfigured_executor(name, &configured), None, "{name}");
        }
        assert_eq!(
            unconfigured_executor("Nope", &configured).as_deref(),
            Some(
                "Executor 'Nope' is not configured. Configured executors: ['LocalExecutor', 'mine']"
            )
        );
    }
}
