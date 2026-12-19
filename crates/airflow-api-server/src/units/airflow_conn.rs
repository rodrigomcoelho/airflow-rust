//! Glue from the front door to `airflow-conn`: pools, variables and connections.
//!
//! Auth is enforced here (ADR-027); masking and redaction live in the unit.

use std::collections::HashMap;

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::request::Parts;
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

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

/// Non-GET writes (pools and variables). `Err(request)` hands the untouched request back to the
/// reference, for the shapes the unit declines (body validation, `update_mask`, duplicate 409s
/// whose body carries the database constraint name).
pub async fn handle_write(
    route: &str,
    params: HashMap<String, String>,
    req: Request,
) -> Result<Response, Box<Request>> {
    if super::simple_auth::multi_team_enabled() {
        return handle_team_write(route, params, req).await;
    }
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return Ok(response);
    }
    if let Some(response) = crate::auth::authorize(
        route,
        req.method().as_str(),
        crate::auth::caller(&req),
        &params,
    )
    .await
    {
        return Ok(response);
    }
    let name = params
        .get("pool_name")
        .or_else(|| params.get("variable_key"))
        .or_else(|| params.get("connection_id"))
        .cloned()
        .unwrap_or_default();
    if req.method() == Method::DELETE {
        if route.contains("connections") {
            return Ok(match airflow_conn::delete_connection_row(&name).await {
                Ok(true) => StatusCode::NO_CONTENT.into_response(),
                Ok(false) => json(StatusCode::NOT_FOUND, not_found_connection(&name)),
                Err(err) => server_error(err),
            });
        }
        if route.contains("variables") {
            return Ok(match airflow_conn::delete_variable_row(&name).await {
                Ok(true) => StatusCode::NO_CONTENT.into_response(),
                Ok(false) => json(StatusCode::NOT_FOUND, not_found_variable(&name)),
                Err(err) => server_error(err),
            });
        }
        if name == "default_pool" {
            return Ok(json(
                StatusCode::BAD_REQUEST,
                detail("Default Pool can't be deleted"),
            ));
        }
        return Ok(match airflow_conn::delete_pool(&name).await {
            Ok(true) => StatusCode::NO_CONTENT.into_response(),
            Ok(false) => json(StatusCode::NOT_FOUND, not_found_pool(&name)),
            Err(err) => server_error(err),
        });
    }

    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 1 << 20).await else {
        return Err(Box::new(Rebuilt::new(&parts, Bytes::new()).request()));
    };
    let decline = |parts: &Parts| Err(Box::new(Rebuilt::new(parts, bytes.clone()).request()));
    let Ok(serde_json::Value::Object(map)) = serde_json::from_slice(&bytes) else {
        return decline(&parts);
    };

    if route.contains("connections") {
        if req_method_is_patch(&parts) {
            if parts
                .uri
                .query()
                .is_some_and(|query| query.contains("update_mask"))
            {
                return decline(&parts);
            }
            if map.keys().any(|field| {
                !matches!(
                    field.as_str(),
                    "connection_id"
                        | "conn_type"
                        | "description"
                        | "host"
                        | "login"
                        | "password"
                        | "schema"
                        | "port"
                        | "extra"
                        | "team_name"
                )
            }) {
                return decline(&parts);
            }
            let Some(serde_json::Value::String(body_conn_id)) = map.get("connection_id") else {
                return decline(&parts);
            };
            if body_conn_id != &name {
                return Ok(json(
                    StatusCode::BAD_REQUEST,
                    detail(
                        "The connection_id in the request body does not match the URL parameter",
                    ),
                ));
            }
            let Some(serde_json::Value::String(conn_type)) = map.get("conn_type") else {
                return decline(&parts);
            };
            let optional = |field: &str| match map.get(field) {
                None => Ok(None),
                Some(serde_json::Value::Null) => Ok(Some(None)),
                Some(serde_json::Value::String(text)) => Ok(Some(Some(text.as_str()))),
                Some(_) => Err(()),
            };
            let (Ok(description), Ok(host), Ok(login), Ok(schema)) = (
                optional("description"),
                optional("host"),
                optional("login"),
                optional("schema"),
            ) else {
                return decline(&parts);
            };
            let password = match map.get("password") {
                None | Some(serde_json::Value::Null) => None,
                Some(serde_json::Value::String(text)) => Some(text.as_str()),
                Some(_) => return decline(&parts),
            };
            let port = match map.get("port") {
                None => None,
                Some(serde_json::Value::Null) => Some(None),
                Some(value) => match value.as_i64().and_then(|port| i32::try_from(port).ok()) {
                    Some(port) => Some(Some(port)),
                    None => return decline(&parts),
                },
            };
            let extra = match map.get("extra") {
                None => None,
                Some(serde_json::Value::Null) => Some(None),
                Some(serde_json::Value::String(text)) if text.is_empty() => Some(Some("{}")),
                Some(serde_json::Value::String(text)) => {
                    match serde_json::from_str::<serde_json::Value>(text) {
                        Ok(serde_json::Value::Object(_)) => Some(Some(text.as_str())),
                        _ => return decline(&parts),
                    }
                }
                Some(_) => return decline(&parts),
            };
            if map.get("team_name").is_some_and(|value| !value.is_null()) {
                return decline(&parts);
            }
            return Ok(match airflow_conn::connection_exists(&name).await {
                Ok(false) => json(StatusCode::NOT_FOUND, not_found_connection(&name)),
                Ok(true) => {
                    match airflow_conn::update_connection(
                        &name,
                        conn_type,
                        description,
                        host,
                        login,
                        password,
                        schema,
                        port,
                        extra,
                        None,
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
            });
        }
        if map.keys().any(|field| {
            !matches!(
                field.as_str(),
                "connection_id"
                    | "conn_type"
                    | "description"
                    | "host"
                    | "login"
                    | "password"
                    | "schema"
                    | "port"
                    | "extra"
                    | "team_name"
            )
        }) {
            return decline(&parts);
        }
        let Some(serde_json::Value::String(body_conn_id)) = map.get("connection_id") else {
            return decline(&parts);
        };
        if body_conn_id.chars().count() > 200
            || !body_conn_id
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '-'))
        {
            return decline(&parts);
        }
        let Some(serde_json::Value::String(conn_type)) = map.get("conn_type") else {
            return decline(&parts);
        };
        let optional = |field: &str| match map.get(field) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::String(text)) => Ok(Some(text.as_str())),
            Some(_) => Err(()),
        };
        let (Ok(description), Ok(host), Ok(login), Ok(password), Ok(schema)) = (
            optional("description"),
            optional("host"),
            optional("login"),
            optional("password"),
            optional("schema"),
        ) else {
            return decline(&parts);
        };
        let port = match map.get("port") {
            None | Some(serde_json::Value::Null) => None,
            Some(value) => match value.as_i64().and_then(|port| i32::try_from(port).ok()) {
                Some(port) => Some(port),
                None => return decline(&parts),
            },
        };
        let extra = match map.get("extra") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(text)) if text.is_empty() => Some("{}"),
            Some(serde_json::Value::String(text)) => {
                match serde_json::from_str::<serde_json::Value>(text) {
                    Ok(serde_json::Value::Object(_)) => Some(text.as_str()),
                    _ => return decline(&parts),
                }
            }
            Some(_) => return decline(&parts),
        };
        if map.get("team_name").is_some_and(|value| !value.is_null()) {
            return decline(&parts);
        }
        match airflow_conn::connection_exists(body_conn_id).await {
            Ok(true) => return decline(&parts),
            Ok(false) => {}
            Err(_) => return decline(&parts),
        }
        return Ok(
            match airflow_conn::insert_connection(
                body_conn_id,
                conn_type,
                description,
                host,
                login,
                password,
                schema,
                port,
                extra,
                None,
            )
            .await
            {
                Ok(connection) => json(
                    StatusCode::CREATED,
                    serde_json::to_string(&connection)
                        .expect("ConnectionResponse always serialises"),
                ),
                Err(_) => return decline(&parts),
            },
        );
    }

    if route.contains("variables") {
        // VariableBody: `key` and `value` are required; a non-string value is stringified by the
        // reference's validator, so the unit declines it instead of guessing.
        if map.keys().any(|field| {
            !matches!(
                field.as_str(),
                "key" | "value" | "description" | "team_name"
            )
        }) {
            return decline(&parts);
        }
        let Some(serde_json::Value::String(body_key)) = map.get("key") else {
            return decline(&parts);
        };
        let Some(serde_json::Value::String(value)) = map.get("value") else {
            return decline(&parts);
        };
        if body_key != &name && req_method_is_patch(&parts) {
            return Ok(json(
                StatusCode::BAD_REQUEST,
                detail("Invalid body, key from request body doesn't match uri parameter"),
            ));
        }
        if body_key.chars().count() > 250 || !body_key.chars().any(|c| !c.is_whitespace()) {
            return decline(&parts);
        }
        if map.get("team_name").is_some_and(|value| !value.is_null()) {
            return decline(&parts);
        }
        // Absent `description` keeps the stored one (`model_fields_set`); an explicit null clears it.
        let description = match map.get("description") {
            None => None,
            Some(serde_json::Value::Null) => Some(None),
            Some(serde_json::Value::String(text)) => Some(Some(text.as_str())),
            Some(_) => return decline(&parts),
        };
        if req_method_is_patch(&parts) {
            if parts
                .uri
                .query()
                .is_some_and(|query| query.contains("update_mask"))
            {
                return decline(&parts);
            }
            return Ok(match airflow_conn::variable(&name).await {
                Ok(None) => json(StatusCode::NOT_FOUND, not_found_variable(&name)),
                Ok(Some(_)) => {
                    match airflow_conn::update_variable(&name, value, description).await {
                        Ok(variable) => json(
                            StatusCode::OK,
                            serde_json::to_string(&variable)
                                .expect("VariableResponse always serialises"),
                        ),
                        Err(err) => server_error(err),
                    }
                }
                Err(err) => server_error(err),
            });
        }
        match airflow_conn::variable_exists(body_key).await {
            Ok(true) => {
                return Ok(json(
                    StatusCode::CONFLICT,
                    detail(&format!(
                        "The Variable with key: `{body_key}` already exists"
                    )),
                ));
            }
            Ok(false) => {}
            Err(_) => return decline(&parts),
        }
        return Ok(
            match airflow_conn::insert_variable(body_key, value, description.flatten(), None).await
            {
                Ok(variable) => json(
                    StatusCode::CREATED,
                    serde_json::to_string(&variable).expect("VariableResponse always serialises"),
                ),
                Err(_) => return decline(&parts),
            },
        );
    }

    if req_method_is_patch(&parts) && route.ends_with("{pool_name}") {
        if parts
            .uri
            .query()
            .is_some_and(|query| query.contains("update_mask"))
        {
            return decline(&parts);
        }
        // The default pool only accepts a masked patch; leave it to the reference.
        if name == "default_pool" {
            return decline(&parts);
        }
        if map.keys().any(|field| {
            !matches!(
                field.as_str(),
                "pool" | "slots" | "description" | "include_deferred" | "team_name"
            )
        }) {
            return decline(&parts);
        }
        let Some(serde_json::Value::String(body_pool)) = map.get("pool") else {
            return decline(&parts);
        };
        if body_pool != &name {
            return Ok(json(
                StatusCode::BAD_REQUEST,
                detail("Invalid body, pool name from request body doesn't match uri parameter"),
            ));
        }
        // `update_orm_from_pydantic` re-validates the provided subset as `BasePool`, which
        // requires slots and include_deferred (`services/public/pools.py:78-103`).
        let Some(slots) = map
            .get("slots")
            .and_then(serde_json::Value::as_i64)
            .filter(|slots| *slots >= -1)
        else {
            return decline(&parts);
        };
        let Some(include_deferred) = map
            .get("include_deferred")
            .and_then(serde_json::Value::as_bool)
        else {
            return decline(&parts);
        };
        let description = match map.get("description") {
            None => None,
            Some(serde_json::Value::Null) => Some(None),
            Some(serde_json::Value::String(text)) => Some(Some(text.as_str())),
            Some(_) => return decline(&parts),
        };
        if map.get("team_name").is_some_and(|value| !value.is_null()) {
            return decline(&parts);
        }
        return Ok(match airflow_conn::pool_exists(&name).await {
            Ok(false) => json(StatusCode::NOT_FOUND, not_found_pool(&name)),
            Ok(true) => {
                match airflow_conn::update_pool(
                    &name,
                    Some(slots),
                    description,
                    Some(include_deferred),
                    None,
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
        });
    }

    if !req_method_is_post(&parts) || !route.ends_with("pools") {
        return decline(&parts);
    }
    if map.keys().any(|key| {
        !matches!(
            key.as_str(),
            "name" | "slots" | "description" | "include_deferred" | "team_name"
        )
    }) {
        return decline(&parts);
    }
    let Some(serde_json::Value::String(pool_name)) = map.get("name") else {
        return decline(&parts);
    };
    if pool_name.trim().is_empty() || pool_name.chars().count() > 256 {
        return decline(&parts);
    }
    if map.get("team_name").is_some_and(|value| !value.is_null()) {
        // `multi_team` is off in the compose; the reference answers a 422.
        return decline(&parts);
    }
    let Some(slots) = map.get("slots").and_then(serde_json::Value::as_i64) else {
        return decline(&parts);
    };
    if slots < -1 {
        return decline(&parts);
    }
    let description = match map.get("description") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(text)) => Some(text.as_str()),
        Some(_) => return decline(&parts),
    };
    let include_deferred = match map.get("include_deferred") {
        None => false,
        Some(serde_json::Value::Bool(value)) => *value,
        Some(_) => return decline(&parts),
    };
    match airflow_conn::pool_exists(pool_name).await {
        Ok(true) => return decline(&parts),
        Ok(false) => {}
        Err(_) => return decline(&parts),
    }
    match airflow_conn::insert_pool(pool_name, slots, description, include_deferred, None).await {
        Ok(pool) => Ok(json(
            StatusCode::CREATED,
            serde_json::to_string(&pool).expect("PoolResponse always serialises"),
        )),
        Err(_) => decline(&parts),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum TeamPatch {
    Absent,
    Clear,
    Set(String),
}

impl TeamPatch {
    fn update(&self) -> Option<Option<&str>> {
        match self {
            TeamPatch::Absent => None,
            TeamPatch::Clear => Some(None),
            TeamPatch::Set(value) => Some(Some(value.as_str())),
        }
    }
}

fn parse_team_post(map: &serde_json::Map<String, serde_json::Value>) -> Option<Option<String>> {
    match map.get("team_name") {
        None | Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) if text.chars().count() <= 50 => {
            Some(Some(text.clone()))
        }
        _ => None,
    }
}

fn parse_team_patch(map: &serde_json::Map<String, serde_json::Value>) -> Option<TeamPatch> {
    match map.get("team_name") {
        None => Some(TeamPatch::Absent),
        Some(serde_json::Value::Null) => Some(TeamPatch::Clear),
        Some(serde_json::Value::String(text)) if text.chars().count() <= 50 => {
            Some(TeamPatch::Set(text.clone()))
        }
        _ => None,
    }
}

enum TeamBody {
    PoolPost {
        name: String,
        slots: i64,
        description: Option<String>,
        include_deferred: bool,
        team_name: Option<String>,
    },
    PoolPatch {
        pool: String,
        slots: i64,
        description: Option<Option<String>>,
        include_deferred: bool,
        team_name: TeamPatch,
    },
    VariablePost {
        key: String,
        value: String,
        description: Option<String>,
        team_name: Option<String>,
    },
    VariablePatch {
        key: String,
        value: String,
        description: Option<Option<String>>,
        team_name: TeamPatch,
    },
    ConnectionPost {
        connection_id: String,
        conn_type: String,
        description: Option<String>,
        host: Option<String>,
        login: Option<String>,
        password: Option<String>,
        schema: Option<String>,
        port: Option<i32>,
        extra: Option<String>,
        team_name: Option<String>,
    },
    ConnectionPatch {
        connection_id: String,
        conn_type: String,
        description: Option<Option<String>>,
        host: Option<Option<String>>,
        login: Option<Option<String>>,
        password: Option<String>,
        schema: Option<Option<String>>,
        port: Option<Option<i32>>,
        extra: Option<Option<String>>,
        team_name: TeamPatch,
    },
}

fn parse_pool_post(map: &serde_json::Map<String, serde_json::Value>) -> Option<TeamBody> {
    if map.keys().any(|key| {
        !matches!(
            key.as_str(),
            "name" | "slots" | "description" | "include_deferred" | "team_name"
        )
    }) {
        return None;
    }
    let serde_json::Value::String(name) = map.get("name")? else {
        return None;
    };
    if name.trim().is_empty() || name.chars().count() > 256 {
        return None;
    }
    let slots = map.get("slots")?.as_i64()?;
    if slots < -1 {
        return None;
    }
    let description = match map.get("description") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(text)) => Some(text.clone()),
        Some(_) => return None,
    };
    let include_deferred = match map.get("include_deferred") {
        None => false,
        Some(serde_json::Value::Bool(value)) => *value,
        Some(_) => return None,
    };
    let team_name = parse_team_post(map)?;
    Some(TeamBody::PoolPost {
        name: name.clone(),
        slots,
        description,
        include_deferred,
        team_name,
    })
}

fn parse_pool_patch(
    map: &serde_json::Map<String, serde_json::Value>,
    name: &str,
    update_mask: bool,
) -> Option<TeamBody> {
    if update_mask || name == "default_pool" {
        return None;
    }
    if map.keys().any(|field| {
        !matches!(
            field.as_str(),
            "pool" | "slots" | "description" | "include_deferred" | "team_name"
        )
    }) {
        return None;
    }
    let serde_json::Value::String(pool) = map.get("pool")? else {
        return None;
    };
    let slots = map.get("slots")?.as_i64()?;
    if slots < -1 {
        return None;
    }
    let include_deferred = map.get("include_deferred")?.as_bool()?;
    let description = match map.get("description") {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) => Some(Some(text.clone())),
        Some(_) => return None,
    };
    let team_name = parse_team_patch(map)?;
    Some(TeamBody::PoolPatch {
        pool: pool.clone(),
        slots,
        description,
        include_deferred,
        team_name,
    })
}

fn parse_variable(
    map: &serde_json::Map<String, serde_json::Value>,
    patch: bool,
    update_mask: bool,
) -> Option<TeamBody> {
    if patch && update_mask {
        return None;
    }
    if map.keys().any(|field| {
        !matches!(
            field.as_str(),
            "key" | "value" | "description" | "team_name"
        )
    }) {
        return None;
    }
    let serde_json::Value::String(key) = map.get("key")? else {
        return None;
    };
    let serde_json::Value::String(value) = map.get("value")? else {
        return None;
    };
    if key.chars().count() > 250 || !key.chars().any(|c| !c.is_whitespace()) {
        return None;
    }
    let description = match map.get("description") {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) => Some(Some(text.clone())),
        Some(_) => return None,
    };
    if patch {
        // `team_name` is validated with the other team rules after the action log; a non-string
        // value is a 400 from that check, not a handler decline.
        let team_name = match map.get("team_name") {
            Some(serde_json::Value::String(text)) => TeamPatch::Set(text.clone()),
            Some(serde_json::Value::Null) => TeamPatch::Clear,
            _ => TeamPatch::Absent,
        };
        Some(TeamBody::VariablePatch {
            key: key.clone(),
            value: value.clone(),
            description,
            team_name,
        })
    } else {
        let team_name = match map.get("team_name") {
            Some(serde_json::Value::String(text)) => Some(text.clone()),
            _ => None,
        };
        Some(TeamBody::VariablePost {
            key: key.clone(),
            value: value.clone(),
            description: description.flatten(),
            team_name,
        })
    }
}

fn parse_extra_post(value: Option<&serde_json::Value>) -> Option<Option<String>> {
    match value {
        None | Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) if text.is_empty() => Some(Some("{}".to_string())),
        Some(serde_json::Value::String(text)) => {
            match serde_json::from_str::<serde_json::Value>(text) {
                Ok(serde_json::Value::Object(_)) => Some(Some(text.clone())),
                _ => None,
            }
        }
        Some(_) => None,
    }
}

fn parse_extra_patch(value: Option<&serde_json::Value>) -> Option<Option<Option<String>>> {
    match value {
        None => Some(None),
        Some(serde_json::Value::Null) => Some(Some(None)),
        Some(serde_json::Value::String(text)) if text.is_empty() => {
            Some(Some(Some("{}".to_string())))
        }
        Some(serde_json::Value::String(text)) => {
            match serde_json::from_str::<serde_json::Value>(text) {
                Ok(serde_json::Value::Object(_)) => Some(Some(Some(text.clone()))),
                _ => None,
            }
        }
        Some(_) => None,
    }
}

fn parse_connection_post(map: &serde_json::Map<String, serde_json::Value>) -> Option<TeamBody> {
    if map.keys().any(|field| {
        !matches!(
            field.as_str(),
            "connection_id"
                | "conn_type"
                | "description"
                | "host"
                | "login"
                | "password"
                | "schema"
                | "port"
                | "extra"
                | "team_name"
        )
    }) {
        return None;
    }
    let serde_json::Value::String(connection_id) = map.get("connection_id")? else {
        return None;
    };
    if connection_id.is_empty()
        || connection_id.chars().count() > 200
        || !connection_id
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '-'))
    {
        return None;
    }
    let serde_json::Value::String(conn_type) = map.get("conn_type")? else {
        return None;
    };
    let optional = |field: &str| match map.get(field) {
        None | Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) => Some(Some(text.clone())),
        Some(_) => None,
    };
    let description = optional("description")?;
    let host = optional("host")?;
    let login = optional("login")?;
    let password = optional("password")?;
    let schema = optional("schema")?;
    let port = match map.get("port") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(i32::try_from(value.as_i64()?).ok()?),
    };
    let extra = parse_extra_post(map.get("extra"))?;
    let team_name = parse_team_post(map)?;
    Some(TeamBody::ConnectionPost {
        connection_id: connection_id.clone(),
        conn_type: conn_type.clone(),
        description,
        host,
        login,
        password,
        schema,
        port,
        extra,
        team_name,
    })
}

fn parse_connection_patch(
    map: &serde_json::Map<String, serde_json::Value>,
    update_mask: bool,
) -> Option<TeamBody> {
    if update_mask {
        return None;
    }
    if map.keys().any(|field| {
        !matches!(
            field.as_str(),
            "connection_id"
                | "conn_type"
                | "description"
                | "host"
                | "login"
                | "password"
                | "schema"
                | "port"
                | "extra"
                | "team_name"
        )
    }) {
        return None;
    }
    let serde_json::Value::String(connection_id) = map.get("connection_id")? else {
        return None;
    };
    if connection_id.is_empty()
        || connection_id.chars().count() > 200
        || !connection_id
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '-'))
    {
        return None;
    }
    let serde_json::Value::String(conn_type) = map.get("conn_type")? else {
        return None;
    };
    let optional = |field: &str| match map.get(field) {
        None => Some(None),
        Some(serde_json::Value::Null) => Some(Some(None)),
        Some(serde_json::Value::String(text)) => Some(Some(Some(text.clone()))),
        Some(_) => None,
    };
    let description = optional("description")?;
    let host = optional("host")?;
    let login = optional("login")?;
    let schema = optional("schema")?;
    let password = match map.get("password") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(text)) => Some(text.clone()),
        Some(_) => return None,
    };
    let port = match map.get("port") {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(value) => Some(Some(i32::try_from(value.as_i64()?).ok()?)),
    };
    let extra = parse_extra_patch(map.get("extra"))?;
    let team_name = parse_team_patch(map)?;
    Some(TeamBody::ConnectionPatch {
        connection_id: connection_id.clone(),
        conn_type: conn_type.clone(),
        description,
        host,
        login,
        password,
        schema,
        port,
        extra,
        team_name,
    })
}

async fn check_team_write(
    caller: Option<&airflow_auth::Claims>,
    method: &str,
    resource: super::simple_auth::TeamResource,
    path_id: Option<&str>,
    body: &[u8],
) -> Result<(), Response> {
    let Some(caller) = caller else {
        return Err(forbidden());
    };
    let Some(user) = airflow_auth::simple::User::from_claims(caller) else {
        return Err(forbidden());
    };
    match super::simple_auth::authorize_team_write(&user, method, resource, path_id, body).await {
        Ok(()) => Ok(()),
        Err(super::simple_auth::TeamWriteError::BadRequest(message)) => {
            Err(json(StatusCode::BAD_REQUEST, detail(&message)))
        }
        Err(super::simple_auth::TeamWriteError::Forbidden) => Err(forbidden()),
        Err(super::simple_auth::TeamWriteError::Internal(err)) => Err(server_error(err)),
    }
}

async fn handle_team_write(
    route: &str,
    params: HashMap<String, String>,
    req: Request,
) -> Result<Response, Box<Request>> {
    use super::simple_auth::TeamResource;
    use serde_json::Value;

    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return Ok(response);
    }
    let method = req.method().clone();
    let query = req.uri().query().unwrap_or_default().to_string();
    let caller = crate::auth::caller(&req);
    let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 1 << 20).await else {
        return Err(Box::new(Rebuilt::new(&parts, Bytes::new()).request()));
    };
    let decline = || -> Result<Response, Box<Request>> {
        Err(Box::new(Rebuilt::new(&parts, bytes.clone()).request()))
    };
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
        _ => return decline(),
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
        _ => return decline(),
    };
    let log_body: &[u8] = if parts
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("application/json"))
    {
        &bytes
    } else {
        &[]
    };

    if method == Method::DELETE {
        match resource {
            TeamResource::Variable => {
                crate::action_log::record_parts(
                    event,
                    "DELETE",
                    &query,
                    &params,
                    log_body,
                    user_id.as_deref(),
                )
                .await;
                if let Err(response) =
                    check_team_write(caller.as_ref(), "DELETE", resource, path_id, &[]).await
                {
                    return Ok(response);
                }
            }
            _ => {
                if let Err(response) =
                    check_team_write(caller.as_ref(), "DELETE", resource, path_id, &[]).await
                {
                    return Ok(response);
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

    let parsed = if resource == TeamResource::Variable {
        match serde_json::from_slice::<Value>(&bytes) {
            Err(_) if !bytes.is_empty() => {
                crate::action_log::record_parts(
                    event,
                    method.as_str(),
                    &query,
                    &params,
                    log_body,
                    user_id.as_deref(),
                )
                .await;
                return match check_team_write(
                    caller.as_ref(),
                    resource_method,
                    resource,
                    path_id,
                    &bytes,
                )
                .await
                {
                    Err(response) => Ok(response),
                    Ok(()) => decline(),
                };
            }
            Ok(Value::Object(map)) => {
                let update_mask = query.contains("update_mask");
                match parse_variable(&map, method == Method::PATCH, update_mask) {
                    Some(body) => body,
                    None => return decline(),
                }
            }
            _ => return decline(),
        }
    } else {
        if let Err(response) =
            check_team_write(caller.as_ref(), resource_method, resource, path_id, &bytes).await
        {
            return Ok(response);
        }
        let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(&bytes) else {
            return decline();
        };
        let update_mask = query.contains("update_mask");
        let parsed = match (resource, method.as_str()) {
            (TeamResource::Pool, "POST") => parse_pool_post(&map),
            (TeamResource::Pool, "PATCH") => parse_pool_patch(&map, &path_name, update_mask),
            (TeamResource::Connection, "POST") => parse_connection_post(&map),
            (TeamResource::Connection, "PATCH") => parse_connection_patch(&map, update_mask),
            _ => None,
        };
        match parsed {
            Some(body) => body,
            None => return decline(),
        }
    };

    if resource == TeamResource::Pool
        && method == Method::POST
        && let TeamBody::PoolPost { name, .. } = &parsed
    {
        match airflow_conn::pool_exists(name).await {
            Ok(true) | Err(_) => return decline(),
            Ok(false) => {}
        }
    }
    if resource == TeamResource::Connection
        && method == Method::POST
        && let TeamBody::ConnectionPost { connection_id, .. } = &parsed
    {
        match airflow_conn::connection_exists(connection_id).await {
            Ok(true) | Err(_) => return decline(),
            Ok(false) => {}
        }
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
        if let Err(response) =
            check_team_write(caller.as_ref(), resource_method, resource, path_id, &bytes).await
        {
            return Ok(response);
        }
    } else {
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

    Ok(match parsed {
        TeamBody::PoolPost {
            name,
            slots,
            description,
            include_deferred,
            team_name,
        } => match airflow_conn::insert_pool(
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
            Err(err) => server_error(err),
        },
        TeamBody::PoolPatch {
            pool,
            slots,
            description,
            include_deferred,
            team_name,
        } => {
            if pool != path_name {
                return Ok(json(
                    StatusCode::BAD_REQUEST,
                    detail("Invalid body, pool name from request body doesn't match uri parameter"),
                ));
            }
            match airflow_conn::pool_exists(&path_name).await {
                Ok(false) => json(StatusCode::NOT_FOUND, not_found_pool(&path_name)),
                Ok(true) => match airflow_conn::update_pool(
                    &path_name,
                    Some(slots),
                    description.as_ref().map(|value| value.as_deref()),
                    Some(include_deferred),
                    team_name.update(),
                )
                .await
                {
                    Ok(pool) => json(
                        StatusCode::OK,
                        serde_json::to_string(&pool).expect("PoolResponse always serialises"),
                    ),
                    Err(err) => server_error(err),
                },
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
                Err(err) => server_error(err),
            },
            Err(err) => server_error(err),
        },
        TeamBody::VariablePatch {
            key,
            value,
            description,
            team_name,
        } => {
            if key != path_name {
                return Ok(json(
                    StatusCode::BAD_REQUEST,
                    detail("Invalid body, key from request body doesn't match uri parameter"),
                ));
            }
            match airflow_conn::variable(&path_name).await {
                Ok(None) => json(StatusCode::NOT_FOUND, not_found_variable(&path_name)),
                Ok(Some(_)) => match airflow_conn::update_variable_masked(
                    &path_name,
                    Some(&value),
                    description.as_ref().map(|value| value.as_deref()),
                    team_name.update(),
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
                },
                Err(err) => server_error(err),
            }
        }
        TeamBody::ConnectionPost {
            connection_id,
            conn_type,
            description,
            host,
            login,
            password,
            schema,
            port,
            extra,
            team_name,
        } => match airflow_conn::insert_connection(
            &connection_id,
            &conn_type,
            description.as_deref(),
            host.as_deref(),
            login.as_deref(),
            password.as_deref(),
            schema.as_deref(),
            port,
            extra.as_deref(),
            team_name.as_deref(),
        )
        .await
        {
            Ok(connection) => json(
                StatusCode::CREATED,
                serde_json::to_string(&connection).expect("ConnectionResponse always serialises"),
            ),
            Err(err) => server_error(err),
        },
        TeamBody::ConnectionPatch {
            connection_id,
            conn_type,
            description,
            host,
            login,
            password,
            schema,
            port,
            extra,
            team_name,
        } => {
            if connection_id != path_name {
                return Ok(json(
                    StatusCode::BAD_REQUEST,
                    detail(
                        "The connection_id in the request body does not match the URL parameter",
                    ),
                ));
            }
            match airflow_conn::connection_exists(&path_name).await {
                Ok(false) => json(StatusCode::NOT_FOUND, not_found_connection(&path_name)),
                Ok(true) => match airflow_conn::update_connection(
                    &path_name,
                    &conn_type,
                    description.as_ref().map(|value| value.as_deref()),
                    host.as_ref().map(|value| value.as_deref()),
                    login.as_ref().map(|value| value.as_deref()),
                    password.as_deref(),
                    schema.as_ref().map(|value| value.as_deref()),
                    port,
                    extra.as_ref().map(|value| value.as_deref()),
                    team_name.update(),
                )
                .await
                {
                    Ok(connection) => json(
                        StatusCode::OK,
                        serde_json::to_string(&connection)
                            .expect("ConnectionResponse always serialises"),
                    ),
                    Err(err) => server_error(err),
                },
                Err(err) => server_error(err),
            }
        }
    })
}

fn req_method_is_post(parts: &Parts) -> bool {
    parts.method == Method::POST
}

fn req_method_is_patch(parts: &Parts) -> bool {
    parts.method == Method::PATCH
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
    use serde_json::json;

    #[test]
    fn team_names_are_tri_state_on_patch_and_nullable_on_post() {
        let absent = serde_json::Map::new();
        assert_eq!(parse_team_patch(&absent), Some(TeamPatch::Absent));
        assert_eq!(parse_team_post(&absent), Some(None));
        let clear = json!({"team_name": null})
            .as_object()
            .cloned()
            .expect("object");
        assert_eq!(parse_team_patch(&clear), Some(TeamPatch::Clear));
        assert_eq!(parse_team_post(&clear), Some(None));
        let value = json!({"team_name": "team_a"})
            .as_object()
            .cloned()
            .expect("object");
        assert_eq!(
            parse_team_patch(&value),
            Some(TeamPatch::Set("team_a".into()))
        );
        assert_eq!(parse_team_post(&value), Some(Some("team_a".into())));
        let empty = json!({"team_name": ""})
            .as_object()
            .cloned()
            .expect("object");
        assert_eq!(
            parse_team_patch(&empty),
            Some(TeamPatch::Set(String::new()))
        );
        assert_eq!(parse_team_post(&empty), Some(Some(String::new())));
        assert_eq!(
            parse_team_patch(&json!({"team_name": 1}).as_object().unwrap().clone()),
            None
        );
        assert_eq!(
            parse_team_post(&json!({"team_name": 1}).as_object().unwrap().clone()),
            None
        );
    }

    #[test]
    fn variable_shape_leaves_team_validation_to_the_shared_check() {
        let body = json!({"key": "k", "value": "v", "team_name": 123});
        let parsed = parse_variable(body.as_object().unwrap(), false, false).expect("shape");
        assert!(matches!(
            parsed,
            TeamBody::VariablePost {
                team_name: None,
                ..
            }
        ));
        let unknown = json!({"key": "k", "value": "v", "extra": 1});
        assert!(parse_variable(unknown.as_object().unwrap(), false, false).is_none());
    }
}
