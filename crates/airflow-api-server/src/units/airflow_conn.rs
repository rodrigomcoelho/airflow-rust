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

struct ParsedVariableAction {
    action: airflow_dags::bulk::ActionKind,
    on_existence: airflow_api_core::admin::BulkOnExistence,
    on_non_existence: airflow_api_core::admin::BulkOnNonExistence,
    update_mask: Option<Vec<String>>,
    entities: Vec<airflow_api_core::admin::RestVariableEntity>,
    keys: Vec<String>,
}

struct ParsedConnectionAction {
    action: airflow_dags::bulk::ActionKind,
    on_existence: airflow_api_core::admin::BulkOnExistence,
    on_non_existence: airflow_api_core::admin::BulkOnNonExistence,
    entities: Vec<airflow_conn::ConnectionBulkBody>,
    keys: Vec<String>,
}

fn map_on_existence(
    value: airflow_dags::bulk::OnExistence,
) -> airflow_api_core::admin::BulkOnExistence {
    use airflow_api_core::admin::BulkOnExistence;
    match value {
        airflow_dags::bulk::OnExistence::Fail => BulkOnExistence::Fail,
        airflow_dags::bulk::OnExistence::Skip => BulkOnExistence::Skip,
        airflow_dags::bulk::OnExistence::Overwrite => BulkOnExistence::Overwrite,
    }
}

fn map_on_non_existence(
    value: airflow_dags::bulk::OnNonExistence,
) -> airflow_api_core::admin::BulkOnNonExistence {
    use airflow_api_core::admin::BulkOnNonExistence;
    match value {
        airflow_dags::bulk::OnNonExistence::Fail => BulkOnNonExistence::Fail,
        airflow_dags::bulk::OnNonExistence::Skip => BulkOnNonExistence::Skip,
    }
}

fn parse_bulk_variable_entity(
    map: &serde_json::Map<String, serde_json::Value>,
) -> Result<airflow_api_core::admin::RestVariableEntity, Vec<serde_json::Value>> {
    let mut errors = Vec::new();
    let key = match map.get("key") {
        None => {
            errors.push(missing_field("key", map));
            None
        }
        Some(serde_json::Value::String(text)) => {
            if text.chars().count() > 250 {
                errors.push(string_too_long_error("key", text, 250));
                None
            } else if !text.chars().any(|c| !c.is_whitespace()) {
                errors.push(pattern_mismatch_error("key", text, "\\S"));
                None
            } else {
                Some(text.clone())
            }
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "key",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let value = match map.get("value") {
        None => {
            errors.push(missing_field("value", map));
            None
        }
        Some(serde_json::Value::String(text)) => Some(text.clone()),
        Some(other) => Some(airflow_conn::python_json_pretty(other)),
    };
    let description = string_field(map, "description", &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &["key", "value", "description", "team_name"],
    ));
    if !errors.is_empty() {
        return Err(errors);
    }
    Ok(airflow_api_core::admin::RestVariableEntity {
        key: key.unwrap_or_default(),
        value: value.unwrap_or_default(),
        description,
        team_name,
    })
}

fn parse_bulk_connection_entity(
    map: &serde_json::Map<String, serde_json::Value>,
) -> Result<airflow_conn::ConnectionBulkBody, Vec<serde_json::Value>> {
    let mut errors = Vec::new();
    let connection_id = connection_id_error(map, &mut errors);
    let conn_type = match map.get("conn_type") {
        None => {
            errors.push(missing_field("conn_type", map));
            None
        }
        Some(serde_json::Value::String(text)) => Some(text.clone()),
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "conn_type",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let description = string_field(map, "description", &mut errors);
    let host = string_field(map, "host", &mut errors);
    let login = string_field(map, "login", &mut errors);
    let schema = string_field(map, "schema", &mut errors);
    let port = match int_field(map, "port", &mut errors) {
        None => None,
        Some(None) => Some(None),
        Some(Some(number)) => match i32::try_from(number) {
            Ok(port) => Some(Some(port)),
            Err(_) => {
                errors.push(airflow_dags::api_error::field_error(
                    "int_type",
                    "port",
                    "Input should be a valid integer",
                    &serde_json::json!(number),
                ));
                None
            }
        },
    };
    let password = string_field(map, "password", &mut errors);
    let extra = extra_field(map, &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &[
            "connection_id",
            "conn_type",
            "description",
            "host",
            "login",
            "password",
            "schema",
            "port",
            "extra",
            "team_name",
        ],
    ));
    if !errors.is_empty() {
        return Err(errors);
    }
    Ok(airflow_conn::ConnectionBulkBody {
        connection_id: connection_id.unwrap_or_default(),
        conn_type: conn_type.unwrap_or_default(),
        description,
        host,
        login,
        schema,
        port,
        password,
        extra,
        team_name,
    })
}

fn parse_variable_actions(
    bytes: &[u8],
) -> Result<Vec<ParsedVariableAction>, airflow_dags::ApiError> {
    use airflow_dags::bulk::{ActionKind, RawBulkItem};
    let parts = airflow_dags::bulk::parse_bulk_body(bytes)?;
    let mut actions = Vec::new();
    let mut errors = Vec::new();
    for item in parts.actions {
        let raw = match item {
            RawBulkItem::Invalid { error } => {
                errors.push(error);
                continue;
            }
            RawBulkItem::Action(raw) => raw,
        };
        let action = raw.action;
        let mut entities = Vec::new();
        let mut keys = Vec::new();
        let mut action_errors = Vec::new();
        if let Some(error) = &raw.entities_error {
            action_errors.push(error.clone());
        }
        if let Some(list) = &raw.entities {
            for (entity_index, entity) in list.iter().enumerate() {
                let prefix = raw.entity_prefix(entity_index);
                if action == ActionKind::Delete {
                    if let Some(text) = entity.as_str() {
                        keys.push(text.to_string());
                    } else if let Value::Object(map) = entity {
                        match parse_bulk_variable_entity(map) {
                            Ok(parsed) => keys.push(parsed.key),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        }
                    } else {
                        let mut one = [serde_json::json!({
                            "type": "string_type",
                            "loc": ["body"],
                            "msg": "Input should be a valid string",
                            "input": entity,
                        })];
                        airflow_dags::bulk::shift_locs(&mut one, &prefix);
                        action_errors.push(one[0].clone());
                    }
                } else {
                    match entity {
                        Value::Object(map) => match parse_bulk_variable_entity(map) {
                            Ok(parsed) => entities.push(parsed),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        },
                        other => {
                            let mut one = [serde_json::json!({
                                "type": "model_attributes_type",
                                "loc": ["body"],
                                "msg": "Input should be a valid dictionary or object to extract fields from",
                                "input": other,
                            })];
                            airflow_dags::bulk::shift_locs(&mut one, &prefix);
                            action_errors.push(one[0].clone());
                        }
                    }
                }
            }
        }
        action_errors.extend(raw.tail_errors);
        errors.extend(action_errors);
        actions.push(ParsedVariableAction {
            action,
            on_existence: map_on_existence(raw.action_on_existence),
            on_non_existence: map_on_non_existence(raw.action_on_non_existence),
            update_mask: raw.update_mask,
            entities,
            keys,
        });
    }
    errors.extend(parts.top_errors);
    if !errors.is_empty() {
        let copy = errors.clone();
        errors.extend(copy);
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    Ok(actions)
}

fn parse_connection_actions(
    bytes: &[u8],
) -> Result<Vec<ParsedConnectionAction>, airflow_dags::ApiError> {
    use airflow_dags::bulk::{ActionKind, RawBulkItem};
    let parts = airflow_dags::bulk::parse_bulk_body(bytes)?;
    let mut actions = Vec::new();
    let mut errors = Vec::new();
    for item in parts.actions {
        let raw = match item {
            RawBulkItem::Invalid { error } => {
                errors.push(error);
                continue;
            }
            RawBulkItem::Action(raw) => raw,
        };
        let action = raw.action;
        let mut entities = Vec::new();
        let mut keys = Vec::new();
        let mut action_errors = Vec::new();
        if let Some(error) = &raw.entities_error {
            action_errors.push(error.clone());
        }
        if let Some(list) = &raw.entities {
            for (entity_index, entity) in list.iter().enumerate() {
                let prefix = raw.entity_prefix(entity_index);
                if action == ActionKind::Delete {
                    if let Some(text) = entity.as_str() {
                        keys.push(text.to_string());
                    } else if let Value::Object(map) = entity {
                        match parse_bulk_connection_entity(map) {
                            Ok(parsed) => keys.push(parsed.connection_id),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        }
                    } else {
                        let mut one = [serde_json::json!({
                            "type": "string_type",
                            "loc": ["body"],
                            "msg": "Input should be a valid string",
                            "input": entity,
                        })];
                        airflow_dags::bulk::shift_locs(&mut one, &prefix);
                        action_errors.push(one[0].clone());
                    }
                } else {
                    match entity {
                        Value::Object(map) => match parse_bulk_connection_entity(map) {
                            Ok(parsed) => entities.push(parsed),
                            Err(mut entity_errors) => {
                                airflow_dags::bulk::shift_locs(&mut entity_errors, &prefix);
                                action_errors.extend(entity_errors);
                            }
                        },
                        other => {
                            let mut one = [serde_json::json!({
                                "type": "model_attributes_type",
                                "loc": ["body"],
                                "msg": "Input should be a valid dictionary or object to extract fields from",
                                "input": other,
                            })];
                            airflow_dags::bulk::shift_locs(&mut one, &prefix);
                            action_errors.push(one[0].clone());
                        }
                    }
                }
            }
        }
        action_errors.extend(raw.tail_errors);
        errors.extend(action_errors);
        actions.push(ParsedConnectionAction {
            action,
            on_existence: map_on_existence(raw.action_on_existence),
            on_non_existence: map_on_non_existence(raw.action_on_non_existence),
            entities,
            keys,
        });
    }
    errors.extend(parts.top_errors);
    if !errors.is_empty() {
        let copy = errors.clone();
        errors.extend(copy);
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    Ok(actions)
}

fn forbidden_response() -> Response {
    forbidden()
}

fn bulk_entity_methods(
    action: airflow_dags::bulk::ActionKind,
    overwrite: bool,
) -> Vec<&'static str> {
    use airflow_dags::bulk::ActionKind;
    match action {
        ActionKind::Create => {
            if overwrite {
                vec!["POST", "PUT"]
            } else {
                vec!["POST"]
            }
        }
        ActionKind::Update => vec!["PUT"],
        ActionKind::Delete => vec!["DELETE"],
    }
}

fn team_error_response(error: super::simple_auth::TeamWriteError) -> Response {
    match error {
        super::simple_auth::TeamWriteError::BadRequest(message) => {
            json(StatusCode::BAD_REQUEST, detail(&message))
        }
        super::simple_auth::TeamWriteError::Forbidden => forbidden(),
        super::simple_auth::TeamWriteError::Internal(err) => server_error(err),
    }
}

/// `PATCH /api/v2/variables` and `PATCH /api/v2/connections` bulk routes under multi-team.
pub async fn handle_bulk_write(route: &str, req: Request) -> Result<Response, Box<Request>> {
    use super::simple_auth::TeamResource;
    use airflow_dags::bulk::{ActionKind, BulkEnvelope};

    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return Ok(response);
    }
    let is_variables = route.ends_with("/variables");
    let resource = if is_variables {
        TeamResource::Variable
    } else {
        TeamResource::Connection
    };
    let caller = crate::auth::caller(&req);
    let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
    let query = req.uri().query().unwrap_or_default().to_string();
    let json_content = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("application/json"));
    let (_, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 1 << 20).await else {
        return Ok(json(
            StatusCode::BAD_REQUEST,
            r#"{"detail":"body too large"}"#.to_string(),
        ));
    };
    let event = if is_variables {
        "bulk_variables"
    } else {
        "bulk_connections"
    };
    let log_body: &[u8] = if json_content { &bytes } else { &[] };
    if is_variables {
        // `variables.py:189`: action_logging runs before requires_access_variable_bulk.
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
    let parsed = if is_variables {
        match parse_variable_actions(&bytes) {
            Ok(actions) => VariableOrConnection::Variables(actions),
            Err(error) => return Ok(api_response(error)),
        }
    } else {
        match parse_connection_actions(&bytes) {
            Ok(actions) => VariableOrConnection::Connections(actions),
            Err(error) => {
                // The dependency's body validation runs before `action_logging`, which still
                // records the rejected request (`connections.py:245`).
                crate::action_log::record_parts(
                    event,
                    "PATCH",
                    &query,
                    &HashMap::new(),
                    log_body,
                    user_id.as_deref(),
                )
                .await;
                return Ok(api_response(error));
            }
        }
    };
    let Some(caller) = caller else {
        return Ok(forbidden_response());
    };
    let Some(user) = airflow_auth::simple::User::from_claims(&caller) else {
        return Ok(forbidden_response());
    };
    // Existing team lookup and destination team requirements (`security.py:900-1120`).
    let mut lookup_ids: Vec<String> = Vec::new();
    let mut requirements: Vec<(String, Option<String>)> = Vec::new();
    match &parsed {
        VariableOrConnection::Variables(actions) => {
            for action in actions {
                let needs_lookup = action.action != ActionKind::Create
                    || action.on_existence == airflow_api_core::admin::BulkOnExistence::Overwrite;
                if needs_lookup {
                    for entity in &action.entities {
                        lookup_ids.push(entity.key.clone());
                    }
                    lookup_ids.extend(action.keys.iter().cloned());
                }
            }
            let existing =
                match super::simple_auth::existing_team_names(resource, &lookup_ids).await {
                    Ok(existing) => existing,
                    Err(error) => return Ok(team_error_response(error)),
                };
            for action in actions {
                let methods = bulk_entity_methods(
                    action.action,
                    action.on_existence == airflow_api_core::admin::BulkOnExistence::Overwrite,
                );
                for entity in &action.entities {
                    let existing_team = existing.get(&entity.key).cloned().flatten();
                    for method in &methods {
                        requirements.push(((*method).to_string(), existing_team.clone()));
                    }
                    if matches!(action.action, ActionKind::Create | ActionKind::Update) {
                        let dest = entity.team_name.clone().flatten();
                        if dest.is_some() && dest != existing_team {
                            for method in &methods {
                                requirements.push(((*method).to_string(), dest.clone()));
                            }
                        }
                    }
                }
                for key in &action.keys {
                    let existing_team = existing.get(key).cloned().flatten();
                    for method in &methods {
                        requirements.push(((*method).to_string(), existing_team.clone()));
                    }
                }
            }
        }
        VariableOrConnection::Connections(actions) => {
            for action in actions {
                let needs_lookup = action.action != ActionKind::Create
                    || action.on_existence == airflow_api_core::admin::BulkOnExistence::Overwrite;
                if needs_lookup {
                    for entity in &action.entities {
                        lookup_ids.push(entity.connection_id.clone());
                    }
                    lookup_ids.extend(action.keys.iter().cloned());
                }
            }
            let existing =
                match super::simple_auth::existing_team_names(resource, &lookup_ids).await {
                    Ok(existing) => existing,
                    Err(error) => return Ok(team_error_response(error)),
                };
            for action in actions {
                let methods = bulk_entity_methods(
                    action.action,
                    action.on_existence == airflow_api_core::admin::BulkOnExistence::Overwrite,
                );
                for entity in &action.entities {
                    let existing_team = existing.get(&entity.connection_id).cloned().flatten();
                    for method in &methods {
                        requirements.push(((*method).to_string(), existing_team.clone()));
                    }
                    if matches!(action.action, ActionKind::Create | ActionKind::Update) {
                        let dest = entity.team_name.clone().flatten();
                        if dest.is_some() && dest != existing_team {
                            for method in &methods {
                                requirements.push(((*method).to_string(), dest.clone()));
                            }
                        }
                    }
                }
                for key in &action.keys {
                    let existing_team = existing.get(key).cloned().flatten();
                    for method in &methods {
                        requirements.push(((*method).to_string(), existing_team.clone()));
                    }
                }
            }
        }
    }
    if let Err(error) = super::simple_auth::authorize_bulk_team(&user, &requirements) {
        return Ok(team_error_response(error));
    }
    if !is_variables {
        // `connections.py:245`: auth runs before action_logging.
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
    let mut envelope = BulkEnvelope::default();
    match parsed {
        VariableOrConnection::Variables(actions) => {
            for action in actions {
                let result = match action.action {
                    ActionKind::Create => {
                        airflow_api_core::admin::bulk_create_variables_rest(
                            &action.entities,
                            action.on_existence,
                        )
                        .await
                    }
                    ActionKind::Update => {
                        airflow_api_core::admin::bulk_update_variables_rest(
                            &action.entities,
                            action.update_mask.as_deref(),
                            action.on_non_existence,
                        )
                        .await
                    }
                    ActionKind::Delete => {
                        airflow_api_core::admin::bulk_delete_variables_rest(
                            &action.keys,
                            action.on_non_existence,
                        )
                        .await
                    }
                };
                match result {
                    Ok(result) => {
                        let slot = match action.action {
                            ActionKind::Create => &mut envelope.create,
                            ActionKind::Update => &mut envelope.update,
                            ActionKind::Delete => &mut envelope.delete,
                        };
                        let target = slot.get_or_insert_with(Default::default);
                        target.success.extend(result.success);
                        target.errors.extend(result.errors);
                    }
                    Err(error) => return Ok(api_core_response(error)),
                }
            }
        }
        VariableOrConnection::Connections(actions) => {
            for action in actions {
                let result = match action.action {
                    ActionKind::Create => {
                        airflow_api_core::admin::bulk_create_connections_rest(
                            &action.entities,
                            action.on_existence,
                        )
                        .await
                    }
                    ActionKind::Update => {
                        airflow_api_core::admin::bulk_update_connections_rest(
                            &action.entities,
                            action.on_non_existence,
                        )
                        .await
                    }
                    ActionKind::Delete => {
                        airflow_api_core::admin::bulk_delete_connections_rest(
                            &action.keys,
                            action.on_non_existence,
                        )
                        .await
                    }
                };
                match result {
                    Ok(result) => {
                        let slot = match action.action {
                            ActionKind::Create => &mut envelope.create,
                            ActionKind::Update => &mut envelope.update,
                            ActionKind::Delete => &mut envelope.delete,
                        };
                        let target = slot.get_or_insert_with(Default::default);
                        target.success.extend(result.success);
                        target.errors.extend(result.errors);
                    }
                    Err(error) => return Ok(api_core_response(error)),
                }
            }
        }
    }
    Ok(json(StatusCode::OK, envelope.to_json()))
}

enum VariableOrConnection {
    Variables(Vec<ParsedVariableAction>),
    Connections(Vec<ParsedConnectionAction>),
}

fn parse_update_mask(query: &str) -> Option<Vec<String>> {
    let mut mask: Option<Vec<String>> = None;
    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        if key == "update_mask" {
            mask.get_or_insert_with(Vec::new).push(value.into_owned());
        }
    }
    mask
}

fn api_response(error: airflow_dags::ApiError) -> Response {
    let status = StatusCode::from_u16(error.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json(status, error.body())
}

fn api_core_response(error: airflow_api_core::ApiError) -> Response {
    let status = StatusCode::from_u16(error.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json(status, error.body())
}

fn missing_field(
    name: &str,
    map: &serde_json::Map<String, serde_json::Value>,
) -> serde_json::Value {
    serde_json::json!({
        "type": "missing",
        "loc": ["body", name],
        "msg": "Field required",
        "input": serde_json::Value::Object(map.clone()),
    })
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

fn string_field(
    map: &serde_json::Map<String, serde_json::Value>,
    name: &str,
    errors: &mut Vec<serde_json::Value>,
) -> Option<Option<String>> {
    match map.get(name) {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) => Some(Some(text.clone())),
        Some(value) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                name,
                "Input should be a valid string",
                value,
            ));
            None
        }
    }
}

fn parse_bool_value(value: &serde_json::Value) -> Option<bool> {
    match value {
        serde_json::Value::Bool(flag) => Some(*flag),
        serde_json::Value::Number(number) => match number.as_f64() {
            Some(0.0) => Some(false),
            Some(1.0) => Some(true),
            _ => None,
        },
        serde_json::Value::String(text) => match text.to_lowercase().as_str() {
            "1" | "on" | "t" | "true" | "y" | "yes" => Some(true),
            "0" | "off" | "f" | "false" | "n" | "no" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn bool_value_error(name: &str, value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Null | serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
            airflow_dags::api_error::field_error(
                "bool_type",
                name,
                "Input should be a valid boolean",
                value,
            )
        }
        _ => serde_json::json!({
            "type": "bool_parsing",
            "loc": ["body", name],
            "msg": "Input should be a valid boolean, unable to interpret input",
            "input": value,
        }),
    }
}

fn bool_field(
    map: &serde_json::Map<String, serde_json::Value>,
    name: &str,
    errors: &mut Vec<serde_json::Value>,
) -> Option<Option<bool>> {
    match map.get(name) {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(value) => match parse_bool_value(value) {
            Some(flag) => Some(Some(flag)),
            None => {
                errors.push(bool_value_error(name, value));
                None
            }
        },
    }
}

fn json_int(value: &serde_json::Value) -> Option<i64> {
    match value {
        serde_json::Value::Number(number) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|float| float.is_finite() && float.fract() == 0.0)
                .map(|float| float as i64)
        }),
        serde_json::Value::String(text) => airflow_dags::api_error::normalize_int_text(text)?
            .parse::<i64>()
            .ok(),
        _ => None,
    }
}

fn int_value_error(name: &str, value: &serde_json::Value) -> serde_json::Value {
    let (kind, message) = match value {
        serde_json::Value::Number(number)
            if number.as_f64().is_some_and(|float| float.fract() != 0.0) =>
        {
            (
                "int_from_float",
                "Input should be a valid integer, got a number with a fractional part",
            )
        }
        serde_json::Value::String(_) => (
            "int_parsing",
            "Input should be a valid integer, unable to parse string as an integer",
        ),
        _ => ("int_type", "Input should be a valid integer"),
    };
    airflow_dags::api_error::field_error(kind, name, message, value)
}

fn int_field(
    map: &serde_json::Map<String, serde_json::Value>,
    name: &str,
    errors: &mut Vec<serde_json::Value>,
) -> Option<Option<i64>> {
    match map.get(name) {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(value) => match json_int(value) {
            Some(number) => Some(Some(number)),
            None => {
                errors.push(int_value_error(name, value));
                None
            }
        },
    }
}

fn string_too_long_error(name: &str, text: &str, max_length: usize) -> serde_json::Value {
    serde_json::json!({
        "type": "string_too_long",
        "loc": ["body", name],
        "msg": format!("String should have at most {max_length} characters"),
        "input": text,
        "ctx": { "max_length": max_length },
    })
}

fn pattern_mismatch_error(name: &str, text: &str, pattern: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "string_pattern_mismatch",
        "loc": ["body", name],
        "msg": format!("String should match pattern '{pattern}'"),
        "input": text,
        "ctx": { "pattern": pattern },
    })
}

fn extra_field(
    map: &serde_json::Map<String, serde_json::Value>,
    errors: &mut Vec<serde_json::Value>,
) -> Option<Option<String>> {
    let value_error = |text: &str| -> serde_json::Value {
        serde_json::json!({
            "type": "value_error",
            "loc": ["body", "extra"],
            "msg": format!("Value error, {text}"),
            "input": map.get("extra").cloned().unwrap_or(serde_json::Value::Null),
            "ctx": { "error": {} },
        })
    };
    match map.get("extra") {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) if text.is_empty() => Some(Some("{}".to_string())),
        Some(serde_json::Value::String(text)) => {
            match serde_json::from_str::<serde_json::Value>(text) {
                Ok(serde_json::Value::Object(_)) => Some(Some(text.clone())),
                Ok(_) => {
                    let message =
                        "The `extra` field must be a valid JSON object (e.g., {'key': 'value'})";
                    errors.push(value_error(message));
                    None
                }
                Err(_) => {
                    let message = "The `extra` field must be a valid JSON object (e.g., {'key': 'value'}), but encountered non-JSON in `extra` field";
                    errors.push(value_error(message));
                    None
                }
            }
        }
        Some(value) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "extra",
                "Input should be a valid string",
                value,
            ));
            None
        }
    }
}

fn connection_id_error(
    map: &serde_json::Map<String, serde_json::Value>,
    errors: &mut Vec<serde_json::Value>,
) -> Option<String> {
    let value = map.get("connection_id");
    match value {
        None => {
            errors.push(missing_field("connection_id", map));
            None
        }
        Some(serde_json::Value::String(text)) => {
            if text.chars().count() > 200 {
                errors.push(string_too_long_error("connection_id", text, 200));
                return None;
            }
            let valid = !text.is_empty()
                && text.chars().all(|character| {
                    character.is_alphanumeric() || matches!(character, '_' | '.' | '-')
                });
            if !valid {
                errors.push(pattern_mismatch_error("connection_id", text, "^[\\w.-]+$"));
                return None;
            }
            Some(text.clone())
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "connection_id",
                "Input should be a valid string",
                other,
            ));
            None
        }
    }
}

#[derive(Debug)]
struct PoolPatchInput {
    pool: Option<Option<String>>,
    slots: Option<Option<i64>>,
    description: Option<Option<String>>,
    include_deferred: Option<Option<bool>>,
    team_name: Option<Option<String>>,
    update_mask: Option<Vec<String>>,
}

impl PoolPatchInput {
    fn present(&self) -> std::collections::HashSet<&'static str> {
        let mut present = std::collections::HashSet::new();
        if self.pool.is_some() {
            present.insert("pool");
        }
        if self.slots.is_some() {
            present.insert("slots");
        }
        if self.description.is_some() {
            present.insert("description");
        }
        if self.include_deferred.is_some() {
            present.insert("include_deferred");
        }
        if self.team_name.is_some() {
            present.insert("team_name");
        }
        present
    }
}

#[derive(Debug)]
struct VariableInput {
    key: String,
    value: String,
    description: Option<Option<String>>,
    team_name: Option<Option<String>>,
    update_mask: Option<Vec<String>>,
}

#[derive(Debug)]
struct ConnectionInput {
    connection_id: String,
    conn_type: String,
    description: Option<Option<String>>,
    host: Option<Option<String>>,
    login: Option<Option<String>>,
    password: Option<String>,
    schema: Option<Option<String>>,
    port: Option<Option<i32>>,
    extra: Option<Option<String>>,
    team_name: Option<Option<String>>,
    update_mask: Option<Vec<String>>,
}

impl ConnectionInput {
    fn present(&self) -> std::collections::HashSet<&'static str> {
        let mut present = std::collections::HashSet::new();
        present.insert("connection_id");
        present.insert("conn_type");
        if self.description.is_some() {
            present.insert("description");
        }
        if self.host.is_some() {
            present.insert("host");
        }
        if self.login.is_some() {
            present.insert("login");
        }
        if self.password.is_some() {
            present.insert("password");
        }
        if self.schema.is_some() {
            present.insert("schema");
        }
        if self.port.is_some() {
            present.insert("port");
        }
        if self.extra.is_some() {
            present.insert("extra");
        }
        if self.team_name.is_some() {
            present.insert("team_name");
        }
        present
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
    PoolPatch(PoolPatchInput),
    VariablePost {
        key: String,
        value: String,
        description: Option<String>,
        team_name: Option<String>,
    },
    VariablePatch(VariableInput),
    ConnectionPost(ConnectionInput),
    ConnectionPatch(ConnectionInput),
}

fn parse_pool_post(
    map: &serde_json::Map<String, serde_json::Value>,
) -> Result<TeamBody, airflow_dags::ApiError> {
    let mut errors = Vec::new();
    let name = match map.get("name") {
        None => {
            errors.push(missing_field("name", map));
            None
        }
        Some(serde_json::Value::String(text)) => {
            if text.chars().count() > 256 {
                errors.push(string_too_long_error("name", text, 256));
                None
            } else if !text.chars().any(|c| !c.is_whitespace()) {
                errors.push(pattern_mismatch_error("name", text, "\\S"));
                None
            } else {
                Some(text.clone())
            }
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "name",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let slots = match map.get("slots") {
        None => {
            errors.push(missing_field("slots", map));
            None
        }
        Some(serde_json::Value::Null) => {
            errors.push(airflow_dags::api_error::field_error(
                "int_type",
                "slots",
                "Input should be a valid integer",
                &serde_json::Value::Null,
            ));
            None
        }
        Some(value) => match json_int(value) {
            Some(number) if number >= -1 => Some(number),
            Some(number) => {
                errors.push(serde_json::json!({
                    "type": "greater_than_equal",
                    "loc": ["body", "slots"],
                    "msg": "Input should be greater than or equal to -1",
                    "input": number,
                    "ctx": { "ge": -1 },
                }));
                None
            }
            None => {
                errors.push(int_value_error("slots", value));
                None
            }
        },
    };
    let description = string_field(map, "description", &mut errors);
    let include_deferred = match map.get("include_deferred") {
        None => Some(false),
        Some(serde_json::Value::Null) => {
            errors.push(airflow_dags::api_error::field_error(
                "bool_type",
                "include_deferred",
                "Input should be a valid boolean",
                &serde_json::Value::Null,
            ));
            None
        }
        Some(value) => match parse_bool_value(value) {
            Some(flag) => Some(flag),
            None => {
                errors.push(bool_value_error("include_deferred", value));
                None
            }
        },
    };
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &[
            "name",
            "slots",
            "description",
            "include_deferred",
            "team_name",
        ],
    ));
    if !errors.is_empty() {
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    Ok(TeamBody::PoolPost {
        name: name.unwrap_or_default(),
        slots: slots.unwrap_or_default(),
        description: description.flatten(),
        include_deferred: include_deferred.unwrap_or(false),
        team_name: team_name.flatten(),
    })
}

fn parse_pool_patch(
    map: &serde_json::Map<String, serde_json::Value>,
    update_mask: Option<Vec<String>>,
) -> Result<TeamBody, airflow_dags::ApiError> {
    let mut errors = Vec::new();
    let pool = string_field(map, "pool", &mut errors);
    let slots = int_field(map, "slots", &mut errors);
    if let Some(Some(slots)) = slots
        && slots < -1
    {
        errors.push(serde_json::json!({
            "type": "greater_than_equal",
            "loc": ["body", "slots"],
            "msg": "Input should be greater than or equal to -1",
            "input": slots,
            "ctx": { "ge": -1 },
        }));
    }
    let description = string_field(map, "description", &mut errors);
    let include_deferred = bool_field(map, "include_deferred", &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &[
            "pool",
            "slots",
            "description",
            "include_deferred",
            "team_name",
        ],
    ));
    if !errors.is_empty() {
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    Ok(TeamBody::PoolPatch(PoolPatchInput {
        pool,
        slots,
        description,
        include_deferred,
        team_name,
        update_mask,
    }))
}

fn parse_variable_input(
    map: &serde_json::Map<String, serde_json::Value>,
    patch: bool,
    update_mask: Option<Vec<String>>,
) -> Result<TeamBody, airflow_dags::ApiError> {
    let mut errors = Vec::new();
    let key = match map.get("key") {
        None => {
            errors.push(missing_field("key", map));
            None
        }
        Some(serde_json::Value::String(text)) => {
            if text.chars().count() > 250 {
                errors.push(string_too_long_error("key", text, 250));
                None
            } else if !text.chars().any(|c| !c.is_whitespace()) {
                errors.push(pattern_mismatch_error("key", text, "\\S"));
                None
            } else {
                Some(text.clone())
            }
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "key",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let value = match map.get("value") {
        None => {
            errors.push(missing_field("value", map));
            None
        }
        Some(serde_json::Value::String(text)) => Some(text.clone()),
        Some(other) => Some(airflow_conn::python_json_pretty(other)),
    };
    let description = string_field(map, "description", &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &["key", "value", "description", "team_name"],
    ));
    if !errors.is_empty() {
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    let (key, value) = (key.unwrap_or_default(), value.unwrap_or_default());
    if patch {
        Ok(TeamBody::VariablePatch(VariableInput {
            key,
            value,
            description,
            team_name,
            update_mask,
        }))
    } else {
        Ok(TeamBody::VariablePost {
            key,
            value,
            description: description.flatten(),
            team_name: team_name.flatten(),
        })
    }
}

fn parse_connection_input(
    map: &serde_json::Map<String, serde_json::Value>,
    update_mask: Option<Vec<String>>,
) -> Result<ConnectionInput, airflow_dags::ApiError> {
    let mut errors = Vec::new();
    let connection_id = connection_id_error(map, &mut errors);
    let conn_type = match map.get("conn_type") {
        None => {
            errors.push(missing_field("conn_type", map));
            None
        }
        Some(serde_json::Value::String(text)) => Some(text.clone()),
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "conn_type",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let description = string_field(map, "description", &mut errors);
    let host = string_field(map, "host", &mut errors);
    let login = string_field(map, "login", &mut errors);
    let schema = string_field(map, "schema", &mut errors);
    let port = match int_field(map, "port", &mut errors) {
        None => None,
        Some(None) => Some(None),
        Some(Some(number)) => match i32::try_from(number) {
            Ok(port) => Some(Some(port)),
            Err(_) => {
                errors.push(airflow_dags::api_error::field_error(
                    "int_type",
                    "port",
                    "Input should be a valid integer",
                    &serde_json::json!(number),
                ));
                None
            }
        },
    };
    let password = string_field(map, "password", &mut errors);
    let extra = extra_field(map, &mut errors);
    let team_name = string_field(map, "team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(string_too_long_error("team_name", name, 50));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &[
            "connection_id",
            "conn_type",
            "description",
            "host",
            "login",
            "password",
            "schema",
            "port",
            "extra",
            "team_name",
        ],
    ));
    if !errors.is_empty() {
        return Err(airflow_dags::api_error::unprocessable(errors));
    }
    Ok(ConnectionInput {
        connection_id: connection_id.unwrap_or_default(),
        conn_type: conn_type.unwrap_or_default(),
        description,
        host,
        login,
        password: password.flatten(),
        schema,
        port,
        extra,
        team_name,
        update_mask,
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

    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return Ok(response);
    }
    let method = req.method().clone();
    let query = req.uri().query().unwrap_or_default().to_string();
    let caller = crate::auth::caller(&req);
    let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 1 << 20).await else {
        return Ok(json(
            StatusCode::BAD_REQUEST,
            r#"{"detail":"body too large"}"#.to_string(),
        ));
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
    let update_mask = parse_update_mask(&query);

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
        let map = match airflow_dags::api_error::parse_body(&bytes) {
            Ok(map) => map,
            Err(err) => return Ok(api_response(err)),
        };
        match parse_variable_input(&map, method == Method::PATCH, update_mask) {
            Ok(body) => body,
            Err(err) => return Ok(api_response(err)),
        }
    } else {
        if let Err(response) =
            check_team_write(caller.as_ref(), resource_method, resource, path_id, &bytes).await
        {
            return Ok(response);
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
        let map = match airflow_dags::api_error::parse_body(&bytes) {
            Ok(map) => map,
            Err(err) => return Ok(api_response(err)),
        };
        let parsed = match (resource, method.as_str()) {
            (TeamResource::Pool, "POST") => parse_pool_post(&map),
            (TeamResource::Pool, "PATCH") => parse_pool_patch(&map, update_mask),
            (TeamResource::Connection, "POST") | (TeamResource::Connection, "PATCH") => {
                let mask = (method == Method::PATCH)
                    .then(|| update_mask.clone())
                    .flatten();
                parse_connection_input(&map, mask).map(|body| {
                    if method == Method::POST {
                        TeamBody::ConnectionPost(body)
                    } else {
                        TeamBody::ConnectionPatch(body)
                    }
                })
            }
            _ => return decline(),
        };
        match parsed {
            Ok(body) => body,
            Err(err) => return Ok(api_response(err)),
        }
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
                Err(err) => server_error(err),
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
                                slots.map_or(serde_json::Value::Null, |value| {
                                    serde_json::json!(value)
                                }),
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
                                include_deferred
                                    .map_or(serde_json::Value::Null, serde_json::Value::Bool),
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
                        let input_value = serde_json::Value::Object(body_dict);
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
                Err(err) => server_error(err),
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
            match airflow_conn::connection_exists(&input.connection_id).await {
                Ok(true) => unique_violation_response(),
                Ok(false) => {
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
                        Err(err) => server_error(err),
                    }
                }
                Err(err) => server_error(err),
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
    fn team_names_accept_null_and_reject_invalid_values() {
        let pool = |value: serde_json::Value| {
            let mut map = json!({"name": "p", "slots": 1});
            if !value.is_null() {
                map["team_name"] = value;
            }
            parse_pool_post(map.as_object().unwrap())
        };
        assert!(matches!(
            pool(json!(null)),
            Ok(TeamBody::PoolPost {
                team_name: None,
                ..
            })
        ));
        assert!(matches!(
            pool(json!("team_a")),
            Ok(TeamBody::PoolPost { team_name: Some(name), .. }) if name == "team_a"
        ));
        assert!(pool(json!(123)).is_err());
        assert!(pool(json!("x".repeat(51))).is_err());
        let connection = parse_connection_input(
            json!({"connection_id": "c", "conn_type": "http", "team_name": null})
                .as_object()
                .unwrap(),
            None,
        )
        .expect("valid connection");
        assert_eq!(connection.team_name, Some(None));
    }

    #[test]
    fn variable_non_string_values_serialize_pretty_and_unknown_fields_fail() {
        let body = json!({"key": "k", "value": {"a": 1}, "team_name": null});
        let parsed = parse_variable_input(body.as_object().unwrap(), false, None).expect("shape");
        assert!(matches!(
            parsed,
            TeamBody::VariablePost { value, team_name: None, .. }
                if value == "{\n  \"a\": 1\n}"
        ));
        let unknown = json!({"key": "k", "value": "v", "extra": 1});
        assert!(parse_variable_input(unknown.as_object().unwrap(), false, None).is_err());
        let bad_team = json!({"key": "k", "value": "v", "team_name": 123});
        assert!(parse_variable_input(bad_team.as_object().unwrap(), false, None).is_err());
    }
}
