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
            match airflow_conn::insert_variable(body_key, value, description.flatten()).await {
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
    match airflow_conn::insert_pool(pool_name, slots, description, include_deferred).await {
        Ok(pool) => Ok(json(
            StatusCode::CREATED,
            serde_json::to_string(&pool).expect("PoolResponse always serialises"),
        )),
        Err(_) => decline(&parts),
    }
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
