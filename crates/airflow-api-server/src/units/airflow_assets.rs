//! Glue from the front door to `airflow-assets`: the asset and asset-alias read endpoints.

use std::collections::{HashMap, HashSet};

use airflow_auth::Claims;
use axum::extract::Request;
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

/// `GZipMiddleware(minimum_size=1024)`: eligible responses advertise it.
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

fn not_allowed(allow: &'static str) -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [
            (header::ALLOW, allow),
            (header::CONTENT_TYPE, "application/json"),
        ],
        r#"{"detail":"Method Not Allowed"}"#,
    )
        .into_response()
}

fn forbidden() -> Response {
    json(
        StatusCode::FORBIDDEN,
        r#"{"detail":"Forbidden"}"#.to_string(),
    )
}

pub async fn handle(route: &str, params: HashMap<String, String>, req: Request) -> Response {
    let is_state_store = route.contains("/state-store");
    let is_queued_events = route.ends_with("/queuedEvents");
    let is_create_event = route == "POST /api/v2/assets/events";
    if req.method() != Method::GET
        && !is_state_store
        && !(is_queued_events && req.method() == Method::DELETE)
        && !is_create_event
    {
        return not_allowed(if is_queued_events {
            "GET, DELETE"
        } else {
            "GET"
        });
    }
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    if !is_create_event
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
    if is_queued_events && params.contains_key("dag_id") {
        let method = req.method().as_str().to_string();
        if let Some(response) = require_asset_permission(&method, crate::auth::caller(&req)).await {
            return response;
        }
    }

    if is_create_event {
        return create_event_route(params, req).await;
    }

    if is_state_store {
        return state_store(route, params, req).await;
    }

    if is_queued_events {
        return queued_events_route(params, req).await;
    }

    if route.ends_with("/upstreamAssetEvents") {
        let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id")) else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let permissions = match crate::auth::caller(&req) {
            Some(caller) => airflow_fab::authorize::Permissions::for_claims(&caller).await,
            None => {
                return json(
                    StatusCode::FORBIDDEN,
                    r#"{"detail":"Forbidden"}"#.to_string(),
                );
            }
        };
        let permissions = match permissions {
            Ok(permissions) => permissions,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        if !permissions.has("can_read", "Assets") {
            return json(
                StatusCode::FORBIDDEN,
                r#"{"detail":"Forbidden"}"#.to_string(),
            );
        }
        let readable = permissions.readable_dags();
        let pool = match airflow_assets::state_store::db().await {
            Ok(pool) => pool,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        return match airflow_assets::upstream_events::upstream_events(
            pool,
            dag_id,
            run_id,
            readable.as_ref(),
        )
        .await
        {
            Ok(Some(events)) => json(StatusCode::OK, events.to_json()),
            Ok(None) => json(
                StatusCode::NOT_FOUND,
                airflow_assets::upstream_events::missing_run(dag_id, run_id),
            ),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    let query = req.uri().query().unwrap_or_default();
    if route.ends_with("/assets/events") {
        let query = req.uri().query().unwrap_or_default();
        let params = match airflow_assets::upstream_events::parse(query) {
            Ok(params) => params,
            Err(err) => {
                return json(
                    StatusCode::from_u16(err.status).unwrap_or(StatusCode::BAD_REQUEST),
                    err.body,
                );
            }
        };
        let readable = match readable_dags(crate::auth::caller(&req)).await {
            Ok(readable) => readable,
            Err(response) => return response,
        };
        let pool = match airflow_assets::state_store::db().await {
            Ok(pool) => pool,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        return match airflow_assets::upstream_events::asset_events(pool, &params, readable.as_ref())
            .await
        {
            Ok(events) => json(StatusCode::OK, events.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route.ends_with("/assets") {
        let permissions = match readable_permissions(crate::auth::caller(&req)).await {
            Ok(permissions) => permissions,
            Err(response) => return response,
        };
        // `get_assets` declares both `requires_access_asset` and `requires_access_asset_alias`.
        if !permissions.has("can_read", "Asset Aliases") {
            return forbidden();
        }
        let readable = permissions.readable_dags();
        let body = match airflow_assets::parse_asset_params(query) {
            Ok(params) => airflow_assets::asset_list_scoped(&params, readable.as_ref())
                .await
                .map(|assets| assets.to_json()),
            Err(err) => return query_error(err),
        };
        return match body {
            Ok(body) => json(StatusCode::OK, body),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route.ends_with("/assets/aliases") {
        let body = match airflow_assets::parse_alias_params(query) {
            Ok(params) => airflow_assets::alias_list(&params)
                .await
                .map(|aliases| aliases.to_json()),
            Err(err) => return query_error(err),
        };
        return match body {
            Ok(body) => json(StatusCode::OK, body),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    if route.ends_with("/assets/{asset_id}") {
        let Some(raw) = params.get("asset_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let id = match raw.parse::<i32>() {
            Ok(id) => id,
            Err(_) => return int_error("asset_id", raw),
        };
        let readable = match readable_dags(crate::auth::caller(&req)).await {
            Ok(readable) => readable,
            Err(response) => return response,
        };
        return match airflow_assets::asset_by_id(id).await {
            Ok(Some(mut asset)) => {
                // FAB has no per-asset grant: the asset stays, its unreadable Dags do not.
                if let Some(ids) = &readable {
                    asset.scheduled_dags.retain(|row| ids.contains(&row.dag_id));
                    asset
                        .producing_tasks
                        .retain(|row| ids.contains(&row.dag_id));
                    asset
                        .consuming_tasks
                        .retain(|row| ids.contains(&row.dag_id));
                }
                json(
                    StatusCode::OK,
                    serde_json::to_string(&asset).unwrap_or_default(),
                )
            }
            Ok(None) => json(StatusCode::NOT_FOUND, airflow_assets::asset_not_found(id)),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }

    let Some(raw) = params.get("asset_alias_id") else {
        return json(
            StatusCode::NOT_FOUND,
            r#"{"error":"API route not found"}"#.to_string(),
        );
    };
    let Ok(id) = raw.parse::<i32>() else {
        return json(
            StatusCode::UNPROCESSABLE_ENTITY,
            serde_json::json!({
                "detail": [{
                    "type": "int_parsing",
                    "loc": ["path", "asset_alias_id"],
                    "msg": "Input should be a valid integer, unable to parse string as an integer",
                    "input": raw,
                }]
            })
            .to_string(),
        );
    };
    match airflow_assets::alias_by_id(id).await {
        Ok(Some(alias)) => json(
            StatusCode::OK,
            serde_json::to_string(&alias).unwrap_or_default(),
        ),
        Ok(None) => json(
            StatusCode::NOT_FOUND,
            format!(r#"{{"detail":"The Asset Alias with ID: `{id}` was not found"}}"#),
        ),
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

fn int_error(field: &str, raw: &str) -> Response {
    json(
        StatusCode::UNPROCESSABLE_ENTITY,
        serde_json::json!({
            "detail": [{
                "type": "int_parsing",
                "loc": ["path", field],
                "msg": "Input should be a valid integer, unable to parse string as an integer",
                "input": raw,
            }]
        })
        .to_string(),
    )
}

/// The caller's permissions; a missing caller is refused and a lookup failure is 5xx.
async fn readable_permissions(
    caller: Option<Claims>,
) -> Result<airflow_fab::authorize::Permissions, Response> {
    let Some(caller) = caller else {
        return Err(json(
            StatusCode::FORBIDDEN,
            r#"{"detail":"Forbidden"}"#.to_string(),
        ));
    };
    airflow_fab::authorize::Permissions::for_claims(&caller)
        .await
        .map_err(|err| json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)))
}

/// The caller's readable Dags (`ReadableDagsFilterDep`); `None` is the global `DAGs` read.
async fn readable_dags(caller: Option<Claims>) -> Result<Option<HashSet<String>>, Response> {
    crate::auth::readable_dags(caller).await
}

async fn editable_dags(caller: Option<Claims>) -> Result<Option<HashSet<String>>, Response> {
    let Some(caller) = caller else {
        return Err(forbidden());
    };
    airflow_fab::authorize::Permissions::for_claims(&caller)
        .await
        .map(|permissions| permissions.editable_dags())
        .map_err(|err| json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)))
}

async fn require_asset_permission(method: &str, caller: Option<Claims>) -> Option<Response> {
    let action = airflow_fab::authorize::action(method);
    let Some(caller) = caller else {
        return Some(forbidden());
    };
    match airflow_fab::authorize::Permissions::for_claims(&caller).await {
        Ok(permissions) => (!permissions.has(action, "Assets")).then(forbidden),
        Err(err) => Some(json(
            StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(&err),
        )),
    }
}

async fn queued_events_route(params: HashMap<String, String>, req: Request) -> Response {
    let method = req.method().clone();
    let query = req.uri().query().unwrap_or_default().to_string();
    let caller = crate::auth::caller(&req);
    let dag_id = params.get("dag_id").cloned();
    let raw_asset = params.get("asset_id").cloned();

    if method == Method::DELETE {
        let event = match (dag_id.is_some(), raw_asset.is_some()) {
            (true, true) => "delete_dag_asset_queued_event",
            (true, false) => "delete_dag_asset_queued_events",
            _ => "delete_asset_queued_events",
        };
        let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
        let body = crate::action_log::json_body(req).await;
        crate::action_log::record_parts(
            event,
            "DELETE",
            &query,
            &params,
            &body,
            user_id.as_deref(),
        )
        .await;

        let asset_id = match raw_asset {
            Some(raw) => match raw.parse::<i32>() {
                Ok(id) => Some(id),
                Err(_) => return int_error("asset_id", &raw),
            },
            None => None,
        };
        let before = match airflow_assets::parse_before(&query) {
            Ok(before) => before,
            Err(err) => return query_error(err),
        };
        let permitted = if dag_id.is_some() {
            readable_dags(caller).await
        } else {
            editable_dags(caller).await
        };
        let permitted = match permitted {
            Ok(permitted) => permitted,
            Err(response) => return response,
        };
        let pool = match airflow_db::pool().await {
            Some(pool) => pool,
            None => {
                return json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    crate::error::body("database unavailable"),
                );
            }
        };
        let deleted = airflow_assets::delete_queued_events(
            pool,
            asset_id,
            dag_id.as_deref(),
            before,
            permitted.as_ref(),
        )
        .await;
        return match deleted {
            Ok(0) => {
                let detail = match (dag_id.as_deref(), asset_id) {
                    (Some(dag), Some(asset)) => format!(
                        "Queued event with dag_id: `{dag}` and asset_id: `{asset}` was not found"
                    ),
                    (Some(dag), None) => format!("Queue event with dag_id: `{dag}` was not found"),
                    (None, Some(asset)) => {
                        format!("Queue event with asset_id: `{asset}` was not found")
                    }
                    (None, None) => {
                        return json(
                            StatusCode::NOT_FOUND,
                            r#"{"error":"API route not found"}"#.to_string(),
                        );
                    }
                };
                json(
                    StatusCode::NOT_FOUND,
                    serde_json::json!({ "detail": detail }).to_string(),
                )
            }
            Ok(_) => StatusCode::NO_CONTENT.into_response(),
            Err(err) => json(
                StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(err.to_string()),
            ),
        };
    }

    let asset_id = match raw_asset {
        Some(raw) => match raw.parse::<i32>() {
            Ok(id) => Some(id),
            Err(_) => return int_error("asset_id", &raw),
        },
        None => None,
    };
    let before = match airflow_assets::parse_before(&query) {
        Ok(before) => before,
        Err(err) => return query_error(err),
    };
    let readable = match readable_dags(caller).await {
        Ok(readable) => readable,
        Err(response) => return response,
    };
    let pool = match airflow_db::pool().await {
        Some(pool) => pool,
        None => {
            return json(
                StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body("database unavailable"),
            );
        }
    };
    match (dag_id.as_deref(), asset_id) {
        (Some(dag_id), Some(asset_id)) => {
            match airflow_assets::dag_asset_queued_event(
                pool,
                dag_id,
                asset_id,
                before,
                readable.as_ref(),
            )
            .await
            {
                Ok(Some(event)) => json(StatusCode::OK, event.to_json()),
                Ok(None) => json(
                    StatusCode::NOT_FOUND,
                    serde_json::json!({
                        "detail": format!(
                            "Queued event with dag_id: `{dag_id}` and asset_id: `{asset_id}` was not found"
                        )
                    })
                    .to_string(),
                ),
                Err(err) => json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    crate::error::body(err.to_string()),
                ),
            }
        }
        (Some(dag_id), None) => {
            match airflow_assets::queued_events_for_dag(pool, dag_id, before, readable.as_ref())
                .await
            {
                Ok(collection) => json(StatusCode::OK, collection.to_json()),
                Err(err) => json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    crate::error::body(err.to_string()),
                ),
            }
        }
        (None, Some(asset_id)) => {
            match airflow_assets::queued_events(pool, asset_id, before, readable.as_ref()).await {
                Ok(collection) => json(StatusCode::OK, collection.to_json()),
                Err(err) => json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    crate::error::body(err.to_string()),
                ),
            }
        }
        (None, None) => json(
            StatusCode::NOT_FOUND,
            r#"{"error":"API route not found"}"#.to_string(),
        ),
    }
}

fn query_error(err: airflow_assets::QueryError) -> Response {
    json(
        StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
        err.body(),
    )
}

fn create_event_error(err: airflow_dags::ApiError) -> Response {
    let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json(status, err.body())
}

fn create_event_core_error(err: airflow_api_core::ApiError) -> Response {
    let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json(status, err.body())
}

async fn record_create_event(query: &str, body: &[u8], json_content: bool, user_id: Option<&str>) {
    let logged: &[u8] = if json_content { body } else { &[] };
    crate::action_log::record_parts(
        "create_asset_event",
        "POST",
        query,
        &HashMap::new(),
        logged,
        user_id,
    )
    .await;
}

async fn create_event_route(params: HashMap<String, String>, req: Request) -> Response {
    use airflow_dags::api_error::{as_bool, parse_body, unprocessable};
    use serde_json::{Map, Value, json};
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
    let map = match parse_body(&body) {
        Ok(map) => map,
        Err(err) => return create_event_error(err),
    };
    let mut errors = Vec::new();
    let int_error = |value: &Value| -> Value {
        let (kind, message) = match value {
            Value::Number(number) if number.as_f64().is_some_and(|float| float.fract() != 0.0) => (
                "int_from_float",
                "Input should be a valid integer, got a number with a fractional part",
            ),
            Value::String(_) => (
                "int_parsing",
                "Input should be a valid integer, unable to parse string as an integer",
            ),
            _ => ("int_type", "Input should be a valid integer"),
        };
        json!({
            "type": kind,
            "loc": ["body", "asset_id"],
            "msg": message,
            "input": value,
        })
    };
    let parse_asset_id = |value: &Value| -> Result<i32, Option<String>> {
        let from_integer = |number: i64| match i32::try_from(number) {
            Ok(id) => Ok(id),
            Err(_) => Err(Some(number.to_string())),
        };
        match value {
            Value::Number(number) => {
                if let Some(number) = number.as_i64() {
                    return from_integer(number);
                }
                if let Some(number) = number.as_u64() {
                    return Err(Some(number.to_string()));
                }
                match number.as_f64() {
                    Some(float) if float.is_finite() && float.fract() == 0.0 => {
                        if float >= i32::MIN as f64 && float <= i32::MAX as f64 {
                            Ok(float as i32)
                        } else {
                            Err(Some(format!("{float:.0}")))
                        }
                    }
                    _ => Err(None),
                }
            }
            Value::String(text) => {
                let Some(normalized) = airflow_dags::api_error::normalize_int_text(text) else {
                    return Err(None);
                };
                match normalized.parse::<i64>() {
                    Ok(number) => from_integer(number),
                    Err(_) => Err(Some(normalized)),
                }
            }
            _ => Err(None),
        }
    };
    let mut large_asset_id: Option<String> = None;
    let asset_id = match map.get("asset_id") {
        None => {
            errors.push(json!({
                "type": "missing",
                "loc": ["body", "asset_id"],
                "msg": "Field required",
                "input": Value::Object(map.clone()),
            }));
            None
        }
        Some(value) => match parse_asset_id(value) {
            Ok(id) => Some(id),
            Err(Some(id)) => {
                large_asset_id = Some(id);
                None
            }
            Err(None) => {
                errors.push(int_error(value));
                None
            }
        },
    };
    let partition_key = match map.get("partition_key") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => {
            if text.chars().count() > 250 {
                errors.push(json!({
                    "type": "string_too_long",
                    "loc": ["body", "partition_key"],
                    "msg": "String should have at most 250 characters",
                    "input": text,
                    "ctx": { "max_length": 250 },
                }));
            }
            if !text.chars().any(|ch| !ch.is_whitespace()) {
                errors.push(json!({
                    "type": "string_pattern_mismatch",
                    "loc": ["body", "partition_key"],
                    "msg": "String should match pattern '\\S'",
                    "input": text,
                    "ctx": { "pattern": "\\S" },
                }));
            }
            Some(text.clone())
        }
        Some(value) => {
            errors.push(json!({
                "type": "string_type",
                "loc": ["body", "partition_key"],
                "msg": "Input should be a valid string",
                "input": value,
            }));
            None
        }
    };
    let extra: Map<String, Value> = match map.get("extra") {
        None => Map::new(),
        Some(Value::Object(object)) => object.clone(),
        Some(value) => {
            errors.push(json!({
                "type": "dict_type",
                "loc": ["body", "extra"],
                "msg": "Input should be a valid dictionary",
                "input": value,
            }));
            Map::new()
        }
    };
    let mut access_control = None;
    match map.get("access_control") {
        None | Some(Value::Null) => {}
        Some(Value::Object(object)) => {
            let consumer_teams = match object.get("consumer_teams") {
                None | Some(Value::Null) => None,
                Some(Value::Array(items)) => {
                    let mut teams = Vec::new();
                    let mut ok = true;
                    for (index, item) in items.iter().enumerate() {
                        match item {
                            Value::String(text) => teams.push(text.clone()),
                            other => {
                                ok = false;
                                errors.push(json!({
                                    "type": "string_type",
                                    "loc": ["body", "access_control", "consumer_teams", index],
                                    "msg": "Input should be a valid string",
                                    "input": other,
                                }));
                            }
                        }
                    }
                    ok.then_some(teams)
                }
                Some(value) => {
                    errors.push(json!({
                        "type": "list_type",
                        "loc": ["body", "access_control", "consumer_teams"],
                        "msg": "Input should be a valid list",
                        "input": value,
                    }));
                    None
                }
            };
            let allow_global = match object.get("allow_global") {
                None => true,
                Some(value) => match as_bool(value) {
                    Some(flag) => flag,
                    None => {
                        let (kind, message) = match value {
                            Value::Null | Value::Object(_) | Value::Array(_) => {
                                ("bool_type", "Input should be a valid boolean")
                            }
                            _ => (
                                "bool_parsing",
                                "Input should be a valid boolean, unable to interpret input",
                            ),
                        };
                        errors.push(json!({
                            "type": kind,
                            "loc": ["body", "access_control", "allow_global"],
                            "msg": message,
                            "input": value,
                        }));
                        true
                    }
                },
            };
            for (key, value) in object {
                if !matches!(key.as_str(), "consumer_teams" | "allow_global") {
                    errors.push(json!({
                        "type": "extra_forbidden",
                        "loc": ["body", "access_control", key],
                        "msg": "Extra inputs are not permitted",
                        "input": value,
                    }));
                }
            }
            access_control = Some(airflow_api_core::ui::assets::AssetEventAccessControl {
                consumer_teams,
                allow_global,
            });
        }
        Some(value) => {
            errors.push(json!({
                "type": "model_attributes_type",
                "loc": ["body", "access_control"],
                "msg": "Input should be a valid dictionary or object to extract fields from",
                "input": value,
            }));
        }
    }
    for (key, value) in &map {
        if !matches!(
            key.as_str(),
            "asset_id" | "partition_key" | "extra" | "access_control"
        ) {
            errors.push(json!({
                "type": "extra_forbidden",
                "loc": ["body", key],
                "msg": "Extra inputs are not permitted",
                "input": value,
            }));
        }
    }
    if !errors.is_empty() {
        record_create_event(&query, &body, json_content, user_id.as_deref()).await;
        // FastAPI validates the shared body once for `requires_access_asset` and once for the route.
        let first = errors.clone();
        errors.extend(first);
        return create_event_error(unprocessable(errors));
    }
    if let Some(response) = crate::auth::authorize(
        "POST /api/v2/assets/events",
        "POST",
        caller.clone(),
        &params,
    )
    .await
    {
        return response;
    }
    record_create_event(&query, &body, json_content, user_id.as_deref()).await;
    if let Some(id) = large_asset_id {
        return json(
            StatusCode::NOT_FOUND,
            serde_json::json!({"detail": format!("Asset with ID: `{id}` was not found")})
                .to_string(),
        );
    }
    let rest_body = airflow_api_core::ui::assets::RestCreateAssetEventBody {
        asset_id: asset_id.unwrap_or_default(),
        partition_key,
        extra,
        access_control: access_control.clone(),
    };
    let teams = if airflow_config::multi_team() && airflow_auth::simple::enabled() {
        let source_teams = match caller
            .as_ref()
            .and_then(airflow_auth::simple::User::from_claims)
        {
            Some(user) => match super::simple_auth::teams(&user).await {
                Ok(Some(teams)) => teams.into_iter().collect(),
                Ok(None) => std::collections::HashSet::new(),
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
            },
            None => std::collections::HashSet::new(),
        };
        Some(airflow_assets::CreateEventTeams {
            source_teams,
            allow_consumer_teams: access_control
                .as_ref()
                .and_then(|control| control.consumer_teams.clone()),
            allow_global_consumers: access_control
                .as_ref()
                .map(|control| control.allow_global)
                .unwrap_or(true),
        })
    } else {
        None
    };
    match airflow_api_core::ui::assets::create_asset_event_rest(&rest_body, teams).await {
        Ok(response) => json(
            StatusCode::OK,
            serde_json::to_string(&response).expect("AssetEventResponse always serialises"),
        ),
        Err(err) => create_event_core_error(err),
    }
}

/// `/api/v2/assets/{asset_id}/state-store[...]`.
async fn state_store(_route: &str, params: HashMap<String, String>, req: Request) -> Response {
    let Some(raw_asset_id) = params.get("asset_id") else {
        return json(
            StatusCode::NOT_FOUND,
            r#"{"error":"API route not found"}"#.to_string(),
        );
    };
    let Some(asset_id) = raw_asset_id.parse::<i32>().ok() else {
        return json(
            StatusCode::UNPROCESSABLE_ENTITY,
            airflow_assets::state_store::Error::path_int(raw_asset_id).body(),
        );
    };
    let pool = match airflow_assets::state_store::db().await {
        Ok(pool) => pool,
        Err(err) => {
            return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
        }
    };
    match airflow_assets::state_store::asset_exists(pool, asset_id).await {
        Ok(true) => {}
        Ok(false) => {
            return json(
                StatusCode::NOT_FOUND,
                airflow_assets::state_store::missing_asset(asset_id),
            );
        }
        Err(err) => {
            return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
        }
    }
    let query = req.uri().query().unwrap_or_default().to_string();
    let Some(key) = params.get("key").cloned() else {
        // `/state-store`: GET lists, DELETE clears.
        if req.method() == Method::DELETE {
            return match airflow_assets::state_store::clear(pool, asset_id).await {
                Ok(()) => StatusCode::NO_CONTENT.into_response(),
                Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
            };
        }
        let (limit, offset) = match airflow_assets::state_store::page(&query) {
            Ok(page) => page,
            Err(err) => return state_store_error(err),
        };
        return match airflow_assets::state_store::list(pool, asset_id, limit, offset).await {
            Ok(entries) => json(StatusCode::OK, entries.to_json()),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    };
    if req.method() == Method::DELETE {
        return match airflow_assets::state_store::delete_key(pool, asset_id, &key).await {
            Ok(()) => StatusCode::NO_CONTENT.into_response(),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }
    if req.method() == Method::PUT {
        let body = match axum::body::to_bytes(req.into_body(), BODY_LIMIT).await {
            Ok(body) => body,
            Err(_) => {
                return json(
                    StatusCode::BAD_REQUEST,
                    r#"{"detail":"body too large"}"#.to_string(),
                );
            }
        };
        let value = match airflow_assets::state_store::put_body(&body) {
            Ok(value) => value,
            Err(err) => return state_store_error(err),
        };
        return match airflow_assets::state_store::put(pool, asset_id, &key, &value).await {
            Ok(()) => StatusCode::NO_CONTENT.into_response(),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }
    match airflow_assets::state_store::get(pool, asset_id, &key).await {
        Ok(Some(entry)) => json(StatusCode::OK, entry.to_json()),
        Ok(None) => json(
            StatusCode::NOT_FOUND,
            airflow_assets::state_store::missing_key(&key),
        ),
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

fn state_store_error(err: airflow_assets::state_store::Error) -> Response {
    let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST);
    json(status, err.body())
}

/// Bodies are small JSON documents; the API's largest is a task state value.
const BODY_LIMIT: usize = 1 << 20;
