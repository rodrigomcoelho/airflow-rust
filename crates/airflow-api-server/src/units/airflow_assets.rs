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
    if req.method() != Method::GET
        && !is_state_store
        && !(is_queued_events && req.method() == Method::DELETE)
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
    if let Some(response) = crate::auth::authorize(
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
        let pool = match airflow_assets::state_store::db().await {
            Ok(pool) => pool,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        return match airflow_assets::upstream_events::upstream_events(pool, dag_id, run_id, None)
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
        let body = match airflow_assets::parse_asset_params(query) {
            Ok(params) => airflow_assets::asset_list(&params)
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

/// The caller's readable Dags (`ReadableDagsFilterDep`); `None` is the global `DAGs` read.
async fn readable_dags(caller: Option<Claims>) -> Result<Option<HashSet<String>>, Response> {
    let Some(caller) = caller else {
        return Err(json(
            StatusCode::FORBIDDEN,
            r#"{"detail":"Forbidden"}"#.to_string(),
        ));
    };
    airflow_fab::authorize::Permissions::for_claims(&caller)
        .await
        .map(|permissions| permissions.readable_dags())
        .map_err(|err| json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)))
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
        let body = axum::body::to_bytes(req.into_body(), 1 << 20)
            .await
            .unwrap_or_default();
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
