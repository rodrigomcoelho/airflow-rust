//! Glue from the front door to `airflow-ops`: import errors and event logs.
//!
//! Auth is enforced here (ADR-027); parsing and queries live in the unit.

use std::collections::HashMap;

use axum::extract::Request;
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn path_int(name: &str, raw: &str) -> Response {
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

fn forbidden() -> Response {
    json(
        StatusCode::FORBIDDEN,
        r#"{"detail":"Forbidden"}"#.to_string(),
    )
}

async fn caller_permissions(
    caller: Option<airflow_auth::Claims>,
) -> Result<airflow_fab::authorize::Permissions, Response> {
    let Some(caller) = caller else {
        return Err(forbidden());
    };
    airflow_fab::authorize::Permissions::for_claims(&caller)
        .await
        .map_err(|err| json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)))
}

fn backfill_not_found() -> Response {
    json(
        StatusCode::NOT_FOUND,
        r#"{"detail":"Backfill not found"}"#.to_string(),
    )
}

fn path_non_negative(name: &str, raw: &str) -> Response {
    json(
        StatusCode::UNPROCESSABLE_ENTITY,
        serde_json::json!({
            "detail": [{
                "type": "greater_than_equal",
                "loc": ["path", name],
                "msg": "Input should be greater than or equal to 0",
                "input": raw,
                "ctx": {"ge": 0},
            }]
        })
        .to_string(),
    )
}

fn lifecycle_error(err: airflow_ops::LifecycleError) -> Response {
    match err {
        airflow_ops::LifecycleError::NotFound => backfill_not_found(),
        airflow_ops::LifecycleError::Conflict(message) => json(
            StatusCode::CONFLICT,
            serde_json::json!({ "detail": message }).to_string(),
        ),
        airflow_ops::LifecycleError::Internal(message) => json(
            StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(&message),
        ),
    }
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

pub async fn handle(route: &str, params: HashMap<String, String>, req: Request) -> Response {
    if req.method() != Method::GET && req.method() != Method::PUT {
        return not_allowed();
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

    if route.ends_with("/eventLogs/{event_log_id}") {
        let Some(raw) = params.get("event_log_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let Ok(id) = raw.parse::<i32>() else {
            return json(
                StatusCode::BAD_REQUEST,
                serde_json::json!({ "detail": "'event_log_id' must be an integer" }).to_string(),
            );
        };
        let row_dag_id = match airflow_ops::event_log_row_dag_id(id).await {
            Ok(row_dag_id) => row_dag_id,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        match row_dag_id {
            // A missing row still authorizes through `requires_access_event_log`:
            // `requires_access_dag` reads `dag_id` from the query when the row has none.
            None => {
                let permissions = match caller_permissions(crate::auth::caller(&req)).await {
                    Ok(permissions) => permissions,
                    Err(response) => return response,
                };
                let query = req.uri().query().unwrap_or_default();
                let pairs = airflow_dags::query::pairs(query);
                let raw_dag_id = airflow_dags::query::last(&pairs, "dag_id").unwrap_or_default();
                let dag_id = (!raw_dag_id.is_empty() && raw_dag_id != "~").then_some(raw_dag_id);
                let allowed = match dag_id {
                    None => airflow_fab::authorize::authorize_dag(
                        &permissions,
                        "GET",
                        None,
                        airflow_fab::authorize::Entity::AuditLog,
                    ),
                    Some(dag_id) => {
                        airflow_fab::authorize::authorize_dag_or_missing(
                            &permissions,
                            "GET",
                            Some(dag_id),
                            airflow_fab::authorize::Entity::AuditLog,
                        )
                        .await
                    }
                };
                if !allowed {
                    return forbidden();
                }
                return json(
                    StatusCode::NOT_FOUND,
                    format!(r#"{{"detail":"The Event Log with id: `{id}` not found"}}"#),
                );
            }
            // A row not tied to a Dag is gated on `All Audit Logs`, not the Audit Logs entity.
            Some(None) => {
                let permissions = match caller_permissions(crate::auth::caller(&req)).await {
                    Ok(permissions) => permissions,
                    Err(response) => return response,
                };
                if !permissions.has("can_read", "All Audit Logs") {
                    return forbidden();
                }
            }
            Some(Some(dag_id)) => {
                let permissions = match caller_permissions(crate::auth::caller(&req)).await {
                    Ok(permissions) => permissions,
                    Err(response) => return response,
                };
                if !airflow_fab::authorize::authorize_dag_or_missing(
                    &permissions,
                    "GET",
                    Some(&dag_id),
                    airflow_fab::authorize::Entity::AuditLog,
                )
                .await
                {
                    return forbidden();
                }
            }
        }
        let log = match airflow_ops::event_log(id).await {
            Ok(Some(log)) => log,
            Ok(None) => {
                return json(
                    StatusCode::NOT_FOUND,
                    format!(r#"{{"detail":"The Event Log with id: `{id}` not found"}}"#),
                );
            }
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        return json(StatusCode::OK, log.to_json());
    }

    if route.ends_with("/importErrors/{import_error_id}") {
        let Some(raw) = params.get("import_error_id") else {
            return json(
                StatusCode::NOT_FOUND,
                r#"{"error":"API route not found"}"#.to_string(),
            );
        };
        let Ok(id) = raw.parse::<i32>() else {
            return path_int("import_error_id", raw);
        };
        let mut error = match airflow_ops::import_error(id).await {
            Ok(Some(error)) => error,
            Ok(None) => {
                return json(
                    StatusCode::NOT_FOUND,
                    format!(
                        r#"{{"detail":"The ImportError with import_error_id: `{id}` was not found"}}"#
                    ),
                );
            }
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        let dag_ids =
            match airflow_ops::import_error_dag_ids(error.bundle_name.as_deref(), &error.filename)
                .await
            {
                Ok(dag_ids) => dag_ids,
                Err(err) => {
                    return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
                }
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
        if dag_ids.is_empty() {
            if !permissions.has("can_read", "All Import Errors") {
                return json(
                    StatusCode::FORBIDDEN,
                    r#"{"detail":"You do not have permission to view import errors for files with no registered Dag"}"#
                        .to_string(),
                );
            }
        } else if let Some(readable) = permissions.readable_dags() {
            if !dag_ids.iter().any(|dag_id| readable.contains(dag_id)) {
                return json(
                    StatusCode::FORBIDDEN,
                    r#"{"detail":"You do not have read permission on any of the Dags in the file"}"#
                        .to_string(),
                );
            }
            if dag_ids.iter().any(|dag_id| !readable.contains(dag_id)) {
                error.stacktrace =
                    "REDACTED - you do not have read permission on all Dags in the file"
                        .to_string();
            }
        }
        return json(StatusCode::OK, error.to_json());
    }

    if let Some(raw_id) = params.get("backfill_id") {
        return backfill(route, raw_id, params.clone(), req).await;
    }

    let query = req.uri().query().unwrap_or_default();
    let body = if route.ends_with("importErrors") {
        let Some(caller) = crate::auth::caller(&req) else {
            return forbidden();
        };
        let permissions = match airflow_fab::authorize::Permissions::for_claims(&caller).await {
            Ok(permissions) => permissions,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        let readable = permissions.readable_dags();
        let scope = airflow_ops::ReadScope {
            dag_ids: readable.as_ref(),
            without_dag: permissions.has("can_read", "All Import Errors"),
        };
        match airflow_ops::parse_import_error_params(query) {
            Ok(params) => airflow_ops::import_errors(&params, scope)
                .await
                .map(|errors| errors.to_json()),
            Err(err) => {
                return json(
                    StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
                    err.body(),
                );
            }
        }
    } else if route.ends_with("backfills") {
        let params = match airflow_ops::parse_backfill_params(query) {
            Ok(params) => params,
            Err(err) => {
                return json(
                    StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
                    err.body(),
                );
            }
        };
        // `requires_access_backfill` without an id reads the query dag
        // (`security.py:213-215,597-640`): GET RUN on it, list semantics for `~`.
        let Some(caller) = crate::auth::caller(&req) else {
            return forbidden();
        };
        let permissions = match airflow_fab::authorize::Permissions::for_claims(&caller).await {
            Ok(permissions) => permissions,
            Err(err) => {
                return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
            }
        };
        let dag_id = if params.dag_id == "~" {
            None
        } else {
            Some(params.dag_id.as_str())
        };
        if !airflow_fab::authorize::authorize_dag(
            &permissions,
            "GET",
            dag_id,
            airflow_fab::authorize::Entity::Run,
        ) && !airflow_fab::authorize::missing_dag_allowed(&permissions, "GET", dag_id)
            .await
            .unwrap_or(false)
        {
            return forbidden();
        }
        airflow_ops::backfill_list(&params)
            .await
            .map(|backfills| backfills.to_json())
    } else if route.ends_with("jobs") {
        match airflow_ops::parse_job_params(query) {
            Ok(params) => airflow_ops::job_list(&params)
                .await
                .map(|jobs| jobs.to_json()),
            Err(err) => {
                return json(
                    StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
                    err.body(),
                );
            }
        }
    } else {
        let permissions = match caller_permissions(crate::auth::caller(&req)).await {
            Ok(permissions) => permissions,
            Err(response) => return response,
        };
        // `requires_access_event_log("GET")` has no `event_log_id` to read, so it authorizes the
        // query `dag_id` when present (`~` is the list wildcard) and the list otherwise.
        let pairs = airflow_dags::query::pairs(query);
        let raw_dag_id = airflow_dags::query::last(&pairs, "dag_id").unwrap_or_default();
        let dag_id = (!raw_dag_id.is_empty() && raw_dag_id != "~").then_some(raw_dag_id);
        let allowed = match dag_id {
            None => airflow_fab::authorize::authorize_dag(
                &permissions,
                "GET",
                None,
                airflow_fab::authorize::Entity::AuditLog,
            ),
            Some(dag_id) => {
                airflow_fab::authorize::authorize_dag_or_missing(
                    &permissions,
                    "GET",
                    Some(dag_id),
                    airflow_fab::authorize::Entity::AuditLog,
                )
                .await
            }
        };
        if !allowed {
            return forbidden();
        }
        let readable = permissions.readable_dags();
        let scope = airflow_ops::ReadScope {
            dag_ids: readable.as_ref(),
            without_dag: permissions.has("can_read", "All Audit Logs"),
        };
        let params = match airflow_ops::parse_event_log_params(query) {
            Ok(params) => params,
            Err(err) => {
                return json(
                    StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
                    err.body(),
                );
            }
        };
        airflow_ops::event_logs(&params, scope)
            .await
            .map(|logs| logs.to_json())
    };

    match body {
        Ok(body) => json(StatusCode::OK, body),
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

async fn backfill(
    route: &str,
    raw_id: &str,
    params: HashMap<String, String>,
    req: Request,
) -> Response {
    let method = if route.starts_with("PUT ") {
        "PUT"
    } else {
        "GET"
    };
    let query = req.uri().query().unwrap_or_default().to_string();
    let caller = crate::auth::caller(&req);
    let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
    // The write routes list `action_logging()` before the access dependency
    // (`routes/public/backfills.py:174-181`): a 403/404/409 is audited too.
    if method == "PUT" {
        let event = if route.ends_with("/pause") {
            "pause_backfill"
        } else if route.ends_with("/unpause") {
            "unpause_backfill"
        } else {
            "cancel_backfill"
        };
        let body = crate::action_log::json_body(req).await;
        crate::action_log::record_parts(event, "PUT", &query, &params, &body, user_id.as_deref())
            .await;
    }
    let Some(caller) = caller else {
        return forbidden();
    };
    let permissions = match airflow_fab::authorize::Permissions::for_claims(&caller).await {
        Ok(permissions) => permissions,
        Err(err) => {
            return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
        }
    };
    let id = match raw_id.parse::<i32>() {
        Ok(id) if id >= 0 => id,
        Ok(_) => return backfill_invalid_id(method, &permissions, raw_id),
        Err(_) => return backfill_invalid_id(method, &permissions, raw_id),
    };
    let dag_id = match airflow_ops::backfill_dag_id(id).await {
        Ok(Some(dag_id)) => dag_id,
        Ok(None) => return backfill_not_found(),
        Err(err) => {
            return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
        }
    };
    // `_authorize_backfill_in_path` (`security.py:565-584`).
    if !airflow_fab::authorize::authorize_dag_or_missing(
        &permissions,
        method,
        Some(&dag_id),
        airflow_fab::authorize::Entity::Run,
    )
    .await
    {
        if method != "GET"
            && airflow_fab::authorize::authorize_dag_or_missing(
                &permissions,
                "GET",
                Some(&dag_id),
                airflow_fab::authorize::Entity::Run,
            )
            .await
        {
            return forbidden();
        }
        return backfill_not_found();
    }
    if route.ends_with("/dag_runs") {
        let params = match airflow_ops::parse_backfill_dag_run_params(&query) {
            Ok(params) => params,
            Err(err) => {
                return json(
                    StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
                    err.body(),
                );
            }
        };
        return match airflow_ops::backfill_dag_runs(id, &params).await {
            Ok(Some(runs)) => json(StatusCode::OK, runs.to_json()),
            Ok(None) => backfill_not_found(),
            Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
        };
    }
    if route.ends_with("/pause") || route.ends_with("/unpause") {
        let paused = route.ends_with("/pause");
        return match airflow_ops::set_paused(id, paused).await {
            Ok(backfill) => json(StatusCode::OK, backfill.to_json()),
            Err(err) => lifecycle_error(err),
        };
    }
    if route.ends_with("/cancel") {
        return match airflow_ops::cancel(id).await {
            Ok(backfill) => json(StatusCode::OK, backfill.to_json()),
            Err(err) => lifecycle_error(err),
        };
    }
    match airflow_ops::backfill(id).await {
        Ok(Some(backfill)) => json(StatusCode::OK, backfill.to_json()),
        Ok(None) => backfill_not_found(),
        Err(err) => json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    }
}

fn backfill_invalid_id(
    method: &str,
    permissions: &airflow_fab::authorize::Permissions,
    raw: &str,
) -> Response {
    // An id the handler's parser rejects skips `_authorize_backfill_in_path` and falls back to
    // `requires_access_dag(method, RUN, None)` (`security.py:597-640`), then the 422.
    if !airflow_fab::authorize::authorize_dag(
        permissions,
        method,
        None,
        airflow_fab::authorize::Entity::Run,
    ) {
        return forbidden();
    }
    if raw.parse::<i128>().is_err() {
        return path_int("backfill_id", raw);
    }
    path_non_negative("backfill_id", raw)
}
