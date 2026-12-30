//! Native REST bulk Dag, Dag Run and Task Instance writes.

use std::collections::HashMap;

use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

use airflow_auth::Claims;
use airflow_fab::authorize::{Entity, Permissions};

const BODY_LIMIT: usize = crate::original::MAX_PROXY_BODY;

fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn forbidden() -> Response {
    json(
        StatusCode::FORBIDDEN,
        r#"{"detail":"Forbidden"}"#.to_string(),
    )
}

fn api_response(error: airflow_dags::ApiError) -> Response {
    // The text of a database error stays in the server log.
    if let airflow_dags::ApiError::Internal(message) = &error {
        return internal(message);
    }
    let status = StatusCode::from_u16(error.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json(status, error.body())
}

fn internal(error: impl std::fmt::Display) -> Response {
    json(
        StatusCode::INTERNAL_SERVER_ERROR,
        crate::error::body(error.to_string()),
    )
}

async fn permissions_for(caller: &Claims) -> Result<Permissions, Response> {
    Permissions::for_claims(caller).await.map_err(internal)
}

async fn authorize_dags(
    permissions: &Permissions,
    method: &str,
    dag_ids: impl IntoIterator<Item = String>,
) -> bool {
    for dag_id in dag_ids {
        if !airflow_fab::authorize::authorize_dag_or_missing(
            permissions,
            method,
            Some(&dag_id),
            Entity::None,
        )
        .await
        {
            return false;
        }
    }
    true
}

async fn authorize_runs(
    permissions: &Permissions,
    method: &str,
    dag_ids: impl IntoIterator<Item = String>,
) -> bool {
    for dag_id in dag_ids {
        if !airflow_fab::authorize::authorize_dag_or_missing(
            permissions,
            method,
            Some(&dag_id),
            Entity::Run,
        )
        .await
        {
            return false;
        }
    }
    true
}

pub async fn handle_bulk_dags(req: Request) -> Response {
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let query = req.uri().query().unwrap_or_default().to_string();
    let (_, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json(
                StatusCode::BAD_REQUEST,
                r#"{"detail":"body too large"}"#.to_string(),
            );
        }
    };
    let actions = match airflow_dags::bulk::parse_bulk_dags(&bytes) {
        Ok(actions) => actions,
        Err(error) => {
            crate::action_log::record_parts(
                "bulk_dags",
                "PATCH",
                &query,
                &HashMap::new(),
                &bytes,
                caller.as_ref().and_then(|caller| caller.sub.as_deref()),
            )
            .await;
            return api_response(error);
        }
    };
    let Some(caller) = caller else {
        return forbidden();
    };
    let permissions = match permissions_for(&caller).await {
        Ok(permissions) => permissions,
        Err(response) => return response,
    };
    let mut requests: Vec<(String, String)> = Vec::new();
    for action in &actions {
        let methods: Vec<&str> = match action.action {
            airflow_dags::bulk::ActionKind::Create => {
                if action.action_on_existence == airflow_dags::bulk::OnExistence::Overwrite {
                    vec!["POST", "PUT"]
                } else {
                    vec!["POST"]
                }
            }
            airflow_dags::bulk::ActionKind::Update => vec!["PUT"],
            airflow_dags::bulk::ActionKind::Delete => vec!["DELETE"],
        };
        for entity in &action.entities {
            for method in &methods {
                requests.push((method.to_string(), entity.dag_id.clone()));
            }
        }
    }
    if !requests.is_empty() {
        for (method, dag_id) in &requests {
            if !authorize_dags(&permissions, method, std::iter::once(dag_id.clone())).await {
                return forbidden();
            }
        }
    }
    let user_id = caller.sub.clone();
    crate::action_log::record_parts(
        "bulk_dags",
        "PATCH",
        &query,
        &HashMap::new(),
        &bytes,
        user_id.as_deref(),
    )
    .await;
    let Some(pool) = airflow_db::pool().await else {
        return json(
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"detail":"database unavailable"}"#.to_string(),
        );
    };
    match airflow_dags::bulk::execute_bulk_dags(pool, &actions).await {
        Ok(envelope) => json(StatusCode::OK, envelope.to_json()),
        Err(error) => api_response(error),
    }
}

pub async fn handle_patch_dags(req: Request) -> Response {
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let Some(caller) = caller else {
        return forbidden();
    };
    let permissions = match permissions_for(&caller).await {
        Ok(permissions) => permissions,
        Err(response) => return response,
    };
    let query = req.uri().query().unwrap_or_default().to_string();
    let pairs = airflow_dags::query::pairs(&query);
    let auth_dag = airflow_dags::query::last(&pairs, "dag_id")
        .filter(|value| !value.is_empty() && *value != "~")
        .map(str::to_string);
    let allowed = airflow_fab::authorize::authorize_dag_or_missing(
        &permissions,
        "PUT",
        auth_dag.as_deref(),
        Entity::None,
    )
    .await;
    if !allowed {
        return forbidden();
    }
    let (_, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json(
                StatusCode::BAD_REQUEST,
                r#"{"detail":"body too large"}"#.to_string(),
            );
        }
    };
    let user_id = caller.sub.clone();
    crate::action_log::record_parts(
        "patch_dags",
        "PATCH",
        &query,
        &HashMap::new(),
        &bytes,
        user_id.as_deref(),
    )
    .await;
    let parsed_query = match airflow_dags::bulk::parse_patch_dags_query(&query) {
        Ok(parsed) => parsed,
        Err(error) => return api_response(error),
    };
    let Some(pool) = airflow_db::pool().await else {
        return json(
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"detail":"database unavailable"}"#.to_string(),
        );
    };
    let editable = permissions.editable_dags();
    match airflow_dags::bulk::execute_patch_dags(pool, &bytes, &parsed_query, editable.as_ref())
        .await
    {
        Ok(body) => json(StatusCode::OK, body),
        Err(error) => api_response(error),
    }
}

pub async fn handle_bulk_dag_runs(req: Request) -> Response {
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let params = super::path_params("/api/v2/dags/{dag_id}/dagRuns", req.uri().path());
    let Some(path_dag_id) = params.get("dag_id").cloned() else {
        return json(
            StatusCode::NOT_FOUND,
            r#"{"error":"API route not found"}"#.to_string(),
        );
    };
    let query = req.uri().query().unwrap_or_default().to_string();
    let (_, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json(
                StatusCode::BAD_REQUEST,
                r#"{"detail":"body too large"}"#.to_string(),
            );
        }
    };
    let actions = match airflow_dags::bulk::parse_bulk_dag_runs(&bytes) {
        Ok(actions) => actions,
        Err(error) => {
            crate::action_log::record_parts(
                "bulk_dag_runs",
                "PATCH",
                &query,
                &params,
                &bytes,
                caller.as_ref().and_then(|caller| caller.sub.as_deref()),
            )
            .await;
            return api_response(error);
        }
    };
    let Some(caller) = caller else {
        return forbidden();
    };
    let permissions = match permissions_for(&caller).await {
        Ok(permissions) => permissions,
        Err(response) => return response,
    };
    let mut requests: Vec<(String, String)> = Vec::new();
    for action in &actions {
        let methods: Vec<&str> = match action.action {
            airflow_dags::bulk::ActionKind::Create => {
                if action.action_on_existence == airflow_dags::bulk::OnExistence::Overwrite {
                    vec!["POST", "PUT"]
                } else {
                    vec!["POST"]
                }
            }
            airflow_dags::bulk::ActionKind::Update => vec!["PUT"],
            airflow_dags::bulk::ActionKind::Delete => vec!["DELETE"],
        };
        for entity in &action.entities {
            let dag_id = if entity.is_string {
                path_dag_id.clone()
            } else {
                entity
                    .dag_id
                    .clone()
                    .filter(|id| !id.is_empty())
                    .unwrap_or_else(|| path_dag_id.clone())
            };
            if dag_id.is_empty() || dag_id == "~" {
                continue;
            }
            for method in &methods {
                requests.push((method.to_string(), dag_id.clone()));
            }
        }
    }
    for (method, dag_id) in &requests {
        if !authorize_runs(&permissions, method, std::iter::once(dag_id.clone())).await {
            return forbidden();
        }
    }
    let user_id = caller.sub.clone();
    crate::action_log::record_parts(
        "bulk_dag_runs",
        "PATCH",
        &query,
        &params,
        &bytes,
        user_id.as_deref(),
    )
    .await;
    let Some(pool) = airflow_db::pool().await else {
        return json(
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"detail":"database unavailable"}"#.to_string(),
        );
    };
    match airflow_dags::bulk::execute_bulk_dag_runs(
        pool,
        &path_dag_id,
        &actions,
        user_id.as_deref(),
    )
    .await
    {
        Ok(envelope) => json(StatusCode::OK, envelope.to_json()),
        Err(error) => api_response(error),
    }
}

/// `Err` hands the request to the original: a named Dag has a task whose `executor_config` a new
/// attempt could not be written with natively.
pub async fn unsupported_bulk_task_instances(req: Request) -> Result<Request, Box<Request>> {
    let params = super::path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
        req.uri().path(),
    );
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, BODY_LIMIT).await else {
        return Err(Box::new(Request::from_parts(
            parts,
            axum::body::Body::empty(),
        )));
    };
    let mut dag_ids: std::collections::BTreeSet<String> =
        params.get("dag_id").cloned().into_iter().collect();
    // A run range is not ported: the whole request goes to the reference, before any write.
    let mut run_range = false;
    for action in airflow_dags::bulk::parse_bulk_task_instances(&bytes).unwrap_or_default() {
        run_range |= action
            .entities
            .iter()
            .any(|entity| entity.include_future || entity.include_past);
        dag_ids.extend(
            action
                .entities
                .into_iter()
                .filter_map(|entity| entity.dag_id),
        );
    }
    let req = Request::from_parts(parts, axum::body::Body::from(bytes));
    if run_range {
        return Err(Box::new(req));
    }
    for dag_id in dag_ids {
        if airflow_dags::dag_has_unsupported_executor_config(&dag_id).await {
            return Err(Box::new(req));
        }
    }
    Ok(req)
}

pub async fn handle_bulk_task_instances(req: Request) -> Response {
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let params = super::path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
        req.uri().path(),
    );
    let (Some(path_dag_id), Some(path_run_id)) = (
        params.get("dag_id").cloned(),
        params.get("dag_run_id").cloned(),
    ) else {
        return json(
            StatusCode::NOT_FOUND,
            r#"{"error":"API route not found"}"#.to_string(),
        );
    };
    if let Some(response) = crate::auth::authorize(
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
        "PATCH",
        caller.clone(),
        &params,
    )
    .await
    {
        return response;
    }
    let (_, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json(
                StatusCode::BAD_REQUEST,
                r#"{"detail":"body too large"}"#.to_string(),
            );
        }
    };
    let actions = match airflow_dags::bulk::parse_bulk_task_instances(&bytes) {
        Ok(actions) => actions,
        Err(error) => return api_response(error),
    };
    let Some(caller) = caller else {
        return forbidden();
    };
    let permissions = match permissions_for(&caller).await {
        Ok(permissions) => permissions,
        Err(response) => return response,
    };
    let mut authorized: HashMap<(String, String), bool> = HashMap::new();
    for action in &actions {
        let method = if action.action == airflow_dags::bulk::ActionKind::Delete {
            "DELETE"
        } else {
            "PUT"
        };
        for entity in &action.entities {
            let dag_id = if entity.is_string {
                path_dag_id.clone()
            } else {
                entity
                    .dag_id
                    .clone()
                    .filter(|id| !id.is_empty())
                    .unwrap_or_else(|| path_dag_id.clone())
            };
            let run_id = if entity.is_string {
                path_run_id.clone()
            } else {
                entity
                    .dag_run_id
                    .clone()
                    .filter(|id| !id.is_empty())
                    .unwrap_or_else(|| path_run_id.clone())
            };
            if dag_id == "~" || run_id == "~" {
                continue;
            }
            let key = (dag_id.clone(), method.to_string());
            if authorized.contains_key(&key) {
                continue;
            }
            let allowed = airflow_fab::authorize::authorize_dag_or_missing(
                &permissions,
                method,
                Some(&dag_id),
                Entity::TaskInstance,
            )
            .await;
            authorized.insert(key, allowed);
        }
    }
    let user_id = caller.sub.clone();
    let Some(pool) = airflow_db::pool().await else {
        return json(
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"detail":"database unavailable"}"#.to_string(),
        );
    };
    match airflow_dags::bulk::execute_bulk_task_instances(
        pool,
        &path_dag_id,
        &path_run_id,
        &actions,
        user_id.as_deref(),
        &authorized,
    )
    .await
    {
        Ok(envelope) => json(StatusCode::OK, envelope.to_json()),
        Err(error) => api_response(error),
    }
}
