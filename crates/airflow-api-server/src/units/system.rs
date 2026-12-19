//! Native multi-team handlers for Dag bundles and the dashboard endpoints.

use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

use airflow_fab::authorize::{Entity, Permissions, authorize_dag};

use super::simple_auth;
use crate::original::{self, Original};

fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn detail(message: &str) -> String {
    format!(
        r#"{{"detail":{}}}"#,
        serde_json::to_string(message).unwrap_or_default()
    )
}

fn forbidden() -> Response {
    json(StatusCode::FORBIDDEN, detail("Forbidden"))
}

fn api_error(err: airflow_api_core::ApiError) -> Response {
    json(
        StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        err.body(),
    )
}

async fn permissions(caller: Option<airflow_auth::Claims>) -> Result<Permissions, Response> {
    let Some(caller) = caller else {
        return Err(forbidden());
    };
    Permissions::for_claims(&caller)
        .await
        .map_err(|err| json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)))
}

fn bundle_response<T: serde::Serialize>(value: &T) -> Response {
    match serde_json::to_string(value) {
        Ok(body) => json(StatusCode::OK, body),
        Err(err) => json(
            StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(err.to_string()),
        ),
    }
}

/// `GET /api/v2/dagBundles` from the metadata database. `requires_access_dag_bundles` needs
/// `can_read` on `Dag Bundles`; multi-team Simple callers only see their teams' bundles plus
/// team-less ones.
pub async fn dag_bundles_list(original: Original, req: Request) -> Response {
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let permissions = match permissions(caller).await {
        Ok(permissions) => permissions,
        Err(response) => return response,
    };
    if !permissions.has("can_read", "Dag Bundles") {
        return forbidden();
    }
    let bundle_teams = permissions.readable_bundle_teams();
    let query = req.uri().query().unwrap_or_default().to_string();
    match airflow_api_core::ui::bundles::bundles(&query, bundle_teams.as_ref()).await {
        Ok(body) => bundle_response(&body),
        Err(airflow_api_core::ApiError::Unsupported(_)) => {
            original::proxy(State(original), req).await
        }
        Err(err) => api_error(err),
    }
}

/// `GET /api/v2/dagBundles/{bundle_name}`.
pub async fn dag_bundle(original: Original, bundle_name: String, req: Request) -> Response {
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let permissions = match permissions(caller).await {
        Ok(permissions) => permissions,
        Err(response) => return response,
    };
    if !permissions.has("can_read", "Dag Bundles") {
        return forbidden();
    }
    let bundle_teams = permissions.readable_bundle_teams();
    match airflow_api_core::ui::bundles::bundle(&bundle_name, bundle_teams.as_ref()).await {
        Ok(body) => bundle_response(&body),
        Err(airflow_api_core::ApiError::Unsupported(_)) => {
            original::proxy(State(original), req).await
        }
        Err(err) => api_error(err),
    }
}

/// `GET /api/v2/dagBundles/{bundle_name}/files`.
pub async fn dag_bundle_files(original: Original, bundle_name: String, req: Request) -> Response {
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let permissions = match permissions(caller).await {
        Ok(permissions) => permissions,
        Err(response) => return response,
    };
    if !permissions.has("can_read", "Dag Bundles") {
        return forbidden();
    }
    let bundle_teams = permissions.readable_bundle_teams();
    let query = req.uri().query().unwrap_or_default().to_string();
    match airflow_api_core::ui::bundles::files(&query, &bundle_name, bundle_teams.as_ref()).await {
        Ok(body) => bundle_response(&body),
        Err(airflow_api_core::ApiError::Unsupported(_)) => {
            original::proxy(State(original), req).await
        }
        Err(err) => api_error(err),
    }
}

/// `GET /ui/dagBundles/count`: readable by anyone who can read a Dag, unlike `GET /dagBundles`.
pub async fn dag_bundles_count(req: Request) -> Response {
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let permissions = match permissions(caller).await {
        Ok(permissions) => permissions,
        Err(response) => return response,
    };
    if !authorize_dag(&permissions, "GET", None, Entity::None) {
        return forbidden();
    }
    let readable = permissions.readable_dags();
    match airflow_api_core::ui::bundles::count(
        readable.as_ref(),
        permissions.has("can_read", "All Import Errors"),
    )
    .await
    {
        Ok(total_entries) => json(
            StatusCode::OK,
            serde_json::json!({ "total_entries": total_entries }).to_string(),
        ),
        Err(err) => api_error(err),
    }
}

/// `GET /ui/dashboard/dag_stats` (`core_api/routes/ui/dashboard.py:134-190`).
pub async fn dashboard_dag_stats(original: Original, req: Request) -> Response {
    if !simple_auth::multi_team_enabled() {
        return original::proxy(State(original), req).await;
    }
    let claims = match crate::auth::claims(crate::auth::token(&req)).await {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let permissions = match Permissions::for_claims(&claims).await {
        Ok(permissions) => permissions,
        Err(err) => return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    };
    if !authorize_dag(&permissions, "GET", None, Entity::None) {
        return forbidden();
    }
    let readable = permissions.readable_dags();
    match airflow_api_core::ui::dashboard::dag_stats(readable.as_ref()).await {
        Ok(body) => bundle_response(&body),
        Err(err) => api_error(err),
    }
}

fn query_value(query: &str, name: &str) -> Option<String> {
    form_urlencoded::parse(query.as_bytes())
        .filter(|(key, _)| key == name)
        .last()
        .map(|(_, value)| value.into_owned())
}

fn parse_naive_datetime(value: &str) -> Option<chrono::NaiveDateTime> {
    for format in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(value, format) {
            return Some(naive);
        }
    }
    let date = chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()?;
    date.and_hms_opt(0, 0, 0)
}

fn parse_datetime(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    if let Ok(datetime) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(datetime.with_timezone(&chrono::Utc));
    }
    for format in [
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%dT%H:%M:%S%.f%z",
        "%Y-%m-%d %H:%M:%S%.f%z",
    ] {
        if let Ok(datetime) = chrono::DateTime::parse_from_str(value, format) {
            return Some(datetime.with_timezone(&chrono::Utc));
        }
    }
    let naive = match value.strip_suffix('Z') {
        Some(rest) if rest.contains(':') => rest,
        _ => value,
    };
    parse_naive_datetime(naive).map(|naive| naive.and_utc())
}

fn invalid_datetime(value: &str) -> Response {
    json(
        StatusCode::BAD_REQUEST,
        detail(&format!(
            "Invalid datetime: '{value}'. Please check the date parameter have this value."
        )),
    )
}

fn query_datetime(
    query: &str,
    name: &str,
    required: bool,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, Response> {
    let Some(value) = query_value(query, name) else {
        if required {
            return Err(json(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!(
                    r#"{{"detail":[{{"type":"missing","loc":["query","{name}"],"msg":"Field required","input":null}}]}}"#
                ),
            ));
        }
        return Ok(None);
    };
    match parse_datetime(&value) {
        Some(datetime) => Ok(Some(datetime)),
        None => Err(invalid_datetime(&value)),
    }
}

/// `GET /ui/dashboard/historical_metrics_data` (`core_api/routes/ui/dashboard.py:80-131`).
pub async fn dashboard_historical_metrics(original: Original, req: Request) -> Response {
    if !simple_auth::multi_team_enabled() {
        return original::proxy(State(original), req).await;
    }
    let claims = match crate::auth::claims(crate::auth::token(&req)).await {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let permissions = match Permissions::for_claims(&claims).await {
        Ok(permissions) => permissions,
        Err(err) => return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err)),
    };
    if !authorize_dag(&permissions, "GET", None, Entity::TaskInstance)
        || !authorize_dag(&permissions, "GET", None, Entity::Run)
    {
        return forbidden();
    }
    let query = req.uri().query().unwrap_or_default().to_string();
    let start = match query_datetime(&query, "start_date", true) {
        Ok(Some(start)) => start,
        Ok(None) => return invalid_datetime(""),
        Err(response) => return response,
    };
    let end = match query_datetime(&query, "end_date", false) {
        Ok(end) => end,
        Err(response) => return response,
    };
    let readable = permissions.readable_dags();
    match airflow_api_core::ui::dashboard::historical_metrics(start, end, readable.as_ref()).await {
        Ok(body) => json(
            StatusCode::OK,
            historical_metrics_body(
                &body.dag_run_states,
                &body.task_instance_states,
                body.dag_run_counts_are_lower_bounds,
                body.task_instance_counts_are_lower_bounds,
            ),
        ),
        Err(err) => api_error(err),
    }
}

/// `HistoricalMetricDataResponse` serializes its fixed state models in declaration order, not the
/// BTreeMap's alphabetical order, and drops unknown states; keys must stay byte-identical to 3.4.0.
fn historical_metrics_body(
    dag_run_states: &std::collections::BTreeMap<String, i64>,
    task_instance_states: &std::collections::BTreeMap<String, i64>,
    dag_run_lower: bool,
    task_instance_lower: bool,
) -> String {
    const DAG_RUN_STATES: [&str; 4] = ["queued", "running", "success", "failed"];
    const TASK_INSTANCE_STATES: [&str; 14] = [
        "no_status",
        "removed",
        "scheduled",
        "queued",
        "running",
        "success",
        "restarting",
        "failed",
        "up_for_retry",
        "up_for_reschedule",
        "upstream_failed",
        "skipped",
        "deferred",
        "awaiting_input",
    ];
    let mut dag_run = serde_json::Map::new();
    for state in DAG_RUN_STATES {
        dag_run.insert(
            state.to_string(),
            serde_json::json!(dag_run_states.get(state).copied().unwrap_or(0)),
        );
    }
    let mut task_instances = serde_json::Map::new();
    for state in TASK_INSTANCE_STATES {
        task_instances.insert(
            state.to_string(),
            serde_json::json!(task_instance_states.get(state).copied().unwrap_or(0)),
        );
    }
    let mut response = serde_json::Map::new();
    response.insert(
        "dag_run_states".to_string(),
        serde_json::Value::Object(dag_run),
    );
    response.insert(
        "task_instance_states".to_string(),
        serde_json::Value::Object(task_instances),
    );
    response.insert(
        "dag_run_counts_are_lower_bounds".to_string(),
        serde_json::json!(dag_run_lower),
    );
    response.insert(
        "task_instance_counts_are_lower_bounds".to_string(),
        serde_json::json!(task_instance_lower),
    );
    serde_json::Value::Object(response).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn historical_metrics_keeps_the_datamodel_key_order() {
        let mut dag_runs = BTreeMap::new();
        dag_runs.insert("success".to_string(), 2);
        let mut task_instances = BTreeMap::new();
        task_instances.insert("no_status".to_string(), 1);
        let body = historical_metrics_body(&dag_runs, &task_instances, false, true);
        assert!(body.starts_with(
            r#"{"dag_run_states":{"queued":0,"running":0,"success":2,"failed":0},"task_instance_states":{"no_status":1,"removed":0"#
        ));
        assert!(body.ends_with(
            r#""skipped":0,"deferred":0,"awaiting_input":0},"dag_run_counts_are_lower_bounds":false,"task_instance_counts_are_lower_bounds":true}"#
        ));
    }

    #[test]
    fn query_value_uses_the_last_duplicate_like_starlette() {
        assert_eq!(
            query_value("start_date=2026-01-15&start_date=bad", "start_date").as_deref(),
            Some("bad")
        );
    }

    #[test]
    fn historical_metrics_parses_the_reference_datetime_forms() {
        for value in [
            "2026-01-15",
            "2026-01-15T05:00",
            "2026-01-15 05:00",
            "2026-01-15T05:00:00Z",
        ] {
            assert!(parse_datetime(value).is_some(), "{value}");
        }
        assert_eq!(
            parse_datetime("2026-01-15"),
            parse_datetime("2026-01-15T00:00:00Z")
        );
        assert!(parse_datetime("bad").is_none());
    }
}
