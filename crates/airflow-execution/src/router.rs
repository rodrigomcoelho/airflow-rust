//! HTTP routes for the Execution API: the endpoints the Python worker calls while it runs a task.

use crate::{
    ExecutionError, HitlCreateBody, PutBody, Refresh, RunPayload, SkipDownstreamPayload, TiFilters,
    TriggerPayload, breadcrumbs as read_breadcrumbs, clear_state_store,
    connection as read_connection, dag as read_dag, dag_run as read_dag_run,
    dag_run_state as read_dag_run_state, dag_runs_count, delete_state,
    delete_variable as remove_variable, delete_xcom as remove_xcom_value, get_state,
    get_variable as read_variable, get_xcom as read_xcom, get_xcom_slice as read_xcom_slice,
    heartbeat as update_heartbeat, inactive_assets as read_inactive_assets, previous_dag_run,
    previous_successful_dagrun as read_previous_successful_dagrun, previous_ti as read_previous_ti,
    rendered_map_index as set_rendered_map_index, reschedule_start_date, rtif as put_rtif,
    run_task_instance, set_dag_run_note, set_state, set_variable as write_variable,
    set_xcom as write_xcom, skip_downstream as skip_downstream_tasks,
    ti_count as count_task_instances, ti_states as read_task_states, trigger as trigger_dag_run,
    update_state, variable_keys as read_variable_keys,
};
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Extension, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, put};

/// `bundle.versions[0].value` in Airflow 3.4.1 (`execution_api/versions/__init__.py:73-121`).
pub(crate) const HEAD_VERSION: &str = "2026-12-01";
const OLDEST_VERSION: &str = "2025-04-11";
const API_VERSION_HEADER: &str = "airflow-api-version";
/// `VersionBundle` slots in 3.4.1, oldest first so a date waterfall picks the closest `<=`.
const SUPPORTED_VERSIONS: [&str; 11] = [
    "2025-04-11",
    "2025-04-28",
    "2025-05-20",
    "2025-08-10",
    "2025-09-23",
    "2025-10-27",
    "2025-11-05",
    "2026-04-06",
    "2026-06-30",
    "2026-10-30",
    "2026-12-01",
];

/// The negotiated Execution API version inserted into request extensions.
#[derive(Clone, Copy)]
pub(crate) struct ApiVersion(pub(crate) &'static str);

#[derive(Debug, PartialEq, Eq)]
enum ApiVersionResolution {
    Negotiated(&'static str),
    OlderThanOldest { header: String },
    Invalid { header: String, body: String },
}

pub(crate) struct App {
    pub(crate) pool: &'static sqlx::PgPool,
    pub(crate) refresh: Option<Refresh>,
}

fn config_value(section: &str, key: &str) -> Option<String> {
    airflow_config::get(section, key).filter(|value| !value.is_empty())
}

pub fn refresh_from_config() -> Option<Refresh> {
    airflow_config::secret("api_auth", "jwt_secret").map(|secret| Refresh {
        secret,
        issuer: config_value("api_auth", "jwt_issuer"),
        audience: config_value("execution_api", "jwt_audience")
            .unwrap_or_else(|| "urn:airflow.apache.org:task".to_string()),
        ttl_secs: config_value("execution_api", "jwt_expiration_time")
            .and_then(|value| value.trim().parse().ok())
            .unwrap_or(600),
    })
}

/// Builds the Execution API router.
///
/// The caller supplies the shared database pool and token-refresh configuration. The router has
/// no custom fallback; the front door merges it with its own fallback.
pub fn router(pool: &'static sqlx::PgPool, refresh: Option<Refresh>) -> Router {
    let app = std::sync::Arc::new(App { pool, refresh });
    Router::new()
        .route("/execution/health", get(health))
        .route("/execution/health/ping", get(ping))
        .route("/execution/task-instances/{id}/run", patch(run))
        .route("/execution/task-instances/{id}/state", patch(state))
        .route("/execution/task-instances/{id}/heartbeat", put(heartbeat))
        .route("/execution/task-instances/{id}/rtif", put(rtif))
        .route(
            "/execution/store/ti/{id}/{*key}",
            get(get_task_state)
                .put(put_task_state)
                .delete(delete_task_state_key),
        )
        .route("/execution/store/ti/{id}", delete(delete_task_state_all))
        .route(
            "/execution/hitlDetails/{id}",
            get(get_hitl).post(create_hitl).patch(respond_hitl),
        )
        .route(
            "/execution/asset-events/by-asset",
            get(asset_events_by_asset),
        )
        .route(
            "/execution/asset-events/by-asset-alias",
            get(asset_events_by_alias),
        )
        .route("/execution/assets/by-name", get(asset_by_name))
        .route("/execution/assets/by-uri", get(asset_by_uri))
        .route("/execution/assets/by-alias", get(asset_by_alias))
        .route(
            "/execution/store/asset/by-name/value",
            get(get_asset_by_name)
                .put(put_asset_by_name)
                .delete(delete_asset_key_by_name),
        )
        .route(
            "/execution/store/asset/by-name/clear",
            delete(clear_asset_by_name),
        )
        .route(
            "/execution/store/asset/by-uri/value",
            get(get_asset_by_uri)
                .put(put_asset_by_uri)
                .delete(delete_asset_key_by_uri),
        )
        .route(
            "/execution/store/asset/by-uri/clear",
            delete(clear_asset_by_uri),
        )
        .route(
            "/execution/task-instances/{id}/skip-downstream",
            patch(skip_downstream),
        )
        .route(
            "/execution/task-instances/{id}/rendered-map-index",
            patch(rendered_map_index),
        )
        .route(
            "/execution/task-instances/{id}/previous-successful-dagrun",
            get(previous_successful_dagrun),
        )
        .route(
            "/execution/task-instances/{id}/validate-inlets-and-outlets",
            get(validate_inlets_and_outlets),
        )
        .route("/execution/task-instances/count", get(get_ti_count))
        .route("/execution/task-instances/states", get(get_ti_states))
        .route(
            "/execution/task-instances/breadcrumbs",
            get(get_ti_breadcrumbs),
        )
        .route(
            "/execution/task-instances/previous/{dag_id}/{task_id}",
            get(get_previous_ti),
        )
        .route(
            "/execution/task-instances/{id}/dag-run-note",
            patch(set_dag_run_note_route),
        )
        .route("/execution/dags/{dag_id}", get(get_dag))
        .route(
            "/execution/task-reschedules/{id}/start_date",
            get(get_reschedule_start_date),
        )
        .route("/execution/dag-runs/count", get(get_dag_runs_count))
        .route("/execution/dag-runs/previous", get(get_previous_dag_run))
        .route(
            "/execution/dag-runs/{dag_id}/{run_id}",
            get(get_dag_run).post(trigger_run),
        )
        .route(
            "/execution/dag-runs/{dag_id}/{run_id}/state",
            get(get_dag_run_state),
        )
        .route(
            "/execution/xcoms/{dag_id}/{run_id}/{task_id}/{*key}",
            get(get_xcom)
                .head(head_xcom)
                .post(set_xcom)
                .delete(remove_xcom),
        )
        .route("/execution/variables/keys", get(get_variable_keys))
        .route(
            "/execution/variables/{*key}",
            get(get_variable).put(put_variable).delete(delete_variable),
        )
        .route("/execution/connections/{*id}", get(get_connection))
        .layer(middleware::from_fn_with_state(
            app.clone(),
            crate::token_refresh::reissue,
        ))
        .layer(middleware::from_fn(api_version_middleware))
        // XCom payloads can be large (the Task SDK accepts up to the 4-byte frame limit).
        .layer(DefaultBodyLimit::disable())
        .with_state(app)
}

/// `VersionPickingMiddleware` (`cadwyn/middleware.py` + `execution_api/versions/__init__.py`):
/// validate `Airflow-API-Version` as a strict ISO date, waterfall to a supported version, and echo
/// the picked version. Missing header -> head; valid dates below the oldest -> 404 Not Found.
fn resolve_api_version(headers: &HeaderMap) -> ApiVersionResolution {
    let Some(value) = headers.get("Airflow-API-Version") else {
        return ApiVersionResolution::Negotiated(HEAD_VERSION);
    };
    let raw = value.to_str().unwrap_or_default();
    if parse_iso_date(raw).is_none() {
        return ApiVersionResolution::Invalid {
            header: closest_version_header(raw),
            body: invalid_date_body(raw).to_string(),
        };
    }
    if raw < OLDEST_VERSION {
        return ApiVersionResolution::OlderThanOldest {
            header: raw.to_string(),
        };
    }
    let negotiated = SUPPORTED_VERSIONS
        .iter()
        .rev()
        .find(|version| **version <= raw)
        .copied()
        .unwrap_or(HEAD_VERSION);
    ApiVersionResolution::Negotiated(negotiated)
}

fn parse_iso_date(value: &str) -> Option<chrono::NaiveDate> {
    let bytes = value.as_bytes();
    if bytes.len() != 10
        || !bytes[..4].iter().all(u8::is_ascii_digit)
        || bytes[4] != b'-'
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || bytes[7] != b'-'
        || !bytes[8..].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()
}

/// Earliest supported version at or below an unparseable header, as Cadwyn's date waterfall
/// selects before the route's header validation runs. Anything below the oldest echoes the raw
/// header (Cadwyn serves no routes, so its response header is not a supported version).
fn closest_version_header(raw: &str) -> String {
    let index = SUPPORTED_VERSIONS.partition_point(|version| *version < raw);
    if index == 0 {
        raw.to_string()
    } else {
        SUPPORTED_VERSIONS[index - 1].to_string()
    }
}

fn invalid_date_body(input: &str) -> serde_json::Value {
    let (kind, error) = date_error(input);
    let msg = format!("Input should be a valid date or datetime, {error}");
    serde_json::json!({
        "detail": [{
            "type": kind,
            "loc": ["header", "Airflow-API-Version"],
            "msg": msg,
            "input": input,
            "ctx": {"error": error},
        }]
    })
}

/// Pydantic `date` validation error wording (`TypeAdapter(date)` on 3.4.1) for the common invalid
/// forms, so the 422 body matches the reference.
fn date_error(input: &str) -> (&'static str, &'static str) {
    let bytes = input.as_bytes();
    if bytes.len() < 10 {
        return ("date_from_datetime_parsing", "input is too short");
    }
    if !bytes[..4].iter().all(u8::is_ascii_digit) {
        return ("date_from_datetime_parsing", "invalid character in year");
    }
    if bytes[4] != b'-' || bytes[7] != b'-' {
        return (
            "date_from_datetime_parsing",
            "invalid date separator, expected `-`",
        );
    }
    if !bytes[5..7].iter().all(u8::is_ascii_digit) || !bytes[8..10].iter().all(u8::is_ascii_digit) {
        return ("date_from_datetime_parsing", "input is too short");
    }
    let number = |part: &[u8]| -> u32 {
        part.iter()
            .fold(0, |acc, digit| acc * 10 + u32::from(digit - b'0'))
    };
    let month = number(&bytes[5..7]);
    let day = number(&bytes[8..10]);
    if !(1..=12).contains(&month) {
        return (
            "date_from_datetime_parsing",
            "month value is outside expected range of 1-12",
        );
    }
    let year = number(&bytes[..4]) as i32;
    if chrono::NaiveDate::from_ymd_opt(year, month, day).is_none() {
        return (
            "date_from_datetime_parsing",
            "day value is outside expected range",
        );
    }
    if !matches!(bytes.get(10), Some(b'T' | b't' | b'_' | b' ')) {
        return (
            "date_from_datetime_parsing",
            "invalid datetime separator, expected `T`, `t`, `_` or space",
        );
    }
    ("date_from_datetime_parsing", "input is too short")
}

fn set_api_version_header(response: &mut Response, version: &str) {
    if let Ok(value) = HeaderValue::from_str(version) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(API_VERSION_HEADER), value);
    }
}

async fn api_version_middleware(mut request: Request, next: Next) -> Response {
    match resolve_api_version(request.headers()) {
        ApiVersionResolution::Negotiated(version) => {
            request.extensions_mut().insert(ApiVersion(version));
            let mut response = next.run(request).await;
            set_api_version_header(&mut response, version);
            response
        }
        ApiVersionResolution::OlderThanOldest { header } => {
            let mut response = (
                StatusCode::NOT_FOUND,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"Not Found"}"#,
            )
                .into_response();
            set_api_version_header(&mut response, &header);
            response
        }
        ApiVersionResolution::Invalid { header, body } => {
            let mut response = (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                body,
            )
                .into_response();
            set_api_version_header(&mut response, &header);
            response
        }
    }
}

async fn health() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"status":"healthy"}"#,
    )
        .into_response()
}

/// `GET /execution/health/ping` (`routes/health.py:29-43`). The reference pings its registered
/// services; with a symmetric key `JWTValidator.status` reports healthy without I/O.
async fn ping() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"ok":["JWTValidator"],"failing":{}}"#,
    )
        .into_response()
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"detail":"Not authenticated"}"#,
    )
        .into_response()
}

async fn run(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    Extension(api_version): Extension<ApiVersion>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::to_string);
    let Some(token) = token else {
        return unauthorized();
    };
    let claims = match airflow_auth::verify_execution(&token) {
        Ok(claims) => claims,
        Err(err) => {
            eprintln!("airflow-execution: rejected token: {}", err.message());
            return unauthorized();
        }
    };
    if claims.sub.as_deref() != Some(id.as_str()) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"detail":"Token subject does not match task instance ID"}"#,
        )
            .into_response();
    }
    let scope = claims.scope.as_deref().unwrap_or("execution");
    let payload: RunPayload = match serde_json::from_slice(&body) {
        Ok(payload) => payload,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    match run_task_instance(
        app.pool,
        &id,
        scope,
        &payload,
        app.refresh.as_ref(),
        api_version.0,
    )
    .await
    {
        Ok(context) => {
            let mut response = (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                context.body,
            )
                .into_response();
            if let Some(token) = context.refresh
                && let Ok(value) = token.parse()
            {
                response.headers_mut().insert("Refreshed-API-Token", value);
            }
            response
        }
        Err(err) => execution_error(err),
    }
}

async fn state(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    Extension(api_version): Extension<ApiVersion>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let claims = match authenticate(&headers, Some(&id)) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let payload: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(payload) => payload,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    let scope = claims.scope.as_deref().unwrap_or("execution");
    match update_state(app.pool, &id, scope, &payload, api_version.0).await {
        Ok(outcome) => {
            let status = if outcome.duplicate {
                StatusCode::OK
            } else {
                StatusCode::NO_CONTENT
            };
            status.into_response()
        }
        Err(err) => execution_error(err),
    }
}

fn bearer(headers: &HeaderMap) -> Option<String> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::to_string)
}

fn authenticate(headers: &HeaderMap, id: Option<&str>) -> Result<airflow_auth::Claims, Response> {
    let Some(token) = bearer(headers) else {
        return Err(unauthorized());
    };
    let claims = match airflow_auth::verify_execution(&token) {
        Ok(claims) => claims,
        Err(err) => {
            eprintln!("airflow-execution: rejected token: {}", err.message());
            return Err(unauthorized());
        }
    };
    // `TIToken.id` is the required `sub` (`datamodels/token.py:44-51`): a signed token that names
    // no task identity cannot act as one.
    if subject(&claims).is_err() {
        return Err(unauthorized());
    }
    if let Some(id) = id
        && claims.sub.as_deref() != Some(id)
    {
        return Err((
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"detail":"Token subject does not match task instance ID"}"#,
        )
            .into_response());
    }
    if let Some(response) = execution_only(&claims) {
        return Err(response);
    }
    Ok(claims)
}

/// The token's task-instance id: every Execution API token must carry one.
fn subject(claims: &airflow_auth::Claims) -> Result<&str, Response> {
    claims.sub.as_deref().ok_or_else(unauthorized)
}

/// `get_team_name_dep` (`execution_api/security.py:363-374`): the team of the token's task or
/// callback, resolved only in multi-team.
async fn caller_team(app: &App, claims: &airflow_auth::Claims) -> Result<Option<String>, Response> {
    let Some(subject) = claims.sub.as_deref() else {
        return Ok(None);
    };
    crate::team::team_name(app.pool, subject)
        .await
        .map_err(|err| execution_error(ExecutionError::Database(err)))
}

/// `require_auth` token-type gate (`execution_api/security.py:214-237`): every endpoint except
/// `/run` accepts `execution` tokens only, and a missing `scope` means `execution`.
fn execution_only(claims: &airflow_auth::Claims) -> Option<Response> {
    let scope = claims.scope.as_deref().unwrap_or("execution");
    if scope == "execution" {
        return None;
    }
    Some(
        (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "application/json")],
            format!(
                r#"{{"detail":"Token type '{scope}' not allowed for this endpoint. Allowed types: execution"}}"#
            ),
        )
            .into_response(),
    )
}

#[derive(serde::Deserialize)]
struct HeartbeatPayload {
    hostname: String,
    pid: i32,
}

async fn heartbeat(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    let payload: HeartbeatPayload = match serde_json::from_slice(&body) {
        Ok(payload) => payload,
        Err(err) => return (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response(),
    };
    match update_heartbeat(app.pool, &id, &payload.hostname, payload.pid).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn rtif(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    let fields: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(fields) => fields,
        Err(err) => return (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response(),
    };
    match put_rtif(app.pool, &id, &fields).await {
        Ok(()) => StatusCode::CREATED.into_response(),
        Err(err) => execution_error(err),
    }
}

/// `skip_downstream_tasks` (`client.py:371`, `routes/task_instances.py:1082`): 204.
async fn skip_downstream(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    // `TISkippedDownstreamTasksStatePayload` is the whole body with `extra="forbid"`.
    let payload: SkipDownstreamPayload = match serde_json::from_slice(&body) {
        Ok(payload) => payload,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    match skip_downstream_tasks(app.pool, &id, &payload).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

/// `set_rendered_map_index` (`client.py:393`, `routes/task_instances.py:1402`): 204.
async fn rendered_map_index(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    match set_rendered_map_index(app.pool, &id, &value).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

/// `get_previous_successful_dagrun` (`client.py:402`, `routes/task_instances.py:1440`).
async fn previous_successful_dagrun(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    match read_previous_successful_dagrun(app.pool, &id).await {
        Ok(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

/// `get_detail` (`client.py:1026`, `routes/dag_runs.py:67`).
async fn get_dag_run(
    State(app): State<std::sync::Arc<App>>,
    Path((dag_id, run_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    match read_dag_run(app.pool, &dag_id, &run_id).await {
        Ok(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

/// `get_state` (`client.py:1031`, `routes/dag_runs.py:213`).
async fn get_dag_run_state(
    State(app): State<std::sync::Arc<App>>,
    Path((dag_id, run_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    match read_dag_run_state(app.pool, &dag_id, &run_id).await {
        Ok(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

#[derive(serde::Deserialize)]
struct XcomQuery {
    #[serde(default = "default_map_index")]
    map_index: i32,
    #[serde(default)]
    include_prior_dates: bool,
    #[serde(default)]
    dag_result: bool,
    mapped_length: Option<i32>,
    start: Option<i64>,
    stop: Option<i64>,
    step: Option<i64>,
    offset: Option<i64>,
    #[serde(default)]
    previous_iteration: bool,
}

/// `HEAD` takes `map_index` as optional: sending it at all is a 400.
#[derive(serde::Deserialize)]
struct XcomHeadQuery {
    map_index: Option<i32>,
    #[serde(default)]
    previous_iteration: bool,
}

fn default_map_index() -> i32 {
    -1
}

/// A path parameter FastAPI typed as `int` but the caller sent something else.
fn path_int_error(name: &str, input: &str) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::json!({"detail": [{
            "type": "int_parsing",
            "loc": ["path", name],
            "msg": "Input should be a valid integer, unable to parse string as an integer",
            "input": input,
        }]})
        .to_string(),
    )
        .into_response()
}

/// `has_xcom_access` (`routes/xcoms.py:74-139`), the dependency every XCom route runs before its
/// own validation: the requester task and the target Dag, scoped by team in multi-team mode.
async fn xcom_access(app: &App, sub: &str, dag_id: &str, write: bool) -> Result<(), Response> {
    let id = uuid::Uuid::parse_str(sub).unwrap_or(uuid::Uuid::nil());
    crate::team::check_xcom_access(app.pool, id, dag_id, write)
        .await
        .map_err(execution_error)
}

async fn get_xcom(
    State(app): State<std::sync::Arc<App>>,
    Path((dag_id, run_id, task_id, key)): Path<(String, String, String, String)>,
    Extension(api_version): Extension<ApiVersion>,
    Query(query): Query<XcomQuery>,
    headers: HeaderMap,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let Some(sub) = claims.sub.as_deref() else {
        return unauthorized();
    };
    if let Err(response) = xcom_access(&app, sub, &dag_id, false).await {
        return response;
    }
    // `IdentifyArchivedTaskStateUpdates` starts at the 2026-10-30 API version.
    let identify_archived = api_version.0 >= "2026-10-30";
    // `{key:path}` swallows the static `/slice` and `/item/{offset}` suffixes, so the handler
    // dispatches on them, in the reference's route order.
    if let Some((key, offset)) = key.rsplit_once("/item/") {
        let Ok(offset) = offset.parse::<i64>() else {
            return path_int_error("offset", offset);
        };
        return match crate::get_xcom_item(
            app.pool,
            &dag_id,
            &run_id,
            &task_id,
            key,
            offset,
            query.previous_iteration,
        )
        .await
        {
            Ok(value) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                value.to_string(),
            )
                .into_response(),
            Err(err) => execution_error(err),
        };
    }
    if let Some(key) = key.strip_suffix("/slice") {
        return match read_xcom_slice(
            app.pool,
            &dag_id,
            &run_id,
            &task_id,
            key,
            query.start,
            query.stop,
            query.step,
            query.include_prior_dates,
            query.previous_iteration,
        )
        .await
        {
            Ok(values) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                values.to_string(),
            )
                .into_response(),
            Err(err) => execution_error(err),
        };
    }
    match read_xcom(
        app.pool,
        sub,
        &dag_id,
        &run_id,
        &task_id,
        &key,
        query.map_index,
        query.include_prior_dates,
        query.offset,
        query.previous_iteration,
        identify_archived,
    )
    .await
    {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

/// `HEAD .../{key}`: the count of matching XComs in `Content-Range: map_indexes N`
/// (`routes/xcoms.py:487-530`).
async fn head_xcom(
    State(app): State<std::sync::Arc<App>>,
    Path((dag_id, run_id, task_id, key)): Path<(String, String, String, String)>,
    Query(query): Query<XcomHeadQuery>,
    headers: HeaderMap,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let Some(sub) = claims.sub.as_deref() else {
        return unauthorized();
    };
    if let Err(response) = xcom_access(&app, sub, &dag_id, false).await {
        return response;
    }
    match crate::head_xcom(
        app.pool,
        &dag_id,
        &run_id,
        &task_id,
        &key,
        query.map_index,
        query.previous_iteration,
    )
    .await
    {
        Ok(count) => {
            let mut response = (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                "",
            )
                .into_response();
            if let Ok(value) = axum::http::HeaderValue::from_str(&format!("map_indexes {count}")) {
                response.headers_mut().insert(header::CONTENT_RANGE, value);
            }
            response
        }
        Err(err) => execution_error(err),
    }
}

async fn set_xcom(
    State(app): State<std::sync::Arc<App>>,
    Path((dag_id, run_id, task_id, key)): Path<(String, String, String, String)>,
    Query(query): Query<XcomQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let Some(sub) = claims.sub.as_deref() else {
        return unauthorized();
    };
    // The reference's router dependency runs before the body is validated.
    if let Err(response) = xcom_access(&app, sub, &dag_id, true).await {
        return response;
    }
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(err) => return (StatusCode::UNPROCESSABLE_ENTITY, err.to_string()).into_response(),
    };
    // FastAPI validates `mapped_length: int | None = Query(ge=0)` before the route runs.
    if let Some(length) = query.mapped_length
        && length < 0
    {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::json!({"detail": [{
                "type": "greater_than_equal",
                "loc": ["query", "mapped_length"],
                "msg": "Input should be greater than or equal to 0",
                "input": length,
                "ctx": {"ge": 0},
            }]})
            .to_string(),
        )
            .into_response();
    }
    match write_xcom(
        app.pool,
        sub,
        &dag_id,
        &run_id,
        &task_id,
        &key,
        &value,
        query.map_index,
        query.dag_result,
        query.mapped_length,
    )
    .await
    {
        Ok(()) => (
            StatusCode::CREATED,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"message":"XCom successfully set"}"#,
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

fn execution_error(err: ExecutionError) -> Response {
    (
        StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        [(header::CONTENT_TYPE, "application/json")],
        err.body(),
    )
        .into_response()
}

#[derive(serde::Deserialize)]
struct VariableKeysQuery {
    prefix: Option<String>,
    limit: Option<i64>,
    offset: Option<i64>,
}

/// `get_variable_keys` (`routes/variables.py:74-116`): `limit` is 1..=10_000, `offset` >= 0.
async fn get_variable_keys(
    State(app): State<std::sync::Arc<App>>,
    Query(query): Query<VariableKeysQuery>,
    headers: HeaderMap,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let team = match caller_team(&app, &claims).await {
        Ok(team) => team,
        Err(response) => return response,
    };
    let limit = query.limit.unwrap_or(1000);
    let offset = query.offset.unwrap_or(0);
    if !(1..=10_000).contains(&limit) || offset < 0 {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"detail":"limit must be between 1 and 10000 and offset must be non-negative"}"#,
        )
            .into_response();
    }
    match read_variable_keys(
        app.pool,
        team.as_deref(),
        query.prefix.as_deref(),
        limit,
        offset,
    )
    .await
    {
        Ok(keys) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            match serde_json::to_string(&keys) {
                Ok(body) => body,
                Err(err) => return execution_error(ExecutionError::Internal(err.to_string())),
            },
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_variable(
    State(app): State<std::sync::Arc<App>>,
    Path(key): Path<String>,
    headers: HeaderMap,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let team = match caller_team(&app, &claims).await {
        Ok(team) => team,
        Err(response) => return response,
    };
    match read_variable(app.pool, team.as_deref(), &key).await {
        Ok(variable) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::to_string(&variable).unwrap_or_default(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

/// `VariablePostBody` (`datamodels/variable.py:36-40`), `extra="forbid"`.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct VariableBody {
    /// `VariablePostBody.value` has alias `val`, and `populate_by_name` accepts both
    /// (`datamodels/variable.py:36-40`, `core_api/base.py:37-49`).
    #[serde(default, alias = "value")]
    val: Option<String>,
    #[serde(default)]
    description: Option<String>,
}

async fn put_variable(
    State(app): State<std::sync::Arc<App>>,
    Path(key): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let team = match caller_team(&app, &claims).await {
        Ok(team) => team,
        Err(response) => return response,
    };
    let body: VariableBody = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    match write_variable(
        app.pool,
        team.as_deref(),
        &key,
        body.val.as_deref(),
        body.description.as_deref(),
    )
    .await
    {
        Ok(()) => (
            StatusCode::CREATED,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"message":"Variable successfully set"}"#,
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn delete_variable(
    State(app): State<std::sync::Arc<App>>,
    Path(key): Path<String>,
    headers: HeaderMap,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let team = match caller_team(&app, &claims).await {
        Ok(team) => team,
        Err(response) => return response,
    };
    match remove_variable(app.pool, team.as_deref(), &key).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn create_hitl(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    let raw: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(raw) => raw,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    let body = match HitlCreateBody::parse(&raw) {
        Ok(body) => body,
        Err(err) => return execution_error(err),
    };
    match crate::human::create(app.pool, &id, &body).await {
        Ok(value) => (
            StatusCode::CREATED,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_hitl(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    match crate::human::get(app.pool, &id).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct HitlResponseBody {
    /// Required by the reference payload; the route addresses the detail by path.
    #[expect(dead_code)]
    ti_id: String,
    chosen_options: Vec<String>,
    #[serde(default)]
    params_input: Option<serde_json::Value>,
}

async fn respond_hitl(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    let body: HitlResponseBody = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    let params = body.params_input.unwrap_or_else(|| serde_json::json!({}));
    match crate::human::respond(app.pool, &id, &body.chosen_options, &params).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_reschedule_start_date(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    match reschedule_start_date(app.pool, &id).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.unwrap_or(serde_json::Value::Null).to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_dag_runs_count(
    State(app): State<std::sync::Arc<App>>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    let mut dag_id = None;
    let mut logical_dates = Vec::new();
    let mut run_ids = Vec::new();
    let mut states = Vec::new();
    for (key, value) in form_urlencoded::parse(raw.as_deref().unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "dag_id" => dag_id = Some(value.into_owned()),
            "logical_dates" => match value.parse() {
                Ok(date) => logical_dates.push(date),
                Err(_) => {
                    return (StatusCode::UNPROCESSABLE_ENTITY, "invalid logical_dates")
                        .into_response();
                }
            },
            "run_ids" => run_ids.push(value.into_owned()),
            "states" => states.push(value.into_owned()),
            _ => {}
        }
    }
    let Some(dag_id) = dag_id else {
        return (StatusCode::UNPROCESSABLE_ENTITY, "dag_id is required").into_response();
    };
    match dag_runs_count(app.pool, &dag_id, &logical_dates, &run_ids, &states).await {
        Ok(count) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            count.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

#[derive(serde::Deserialize)]
struct PreviousDagRunQuery {
    dag_id: String,
    logical_date: chrono::DateTime<chrono::Utc>,
    state: Option<String>,
}

async fn get_previous_dag_run(
    State(app): State<std::sync::Arc<App>>,
    Query(query): Query<PreviousDagRunQuery>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    match previous_dag_run(
        app.pool,
        &query.dag_id,
        query.logical_date,
        query.state.as_deref(),
    )
    .await
    {
        Ok(Some(dag_run)) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            dag_run.to_string(),
        )
            .into_response(),
        Ok(None) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            "null",
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

fn invalid_query(field: &str) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        [(header::CONTENT_TYPE, "text/plain")],
        format!("invalid {field}"),
    )
        .into_response()
}

/// The repeated-key query of `count`/`states` (`task_instances.py:1546-1560`).
fn parse_ti_query(raw: Option<&str>) -> Result<(String, TiFilters, Option<Vec<String>>), Response> {
    let mut dag_id = None;
    let mut filters = TiFilters::default();
    let mut states: Option<Vec<String>> = None;
    for (key, value) in form_urlencoded::parse(raw.unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "dag_id" => dag_id = Some(value.into_owned()),
            "map_index" => match value.parse() {
                Ok(value) => filters.map_index = Some(value),
                Err(_) => return Err(invalid_query("map_index")),
            },
            "task_ids" => filters
                .task_ids
                .get_or_insert_with(Vec::new)
                .push(value.into_owned()),
            "task_group_id" => filters.task_group_id = Some(value.into_owned()),
            "logical_dates" => match value.parse() {
                Ok(value) => filters
                    .logical_dates
                    .get_or_insert_with(Vec::new)
                    .push(value),
                Err(_) => return Err(invalid_query("logical_dates")),
            },
            "run_ids" => filters
                .run_ids
                .get_or_insert_with(Vec::new)
                .push(value.into_owned()),
            "states" => states.get_or_insert_with(Vec::new).push(value.into_owned()),
            _ => {}
        }
    }
    let Some(dag_id) = dag_id else {
        return Err(invalid_query("dag_id"));
    };
    Ok((dag_id, filters, states))
}

async fn validate_inlets_and_outlets(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    match read_inactive_assets(app.pool, &id).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_ti_count(
    State(app): State<std::sync::Arc<App>>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    let (dag_id, filters, states) = match parse_ti_query(raw.as_deref()) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    match count_task_instances(app.pool, &dag_id, &filters, states.as_deref()).await {
        Ok(count) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            count.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_ti_states(
    State(app): State<std::sync::Arc<App>>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    let (dag_id, filters, _) = match parse_ti_query(raw.as_deref()) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    match read_task_states(app.pool, &dag_id, &filters).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_ti_breadcrumbs(
    State(app): State<std::sync::Arc<App>>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    let mut dag_id = None;
    let mut run_id = None;
    for (key, value) in form_urlencoded::parse(raw.as_deref().unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "dag_id" => dag_id = Some(value.into_owned()),
            "run_id" => run_id = Some(value.into_owned()),
            _ => {}
        }
    }
    let (Some(dag_id), Some(run_id)) = (dag_id, run_id) else {
        return invalid_query("dag_id/run_id");
    };
    match read_breadcrumbs(app.pool, &dag_id, &run_id).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_previous_ti(
    State(app): State<std::sync::Arc<App>>,
    Path((dag_id, task_id)): Path<(String, String)>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let mut logical_date = None;
    let mut map_index = -1;
    let mut state = None;
    for (key, value) in form_urlencoded::parse(raw.as_deref().unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "logical_date" => match value.parse() {
                Ok(value) => logical_date = Some(value),
                Err(_) => return invalid_query("logical_date"),
            },
            "map_index" => match value.parse() {
                Ok(value) => map_index = value,
                Err(_) => return invalid_query("map_index"),
            },
            "state" => state = Some(value.into_owned()),
            _ => {}
        }
    }
    match read_previous_ti(
        app.pool,
        &dag_id,
        &task_id,
        logical_date,
        map_index,
        state.as_deref(),
        claims
            .sub
            .as_deref()
            .and_then(|sub| uuid::Uuid::parse_str(sub).ok()),
    )
    .await
    {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DagRunNoteBody {
    #[serde(default)]
    note: Option<String>,
}

async fn set_dag_run_note_route(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    let body: DagRunNoteBody = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    match set_dag_run_note(app.pool, &id, body.note.as_deref()).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

#[derive(serde::Deserialize)]
struct MapIndexQuery {
    map_index: Option<i32>,
}

async fn remove_xcom(
    State(app): State<std::sync::Arc<App>>,
    Path((dag_id, run_id, task_id, key)): Path<(String, String, String, String)>,
    Query(query): Query<MapIndexQuery>,
    headers: HeaderMap,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let Some(token_id) = claims.sub else {
        return unauthorized();
    };
    if let Err(response) = xcom_access(&app, &token_id, &dag_id, true).await {
        return response;
    }
    match remove_xcom_value(
        app.pool,
        &token_id,
        &dag_id,
        &run_id,
        &task_id,
        &key,
        query.map_index.unwrap_or(-1),
    )
    .await
    {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn trigger_run(
    State(app): State<std::sync::Arc<App>>,
    Path((dag_id, run_id)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let payload: TriggerPayload = match serde_json::from_slice(&body) {
        Ok(payload) => payload,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    match trigger_dag_run(app.pool, &dag_id, &run_id, &payload, claims.sub.as_deref()).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

fn parse_event_query(
    raw: Option<&str>,
) -> Result<(crate::events::Query, Option<String>, Option<String>), Response> {
    let mut query = crate::events::Query::default();
    let mut name = None;
    let mut uri = None;
    for (key, value) in form_urlencoded::parse(raw.unwrap_or_default().as_bytes()) {
        let text = value.into_owned();
        match key.as_ref() {
            "name" => name = Some(text),
            "uri" => uri = Some(text),
            "after" => match text.parse() {
                Ok(after) => query.after = Some(after),
                Err(_) => {
                    return Err((StatusCode::UNPROCESSABLE_ENTITY, "invalid after").into_response());
                }
            },
            "before" => match text.parse() {
                Ok(before) => query.before = Some(before),
                Err(_) => {
                    return Err(
                        (StatusCode::UNPROCESSABLE_ENTITY, "invalid before").into_response()
                    );
                }
            },
            "ascending" => query.ascending = text != "false",
            "limit" => query.limit = text.parse().ok(),
            "partition_key" => query.partition_key = Some(text),
            "partition_key_regexp_pattern" => query.partition_key_regexp = Some(text),
            "extra" => {
                let Some((key, value)) = text.split_once('=') else {
                    return Err((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        [(header::CONTENT_TYPE, "application/json")],
                        serde_json::json!({"reason": "Invalid parameter", "message": format!("Invalid extra parameter format: {text:?}. Expected 'key=value'.")}).to_string(),
                    )
                        .into_response());
                };
                query.extra.push((key.to_string(), value.to_string()));
            }
            _ => {}
        }
    }
    Ok((query, name, uri))
}

async fn asset_events_by_asset(
    State(app): State<std::sync::Arc<App>>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    let (query, name, uri) = match parse_event_query(raw.as_deref()) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    // Both query parameters are declared without a default, so FastAPI requires them even though
    // their type is nullable. An empty value reaches the "cannot both be None" 400.
    if name.is_none() || uri.is_none() {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            "name and uri are required",
        )
            .into_response();
    }
    let name = name.filter(|value| !value.is_empty());
    let uri = uri.filter(|value| !value.is_empty());
    match crate::events::by_asset(app.pool, name.as_deref(), uri.as_deref(), &query).await {
        Ok(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn asset_events_by_alias(
    State(app): State<std::sync::Arc<App>>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    let (query, name, _) = match parse_event_query(raw.as_deref()) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    let Some(name) = name else {
        return (StatusCode::UNPROCESSABLE_ENTITY, "name is required").into_response();
    };
    match crate::events::alias(app.pool, &name, &query).await {
        Ok(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

#[derive(serde::Deserialize)]
struct AssetQuery {
    name: Option<String>,
    uri: Option<String>,
    alias_name: Option<String>,
}

fn missing_parameter(name: &str) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        [(header::CONTENT_TYPE, "application/json")],
        format!(r#"{{"detail":"{name} is required"}}"#),
    )
        .into_response()
}

async fn asset_by_name(
    State(app): State<std::sync::Arc<App>>,
    Query(query): Query<AssetQuery>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    let Some(name) = query.name.filter(|name| !name.is_empty()) else {
        return missing_parameter("name");
    };
    match crate::lookup::by_name(app.pool, &name).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn asset_by_uri(
    State(app): State<std::sync::Arc<App>>,
    Query(query): Query<AssetQuery>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    let Some(uri) = query.uri.filter(|uri| !uri.is_empty()) else {
        return missing_parameter("uri");
    };
    match crate::lookup::by_uri(app.pool, &uri).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn asset_by_alias(
    State(app): State<std::sync::Arc<App>>,
    Query(query): Query<AssetQuery>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    let Some(name) = query.alias_name.filter(|name| !name.is_empty()) else {
        return missing_parameter("alias_name");
    };
    match crate::lookup::by_alias(app.pool, &name).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

#[derive(serde::Deserialize)]
struct AssetStoreQuery {
    name: Option<String>,
    uri: Option<String>,
    key: Option<String>,
}

fn asset_target(query: &AssetStoreQuery, by_uri: bool) -> Result<(String, String), Response> {
    let (column, value) = if by_uri {
        ("uri", query.uri.clone())
    } else {
        ("name", query.name.clone())
    };
    match value.filter(|value| !value.is_empty()) {
        Some(value) => Ok((column.to_string(), value)),
        None => Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            [(header::CONTENT_TYPE, "application/json")],
            format!(r#"{{"detail":"{column} is required"}}"#),
        )
            .into_response()),
    }
}

fn asset_key(query: &AssetStoreQuery) -> Result<String, Response> {
    match query.key.clone().filter(|key| !key.is_empty()) {
        Some(key) => Ok(key),
        None => Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"detail":"key is required"}"#.to_string(),
        )
            .into_response()),
    }
}

async fn get_asset(
    app: std::sync::Arc<App>,
    headers: &HeaderMap,
    query: &AssetStoreQuery,
    by_uri: bool,
) -> Response {
    if let Err(response) = authenticate(headers, None) {
        return response;
    }
    let (column, value) = match asset_target(query, by_uri) {
        Ok(target) => target,
        Err(response) => return response,
    };
    let key = match asset_key(query) {
        Ok(key) => key,
        Err(response) => return response,
    };
    match crate::assets::get(app.pool, &column, &value, &key).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn put_asset(
    app: std::sync::Arc<App>,
    headers: &HeaderMap,
    query: &AssetStoreQuery,
    by_uri: bool,
    body: Bytes,
) -> Response {
    let claims = match authenticate(headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let (column, value) = match asset_target(query, by_uri) {
        Ok(target) => target,
        Err(response) => return response,
    };
    let key = match asset_key(query) {
        Ok(key) => key,
        Err(response) => return response,
    };
    let body: crate::assets::PutBody = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    match crate::assets::set(
        app.pool,
        &column,
        &value,
        &key,
        &body,
        claims.sub.as_deref(),
    )
    .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn delete_asset_key(
    app: std::sync::Arc<App>,
    headers: &HeaderMap,
    query: &AssetStoreQuery,
    by_uri: bool,
) -> Response {
    if let Err(response) = authenticate(headers, None) {
        return response;
    }
    let (column, value) = match asset_target(query, by_uri) {
        Ok(target) => target,
        Err(response) => return response,
    };
    let key = match asset_key(query) {
        Ok(key) => key,
        Err(response) => return response,
    };
    match crate::assets::delete(app.pool, &column, &value, &key).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn clear_asset(
    app: std::sync::Arc<App>,
    headers: &HeaderMap,
    query: &AssetStoreQuery,
    by_uri: bool,
) -> Response {
    if let Err(response) = authenticate(headers, None) {
        return response;
    }
    let (column, value) = match asset_target(query, by_uri) {
        Ok(target) => target,
        Err(response) => return response,
    };
    match crate::assets::clear(app.pool, &column, &value).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

macro_rules! asset_handlers {
    ($get:ident, $put:ident, $delete:ident, $clear:ident, $by_uri:expr) => {
        async fn $get(
            State(app): State<std::sync::Arc<App>>,
            Query(query): Query<AssetStoreQuery>,
            headers: HeaderMap,
        ) -> Response {
            get_asset(app, &headers, &query, $by_uri).await
        }
        async fn $put(
            State(app): State<std::sync::Arc<App>>,
            Query(query): Query<AssetStoreQuery>,
            headers: HeaderMap,
            body: Bytes,
        ) -> Response {
            put_asset(app, &headers, &query, $by_uri, body).await
        }
        async fn $delete(
            State(app): State<std::sync::Arc<App>>,
            Query(query): Query<AssetStoreQuery>,
            headers: HeaderMap,
        ) -> Response {
            delete_asset_key(app, &headers, &query, $by_uri).await
        }
        async fn $clear(
            State(app): State<std::sync::Arc<App>>,
            Query(query): Query<AssetStoreQuery>,
            headers: HeaderMap,
        ) -> Response {
            clear_asset(app, &headers, &query, $by_uri).await
        }
    };
}

asset_handlers!(
    get_asset_by_name,
    put_asset_by_name,
    delete_asset_key_by_name,
    clear_asset_by_name,
    false
);
asset_handlers!(
    get_asset_by_uri,
    put_asset_by_uri,
    delete_asset_key_by_uri,
    clear_asset_by_uri,
    true
);

async fn get_task_state(
    State(app): State<std::sync::Arc<App>>,
    Path((id, key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    match get_state(app.pool, &id, &key).await {
        Ok(value) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn put_task_state(
    State(app): State<std::sync::Arc<App>>,
    Path((id, key)): Path<(String, String)>,
    Extension(api_version): Extension<ApiVersion>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    let body: PutBody = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    match set_state(app.pool, &id, &key, &body, api_version.0).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn delete_task_state_key(
    State(app): State<std::sync::Arc<App>>,
    Path((id, key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    match delete_state(app.pool, &id, &key).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn delete_task_state_all(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, Some(&id)) {
        return response;
    }
    match clear_state_store(app.pool, &id).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_dag(
    State(app): State<std::sync::Arc<App>>,
    Path(dag_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = authenticate(&headers, None) {
        return response;
    }
    match read_dag(app.pool, &dag_id).await {
        Ok(dag) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::to_string(&dag).unwrap_or_default(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_connection(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let claims = match authenticate(&headers, None) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let team = match caller_team(&app, &claims).await {
        Ok(team) => team,
        Err(response) => return response,
    };
    match read_connection(app.pool, team.as_deref(), &id).await {
        Ok(connection) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::to_string(&connection).unwrap_or_default(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claims(sub: Option<&str>) -> airflow_auth::Claims {
        airflow_auth::Claims {
            sub: sub.map(str::to_string),
            exp: 0,
            iat: 0,
            nbf: None,
            iss: None,
            aud: None,
            scope: None,
            jti: None,
            role: None,
            teams: None,
            token_generation: None,
        }
    }

    #[test]
    fn a_token_without_a_subject_is_rejected() {
        assert!(subject(&claims(None)).is_err());
        assert_eq!(subject(&claims(Some("ti-1"))).expect("subject"), "ti-1");
    }

    #[test]
    fn database_errors_do_not_reach_the_response() {
        let body = ExecutionError::Database(sqlx::Error::RowNotFound).body();
        assert_eq!(body, r#"{"detail":"Internal Server Error"}"#);
    }

    #[test]
    fn a_backend_deny_is_the_api_servers_generic_500() {
        let error = ExecutionError::UnhandledError;
        assert_eq!(error.status(), 500);
        assert_eq!(error.body(), r#"{"message":"Internal server error"}"#);
    }

    fn version_headers(name: &str, value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_bytes(name.as_bytes()).expect("header name"),
            HeaderValue::from_str(value).expect("header value"),
        );
        headers
    }

    #[test]
    fn missing_and_supported_versions_negotiate() {
        assert_eq!(
            resolve_api_version(&HeaderMap::new()),
            ApiVersionResolution::Negotiated("2026-12-01")
        );
        assert_eq!(
            resolve_api_version(&version_headers("Airflow-API-Version", "2026-10-30")),
            ApiVersionResolution::Negotiated("2026-10-30")
        );
        assert_eq!(
            resolve_api_version(&version_headers("airflow-api-version", "2025-04-11")),
            ApiVersionResolution::Negotiated("2025-04-11")
        );
        assert_eq!(
            resolve_api_version(&version_headers("AIRFLOW-API-VERSION", "2026-12-01")),
            ApiVersionResolution::Negotiated("2026-12-01")
        );
    }

    #[test]
    fn dates_waterfall_to_the_closest_supported_version() {
        for (requested, expected) in [
            ("2025-05-01", "2025-04-28"),
            ("2026-11-15", "2026-10-30"),
            ("2026-12-02", "2026-12-01"),
            ("2027-01-01", "2026-12-01"),
        ] {
            assert_eq!(
                resolve_api_version(&version_headers("airflow-api-version", requested)),
                ApiVersionResolution::Negotiated(expected),
                "requested {requested}"
            );
        }
    }

    #[test]
    fn dates_before_the_oldest_version_are_not_found() {
        for requested in ["2025-04-10", "1999-01-01"] {
            assert_eq!(
                resolve_api_version(&version_headers("airflow-api-version", requested)),
                ApiVersionResolution::OlderThanOldest {
                    header: requested.to_string()
                },
                "requested {requested}"
            );
        }
    }

    #[test]
    fn invalid_dates_are_422_with_pydantic_style_detail() {
        let ApiVersionResolution::Invalid { header, body } =
            resolve_api_version(&version_headers("airflow-api-version", "garbage"))
        else {
            panic!("expected invalid");
        };
        assert_eq!(header, "2026-12-01");
        let body: serde_json::Value = serde_json::from_str(&body).expect("json");
        assert_eq!(body["detail"][0]["type"], "date_from_datetime_parsing");
        assert_eq!(
            body["detail"][0]["loc"],
            serde_json::json!(["header", "Airflow-API-Version"])
        );
        assert_eq!(
            body["detail"][0]["msg"],
            "Input should be a valid date or datetime, input is too short"
        );
        assert_eq!(body["detail"][0]["input"], "garbage");

        let ApiVersionResolution::Invalid { header, body } =
            resolve_api_version(&version_headers("airflow-api-version", "2026-02-30"))
        else {
            panic!("expected invalid");
        };
        assert_eq!(header, "2025-11-05");
        assert!(body.contains("day value is outside expected range"));

        let ApiVersionResolution::Invalid { header, body } =
            resolve_api_version(&version_headers("airflow-api-version", "2026-13-01"))
        else {
            panic!("expected invalid");
        };
        assert_eq!(header, "2026-12-01");
        assert!(body.contains("month value is outside expected range of 1-12"));
    }

    #[test]
    fn response_processor_echoes_the_negotiated_version() {
        let mut response = StatusCode::OK.into_response();
        set_api_version_header(&mut response, "2026-10-30");
        assert_eq!(
            response
                .headers()
                .get("airflow-api-version")
                .and_then(|value| value.to_str().ok()),
            Some("2026-10-30")
        );
    }
}
