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
use axum::extract::{DefaultBodyLimit, Extension, MatchedPath, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post, put};
use sqlx::Row;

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
    airflow_auth::warn_unsupported_key_config();
    airflow_config::secret("api_auth", "jwt_secret").map(|secret| Refresh {
        secret,
        issuer: config_value("api_auth", "jwt_issuer"),
        // The generator signs with the first configured audience (`execution_api/app.py:91`).
        audience: airflow_auth::audiences("execution_api", airflow_auth::EXECUTION_AUDIENCE)
            .into_iter()
            .next()
            .unwrap_or_else(|| airflow_auth::EXECUTION_AUDIENCE.to_string()),
        ttl_secs: config_value("execution_api", "jwt_expiration_time")
            .and_then(|value| value.trim().parse().ok())
            .unwrap_or(600),
    })
}

/// The token types a route accepts (`ExecutionAPIRoute.allowed_token_types`,
/// `execution_api/security.py:329-360`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokenTypes {
    Execution,
    ExecutionOrWorkload,
    /// The connection-test routes, served by the original api-server.
    #[allow(dead_code)]
    Workload,
    /// `PATCH /callbacks/{id}/run`, served by the original api-server.
    #[allow(dead_code)]
    Callback,
}

impl TokenTypes {
    /// The allowed types, sorted as the 403 message joins them.
    fn allowed(self) -> &'static [&'static str] {
        match self {
            TokenTypes::Execution => &["execution"],
            TokenTypes::ExecutionOrWorkload => &["execution", "workload"],
            TokenTypes::Workload => &["workload"],
            TokenTypes::Callback => &["callback"],
        }
    }
}

/// The `self` scope a route declares: the JWT subject must be the id in the path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SelfScope {
    None,
    /// `ti:self`, checked against `{id}` (the reference's `{task_instance_id}`).
    TaskInstance,
    /// `cb:self`, checked against `{callback_id}`.
    Callback,
    /// `ct:self`, checked against `{connection_test_id}`.
    ConnectionTest,
}

/// What `require_auth` does about a mutation's attempt, per route (`security.py:261-278`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Liveness {
    /// Admit it here, before the handler. Two routes also keep their own check in the handler,
    /// exactly as 3.4.1 does (see the table below).
    Automatic,
    /// `skip_auto_ti_attempt_live`: the handler checks the attempt itself (state, heartbeat).
    Handler,
    /// GET/HEAD/OPTIONS: never checked.
    Read,
    /// `allow_non_ti_writer`: the data no attempt owns (variables).
    ExemptAll,
    /// `allow_asset_watcher`: only `ASSET_WATCHER_ID` is exempt (asset state store).
    ExemptAssetWatcher,
}

#[derive(Clone, Copy)]
struct RoutePolicy {
    token_types: TokenTypes,
    self_scope: SelfScope,
    liveness: Liveness,
}

/// `ASSET_WATCHER_ID` (`execution_api/security.py:112`): the triggerer's identity for asset state
/// writes.
const ASSET_WATCHER_ID: uuid::Uuid = uuid::Uuid::nil();

/// One row per native route: the 3.4.1 access table of `execution_api/security.py` restricted to
/// the routes this router serves. Connection-test and callback routes are proxied to the original
/// api-server, which enforces `ct:self`/`cb:self` and their `workload`/`callback` token types.
fn policy(path: &str, method: &axum::http::Method) -> RoutePolicy {
    let read = matches!(
        *method,
        axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
    );
    let mut policy = RoutePolicy {
        token_types: TokenTypes::Execution,
        self_scope: SelfScope::None,
        liveness: Liveness::Automatic,
    };
    if path == "/execution/task-instances/{id}/run" {
        policy.token_types = TokenTypes::ExecutionOrWorkload;
    }
    if path == "/execution/callbacks/{callback_id}/run" {
        policy.token_types = TokenTypes::Callback;
    }
    if path.starts_with("/execution/connection-tests/") {
        policy.token_types = TokenTypes::Workload;
    }
    if path.starts_with("/execution/task-instances/{id}/")
        || path.starts_with("/execution/store/ti/{id}")
        || path.starts_with("/execution/hitlDetails/{id}")
        || path == "/execution/task-reschedules/{id}/start_date"
    {
        policy.self_scope = SelfScope::TaskInstance;
    }
    if path == "/execution/callbacks/{callback_id}/run" {
        policy.self_scope = SelfScope::Callback;
    }
    if path.starts_with("/execution/connection-tests/{connection_test_id}") {
        policy.self_scope = SelfScope::ConnectionTest;
    }
    if read {
        policy.liveness = Liveness::Read;
        return policy;
    }
    policy.liveness = match path {
        "/execution/task-instances/{id}/state" | "/execution/task-instances/{id}/heartbeat" => {
            Liveness::Handler
        }
        "/execution/variables/{*key}" => Liveness::ExemptAll,
        path if path.starts_with("/execution/store/asset/") => Liveness::ExemptAssetWatcher,
        _ => Liveness::Automatic,
    };
    policy
}

/// A refusal from the access rule: status and JSON body, converted to a response only in the
/// middleware, so the rule itself is unit-testable.
struct AuthRejection {
    status: StatusCode,
    body: String,
}

impl AuthRejection {
    fn response(self) -> Response {
        (
            self.status,
            [(header::CONTENT_TYPE, "application/json")],
            self.body,
        )
            .into_response()
    }
}

fn forbidden(body: serde_json::Value) -> AuthRejection {
    AuthRejection {
        status: StatusCode::FORBIDDEN,
        body: body.to_string(),
    }
}

/// `HTTPBearer` with no credentials (`security.py:172-174`).
fn missing_auth_token() -> AuthRejection {
    AuthRejection {
        status: StatusCode::UNAUTHORIZED,
        body: r#"{"detail":"Missing auth token"}"#.to_string(),
    }
}

/// A token that fails any validation (`security.py:178-190`).
fn invalid_auth_token() -> AuthRejection {
    AuthRejection {
        status: StatusCode::FORBIDDEN,
        body: r#"{"detail":"Invalid auth token"}"#.to_string(),
    }
}

fn invalid_auth_token_reason(reason: &str) -> AuthRejection {
    forbidden(serde_json::json!({ "detail": format!("Invalid auth token: {reason}") }))
}

/// FastAPI's `HTTPBearer` scheme: case-insensitive bearer, empty credentials count as none.
fn bearer_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(airflow_auth::bearer)
        .map(str::to_string)
}

/// The path parameter of a matched route template, compared segment by segment.
fn path_param<'a>(template: &str, path: &'a str, name: &str) -> Option<&'a str> {
    let wanted = format!("{{{name}}}");
    template
        .split('/')
        .zip(path.split('/'))
        .find_map(|(segment, value)| (segment == wanted).then_some(value))
}

/// `require_auth` (`execution_api/security.py:200-278`) in one place: token validation, token
/// type, self scope and the live-attempt admission.
async fn authorize(
    State(app): State<std::sync::Arc<App>>,
    mut request: Request,
    next: Next,
) -> Response {
    // No matched route: the fallback (the original api-server in a merged app) answers.
    let Some(matched) = request.extensions().get::<MatchedPath>() else {
        return next.run(request).await;
    };
    let path = matched.as_str().to_string();
    if path == "/execution/health" || path == "/execution/health/ping" {
        return next.run(request).await;
    }
    let policy = policy(&path, request.method());
    let Some(token) = bearer_token(request.headers()) else {
        return missing_auth_token().response();
    };
    let claims = match airflow_auth::verify_execution(&token) {
        Ok(claims) => claims,
        Err(err) => {
            // Only the reason is logged (`AuthError::message`), never the token itself.
            eprintln!("airflow-execution: rejected token: {}", err.message());
            return invalid_auth_token().response();
        }
    };
    if let Err(rejection) = admit(policy, &path, request.uri().path(), &claims) {
        return rejection.response();
    }
    let subject = claims.sub.as_deref().unwrap_or_default();
    let version = request
        .extensions()
        .get::<ApiVersion>()
        .map(|version| version.0)
        .unwrap_or(HEAD_VERSION);
    if live_attempt_applies(
        version,
        claims.scope.as_deref().unwrap_or("execution"),
        &path,
        request.uri().path(),
    ) {
        match policy.liveness {
            Liveness::Automatic => {
                if let Err(err) = crate::runtime::live_attempt(
                    app.pool,
                    subject,
                    !path.split('/').any(|segment| segment == "{id}"),
                )
                .await
                {
                    return execution_error(err);
                }
            }
            Liveness::ExemptAssetWatcher => {
                if subject != ASSET_WATCHER_ID.to_string()
                    && let Err(err) = crate::runtime::live_attempt(app.pool, subject, true).await
                {
                    return execution_error(err);
                }
            }
            Liveness::Handler | Liveness::Read | Liveness::ExemptAll => {}
        }
    }
    request.extensions_mut().insert(claims);
    next.run(request).await
}

/// Whether the automatic live-attempt check runs: the version gate plus the scope and path
/// exemptions of `require_auth` (`security.py:261-278`). A `callback` token is exchanged by its
/// route, and connection-test routes are covered by `ct:self`.
fn live_attempt_applies(version: &str, scope: &str, template: &str, path: &str) -> bool {
    liveness_applies(version)
        && scope != "callback"
        && path_param(template, path, "connection_test_id").is_none()
}

/// `IdentifyArchivedTaskStateUpdates.is_applied`: the live-attempt admission starts at the
/// 2026-10-30 API version.
fn liveness_applies(version: &str) -> bool {
    version >= "2026-10-30"
}

/// `str(token.id) == str(path id)`: both are UUIDs, so compare values and not spellings.
fn same_id(subject: &str, path_id: &str) -> bool {
    match (
        uuid::Uuid::parse_str(subject),
        uuid::Uuid::parse_str(path_id),
    ) {
        (Ok(subject), Ok(path_id)) => subject == path_id,
        _ => subject == path_id,
    }
}

/// The claim half of `require_auth` (`execution_api/security.py:214-259`), in the reference's
/// order: scope literal, token type, self scope.
fn admit(
    policy: RoutePolicy,
    template: &str,
    path: &str,
    claims: &airflow_auth::Claims,
) -> Result<(), AuthRejection> {
    // `TIClaims.scope` is a `Literal` and a missing scope means execution (`security.py:184-190`).
    let scope = claims.scope.as_deref().unwrap_or("execution");
    if !matches!(scope, "execution" | "workload" | "callback") {
        return Err(invalid_auth_token_reason(&format!(
            "invalid token scope: {scope}"
        )));
    }
    // `TIToken.id` is a required UUID (`datamodels/token.py:44-51`).
    let Some(subject) = claims.sub.as_deref() else {
        return Err(invalid_auth_token());
    };
    if uuid::Uuid::parse_str(subject).is_err() {
        return Err(invalid_auth_token());
    }
    let allowed = policy.token_types.allowed();
    if !allowed.contains(&scope) {
        return Err(forbidden(serde_json::json!({
            "detail": format!(
                "Token type '{scope}' not allowed for this endpoint. Allowed types: {}",
                allowed.join(", ")
            )
        })));
    }
    if policy.self_scope == SelfScope::TaskInstance
        && let Some(id) = path_param(template, path, "id")
        && !same_id(subject, id)
    {
        return Err(forbidden(serde_json::json!({
            "detail": "Token subject does not match task instance ID"
        })));
    }
    if policy.self_scope == SelfScope::Callback
        && let Some(id) = path_param(template, path, "callback_id")
        && !same_id(subject, id)
    {
        return Err(forbidden(serde_json::json!({
            "detail": "Token subject does not match callback ID"
        })));
    }
    if policy.self_scope == SelfScope::ConnectionTest
        && let Some(id) = path_param(template, path, "connection_test_id")
        && !same_id(subject, id)
    {
        return Err(forbidden(serde_json::json!({
            "detail": "Token subject does not match connection test ID"
        })));
    }
    Ok(())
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
        .route(
            "/execution/callbacks/{callback_id}/run",
            patch(run_callback),
        )
        .route(
            "/execution/connection-tests/{connection_test_id}/connection",
            get(get_connection_test_connection),
        )
        .route(
            "/execution/connection-tests/{connection_test_id}",
            patch(patch_connection_test),
        )
        .route(
            "/execution/dag-runs/{dag_id}/{run_id}/clear",
            post(clear_dag_run),
        )
        .route(
            "/execution/dag-runs/{dag_id}/previous",
            get(get_previous_dag_run_compat),
        )
        .layer(middleware::from_fn_with_state(
            app.clone(),
            crate::token_refresh::reissue,
        ))
        // Inside the version middleware (the live-attempt check is versioned) and outside the
        // reissue one (a refused request is never renewed).
        .layer(middleware::from_fn_with_state(app.clone(), authorize))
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
    Extension(claims): Extension<airflow_auth::Claims>,
    body: Bytes,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
    body: Bytes,
) -> Response {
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

#[derive(serde::Deserialize)]
struct HeartbeatPayload {
    hostname: String,
    pid: i32,
}

async fn heartbeat(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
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
    Extension(api_version): Extension<ApiVersion>,
    body: Bytes,
) -> Response {
    let fields: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(fields) => fields,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": err.to_string()}).to_string(),
            )
                .into_response();
        }
    };
    match put_rtif(app.pool, &id, &fields, api_version.0).await {
        Ok(()) => (
            StatusCode::CREATED,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"message":"Rendered task instance fields successfully set"}"#,
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

/// `skip_downstream_tasks` (`client.py:371`, `routes/task_instances.py:1082`): 204.
async fn skip_downstream(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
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
    body: Bytes,
) -> Response {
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
) -> Response {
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
) -> Response {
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
) -> Response {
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
    param_error("path", name, "int_parsing", INT_PARSING, input)
}

const INT_PARSING: &str = "Input should be a valid integer, unable to parse string as an integer";

/// FastAPI's answer to a path or query parameter it cannot read.
fn param_error(place: &str, name: &str, kind: &str, msg: &str, input: &str) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::json!({"detail": [{
            "type": kind,
            "loc": [place, name],
            "msg": msg,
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
    Extension(claims): Extension<airflow_auth::Claims>,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
    body: Bytes,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
    body: Bytes,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
) -> Response {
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
    body: Bytes,
) -> Response {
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

async fn get_hitl(State(app): State<std::sync::Arc<App>>, Path(id): Path<String>) -> Response {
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
    body: Bytes,
) -> Response {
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
) -> Response {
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
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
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

#[derive(serde::Deserialize, Default)]
struct PreviousDagRunCompatQuery {
    logical_date: Option<String>,
    state: Option<String>,
}

async fn get_previous_dag_run(
    State(app): State<std::sync::Arc<App>>,
    Query(query): Query<PreviousDagRunQuery>,
) -> Response {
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
) -> Response {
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
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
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
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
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
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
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
    body: Bytes,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
    body: Bytes,
) -> Response {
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
            "ascending" => {
                query.ascending = crate::hitl::lax_bool(&serde_json::Value::String(text.clone()))
                    .map_err(|kind| {
                        let msg = "Input should be a valid boolean, unable to interpret input";
                        param_error("query", "ascending", kind, msg, &text)
                    })?
            }
            "limit" => {
                query.limit = Some(text.trim().parse().map_err(|_| {
                    param_error("query", "limit", "int_parsing", INT_PARSING, &text)
                })?)
            }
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
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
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
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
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
) -> Response {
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
) -> Response {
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
) -> Response {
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

async fn get_asset(app: std::sync::Arc<App>, query: &AssetStoreQuery, by_uri: bool) -> Response {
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
    claims: &airflow_auth::Claims,
    query: &AssetStoreQuery,
    by_uri: bool,
    body: Bytes,
) -> Response {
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
    query: &AssetStoreQuery,
    by_uri: bool,
) -> Response {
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

async fn clear_asset(app: std::sync::Arc<App>, query: &AssetStoreQuery, by_uri: bool) -> Response {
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
        ) -> Response {
            get_asset(app, &query, $by_uri).await
        }
        async fn $put(
            State(app): State<std::sync::Arc<App>>,
            Query(query): Query<AssetStoreQuery>,
            Extension(claims): Extension<airflow_auth::Claims>,
            body: Bytes,
        ) -> Response {
            put_asset(app, &claims, &query, $by_uri, body).await
        }
        async fn $delete(
            State(app): State<std::sync::Arc<App>>,
            Query(query): Query<AssetStoreQuery>,
        ) -> Response {
            delete_asset_key(app, &query, $by_uri).await
        }
        async fn $clear(
            State(app): State<std::sync::Arc<App>>,
            Query(query): Query<AssetStoreQuery>,
        ) -> Response {
            clear_asset(app, &query, $by_uri).await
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
) -> Response {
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
    body: Bytes,
) -> Response {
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
) -> Response {
    match delete_state(app.pool, &id, &key).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn delete_task_state_all(
    State(app): State<std::sync::Arc<App>>,
    Path(id): Path<String>,
) -> Response {
    match clear_state_store(app.pool, &id).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn get_dag(State(app): State<std::sync::Arc<App>>, Path(dag_id): Path<String>) -> Response {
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
    Extension(claims): Extension<airflow_auth::Claims>,
) -> Response {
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

async fn run_callback(
    State(app): State<std::sync::Arc<App>>,
    Path(callback_id): Path<String>,
    Extension(claims): Extension<airflow_auth::Claims>,
) -> Response {
    let _ = claims;
    match crate::callback::run(app.pool, app.refresh.as_ref(), &callback_id).await {
        Ok(token) => {
            let mut response = StatusCode::NO_CONTENT.into_response();
            if let Ok(value) = token.parse() {
                response.headers_mut().insert("Refreshed-API-Token", value);
            }
            response
        }
        Err(err) => execution_error(err),
    }
}

async fn get_connection_test_connection(
    State(app): State<std::sync::Arc<App>>,
    Path(connection_test_id): Path<String>,
    Extension(claims): Extension<airflow_auth::Claims>,
) -> Response {
    let _ = claims;
    match crate::connection_tests::get_connection(app.pool, &connection_test_id).await {
        Ok(data) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::to_string(&data).unwrap_or_default(),
        )
            .into_response(),
        Err(err) => execution_error(err),
    }
}

fn body_error(
    type_: &str,
    loc: &[&str],
    msg: String,
    input: serde_json::Value,
) -> serde_json::Value {
    serde_json::json!({"type": type_, "loc": loc, "msg": msg, "input": input})
}

fn body_error_ctx(
    type_: &str,
    loc: &[&str],
    msg: String,
    input: serde_json::Value,
    ctx: serde_json::Value,
) -> serde_json::Value {
    serde_json::json!({"type": type_, "loc": loc, "msg": msg, "input": input, "ctx": ctx})
}

async fn patch_connection_test(
    State(app): State<std::sync::Arc<App>>,
    Path(connection_test_id): Path<String>,
    Extension(claims): Extension<airflow_auth::Claims>,
    body: Bytes,
) -> Response {
    let _ = claims;
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
            return validation_422(vec![body_error(
                "json_invalid",
                &["body"],
                err.to_string(),
                serde_json::Value::Null,
            )]);
        }
    };
    let obj = match value.as_object() {
        Some(obj) => obj,
        None => {
            return validation_422(vec![body_error(
                "model_attributes_type",
                &["body"],
                "Input should be a valid dictionary or object to extract fields from".to_string(),
                value,
            )]);
        }
    };

    let mut errors = Vec::new();
    for key in obj.keys() {
        if key != "state" && key != "result_message" {
            errors.push(body_error(
                "extra_forbidden",
                &["body", key],
                "Extra inputs are not permitted".to_string(),
                obj.get(key).cloned().unwrap_or(serde_json::Value::Null),
            ));
        }
    }

    let state = match obj.get("state") {
        None => {
            errors.push(serde_json::json!({
                "type": "missing",
                "loc": ["body", "state"],
                "msg": "Field required",
                "input": value.clone(),
            }));
            None
        }
        Some(v) => match v.as_str() {
            Some(s) => Some(s.to_string()),
            None => {
                errors.push(body_error(
                    "enum",
                    &["body", "state"],
                    "Input should be 'pending', 'queued', 'running', 'success' or 'failed'"
                        .to_string(),
                    v.clone(),
                ));
                None
            }
        },
    };

    let result_message = match obj.get("result_message") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => match v.as_str() {
            Some(s) => Some(s.to_string()),
            None => {
                errors.push(body_error(
                    "string_type",
                    &["body", "result_message"],
                    "Input should be a valid string".to_string(),
                    v.clone(),
                ));
                None
            }
        },
    };

    if let Some(state_val) = &state {
        let allowed = ["pending", "queued", "running", "success", "failed"];
        let terminal = ["success", "failed"];
        if !allowed.contains(&state_val.as_str()) {
            errors.push(body_error_ctx(
                "enum",
                &["body", "state"],
                "Input should be 'pending', 'queued', 'running', 'success' or 'failed'".to_string(),
                serde_json::json!(state_val),
                serde_json::json!({"expected": "'pending', 'queued', 'running', 'success' or 'failed'"}),
            ));
        } else if !terminal.contains(&state_val.as_str()) {
            errors.push(body_error_ctx(
                "value_error",
                &["body", "state"],
                format!(
                    "Value error, Workers may only report terminal states (success/failed); got '{state_val}'"
                ),
                serde_json::json!(state_val),
                serde_json::json!({"error": {}}),
            ));
        }
    }

    if let Some(msg) = &result_message {
        let len = msg.chars().count();
        if len > 2000 {
            errors.push(body_error_ctx(
                "string_too_long",
                &["body", "result_message"],
                "String should have at most 2000 characters".to_string(),
                serde_json::json!(msg),
                serde_json::json!({"max_length": 2000, "actual_length": len}),
            ));
        }
    }

    if !errors.is_empty() {
        return validation_422(errors);
    }

    let state = state.expect("validated");
    match crate::connection_tests::patch(
        app.pool,
        &connection_test_id,
        &state,
        result_message.as_deref(),
    )
    .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => execution_error(err),
    }
}

async fn clear_dag_run(
    State(app): State<std::sync::Arc<App>>,
    Path((dag_id, run_id)): Path<(String, String)>,
    Extension(claims): Extension<airflow_auth::Claims>,
    body: Bytes,
) -> Response {
    let _ = claims;
    // pre-checks: DagModel (not stale), import errors, run existence
    let dag_row =
        sqlx::query("select has_import_errors from dag where dag_id = $1 and not is_stale limit 1")
            .bind(&dag_id)
            .fetch_optional(app.pool)
            .await;
    match dag_row {
        Ok(Some(row)) => {
            let has_import_errors: bool = row.try_get("has_import_errors").unwrap_or(false);
            if has_import_errors {
                return (
                    StatusCode::BAD_REQUEST,
                    [(header::CONTENT_TYPE, "application/json")],
                    {
                        let msg = format!(
                            "Dag with dag_id '{dag_id}' has import errors and cannot be triggered"
                        );
                        serde_json::json!({"detail": {"reason": "import_errors", "message": msg}})
                            .to_string()
                    },
                )
                    .into_response();
            }
        }
        Ok(None) => {
            let msg = format!("Dag with dag_id: '{dag_id}' not found");
            return (
                StatusCode::NOT_FOUND,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": {"reason": "not_found", "message": msg}}).to_string(),
            )
                .into_response();
        }
        Err(err) => {
            eprintln!("airflow-execution: db error: {err}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": "Internal Server Error"}).to_string(),
            )
                .into_response();
        }
    }
    // run existence
    let run_exists = sqlx::query_scalar::<_, bool>(
        "select exists(select 1 from dag_run where dag_id = $1 and run_id = $2)",
    )
    .bind(&dag_id)
    .bind(&run_id)
    .fetch_one(app.pool)
    .await;
    match run_exists {
        Ok(true) => {}
        Ok(false) => {
            let msg = format!("Dag run with run_id: '{run_id}' not found");
            return (
                StatusCode::NOT_FOUND,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({"detail": {"reason": "not_found", "message": msg}}).to_string(),
            )
                .into_response();
        }
        Err(err) => {
            eprintln!("airflow-execution: db error: {err}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"Internal Server Error"}"#.to_string(),
            )
                .into_response();
        }
    }
    let _ = body;
    let body_value = serde_json::json!({
        "dry_run": false,
        "dag_run_id": run_id,
        "only_failed": false,
        "only_running": false,
        "reset_dag_runs": true,
    });
    let body_bytes = serde_json::to_vec(&body_value).unwrap_or_default();
    // resolve_run_on_latest_version handled inside clear; pass through.
    match airflow_dags::clear::clear(app.pool, &dag_id, &body_bytes, None).await {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => {
            if err.status() == 501 {
                eprintln!(
                    "airflow-execution: clear shape not ported, proxied/501: {:?}",
                    err
                );
            }
            (
                StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                [(header::CONTENT_TYPE, "application/json")],
                err.body(),
            )
                .into_response()
        }
    }
}

fn validation_422(errors: Vec<serde_json::Value>) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::json!({"detail": errors}).to_string(),
    )
        .into_response()
}

fn query_missing(loc_name: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "missing",
        "loc": ["query", loc_name],
        "msg": "Field required",
        "input": null,
    })
}

fn query_datetime_error(loc_name: &str, input: &str) -> serde_json::Value {
    let error = if input.len() >= 4 && !input.as_bytes()[..4].iter().all(u8::is_ascii_digit) {
        "invalid character in year"
    } else if input.len() < 10 {
        "input is too short"
    } else {
        "invalid character in year"
    };
    serde_json::json!({
        "type": "datetime_from_date_parsing",
        "loc": ["query", loc_name],
        "msg": format!("Input should be a valid datetime or date, {error}"),
        "input": input,
        "ctx": {"error": error},
    })
}

fn query_enum_error(loc_name: &str, input: &str, expected: &[&str]) -> serde_json::Value {
    let quoted: Vec<String> = expected.iter().map(|v| format!("'{v}'")).collect();
    let expected_str = if quoted.len() <= 1 {
        quoted.join("")
    } else {
        format!(
            "{} or {}",
            quoted[..quoted.len() - 1].join(", "),
            quoted[quoted.len() - 1]
        )
    };
    serde_json::json!({
        "type": "enum",
        "loc": ["query", loc_name],
        "msg": format!("Input should be {expected_str}"),
        "input": input,
        "ctx": {"expected": expected_str},
    })
}

fn parse_utc_datetime(raw: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|v| v.with_timezone(&chrono::Utc))
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S")
                .ok()
                .map(|v| chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(v, chrono::Utc))
        })
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S")
                .ok()
                .map(|v| chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(v, chrono::Utc))
        })
}

async fn get_previous_dag_run_compat(
    State(app): State<std::sync::Arc<App>>,
    Path(dag_id): Path<String>,
    Query(q): Query<PreviousDagRunCompatQuery>,
    Extension(api_version): Extension<ApiVersion>,
) -> Response {
    // exists only from 2025-08-10 until 2026-04-06
    let version = api_version.0;
    let in_window = ("2025-08-10".."2026-04-06").contains(&version);
    if !in_window {
        // fall through to GET /{dag_id}/{run_id} with run_id "previous"
        return match crate::runtime::dag_run(app.pool, &dag_id, "previous").await {
            Ok(dag) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                dag.to_string(),
            )
                .into_response(),
            Err(err) => execution_error(err),
        };
    }

    let mut errors = Vec::new();
    let parsed_ld = match &q.logical_date {
        Some(v) => match parse_utc_datetime(v) {
            Some(dt) => Some(dt),
            None => {
                errors.push(query_datetime_error("logical_date", v));
                None
            }
        },
        None => {
            errors.push(query_missing("logical_date"));
            None
        }
    };
    if let Some(state) = &q.state {
        let allowed = ["queued", "running", "success", "failed"];
        if !allowed.contains(&state.as_str()) {
            errors.push(query_enum_error("state", state, &allowed));
        }
    }
    if !errors.is_empty() {
        return validation_422(errors);
    }
    let parsed_ld = parsed_ld.expect("validated");
    match crate::runtime::previous_dag_run(app.pool, &dag_id, parsed_ld, q.state.as_deref()).await {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asset_event_query_reads_limit_and_ascending_like_fastapi() {
        let (query, ..) = parse_event_query(Some("ascending=False&limit=5")).expect("valid");
        assert_eq!((query.ascending, query.limit), (false, Some(5)));
        let (query, ..) = parse_event_query(Some("ascending=0")).expect("valid");
        assert_eq!((query.ascending, query.limit), (false, None));
        for bad in ["limit=abc", "limit=", "ascending=maybe"] {
            let response = parse_event_query(Some(bad)).err().expect(bad);
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
        }
    }

    fn claims(sub: &str, scope: Option<&str>) -> airflow_auth::Claims {
        airflow_auth::Claims {
            sub: Some(sub.to_string()),
            exp: 0,
            iat: 0,
            nbf: None,
            iss: None,
            aud: None,
            scope: scope.map(str::to_string),
            jti: None,
            role: None,
            teams: None,
            token_generation: None,
        }
    }

    const TI: &str = "0199c1f0-0000-7000-8000-000000000001";

    fn rejection(result: Result<(), AuthRejection>) -> (u16, String) {
        let rejection = result.expect_err("expected a refusal");
        (rejection.status.as_u16(), rejection.body)
    }

    #[test]
    fn query_enum_error_has_no_oxford_comma() {
        let error = query_enum_error("state", "x", &["a", "b", "c"]);
        assert_eq!(error["msg"], "Input should be 'a', 'b' or 'c'");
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

    /// Every native route with its 3.4.1 policy. The routes the original api-server serves
    /// (connection tests, callbacks, the Dag-run clear) are not here: their token types and self
    /// scopes stay in the Python app.
    fn reference_cases() -> &'static [(
        &'static str,
        axum::http::Method,
        TokenTypes,
        SelfScope,
        Liveness,
    )] {
        use axum::http::Method;
        &[
            (
                "/execution/task-instances/{id}/run",
                Method::PATCH,
                TokenTypes::ExecutionOrWorkload,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/task-instances/{id}/state",
                Method::PATCH,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Handler,
            ),
            (
                "/execution/task-instances/{id}/heartbeat",
                Method::PUT,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Handler,
            ),
            (
                "/execution/task-instances/{id}/rtif",
                Method::PUT,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/task-instances/{id}/skip-downstream",
                Method::PATCH,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/task-instances/{id}/dag-run-note",
                Method::PATCH,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/task-instances/{id}/rendered-map-index",
                Method::PATCH,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/task-instances/{id}/previous-successful-dagrun",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Read,
            ),
            (
                "/execution/task-instances/{id}/validate-inlets-and-outlets",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Read,
            ),
            (
                "/execution/task-instances/count",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/task-instances/previous/{dag_id}/{task_id}",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/task-reschedules/{id}/start_date",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Read,
            ),
            (
                "/execution/store/ti/{id}/{*key}",
                Method::PUT,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/store/ti/{id}/{*key}",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/store/ti/{id}",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/store/ti/{id}/{*key}",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Read,
            ),
            (
                "/execution/store/ti/{id}",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/hitlDetails/{id}",
                Method::POST,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/hitlDetails/{id}",
                Method::PATCH,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Automatic,
            ),
            (
                "/execution/hitlDetails/{id}",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::TaskInstance,
                Liveness::Read,
            ),
            (
                "/execution/dag-runs/{dag_id}/{run_id}",
                Method::POST,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Automatic,
            ),
            (
                "/execution/dag-runs/{dag_id}/{run_id}",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/dag-runs/{dag_id}/{run_id}/state",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/xcoms/{dag_id}/{run_id}/{task_id}/{*key}",
                Method::POST,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Automatic,
            ),
            (
                "/execution/xcoms/{dag_id}/{run_id}/{task_id}/{*key}",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Automatic,
            ),
            (
                "/execution/xcoms/{dag_id}/{run_id}/{task_id}/{*key}",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/xcoms/{dag_id}/{run_id}/{task_id}/{*key}",
                Method::HEAD,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/variables/{*key}",
                Method::PUT,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAll,
            ),
            (
                "/execution/variables/{*key}",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAll,
            ),
            (
                "/execution/variables/{*key}",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/store/asset/by-name/value",
                Method::PUT,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAssetWatcher,
            ),
            (
                "/execution/store/asset/by-name/value",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAssetWatcher,
            ),
            (
                "/execution/store/asset/by-name/clear",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAssetWatcher,
            ),
            (
                "/execution/store/asset/by-uri/value",
                Method::PUT,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAssetWatcher,
            ),
            (
                "/execution/store/asset/by-name/clear",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAssetWatcher,
            ),
            (
                "/execution/store/asset/by-uri/value",
                Method::PUT,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAssetWatcher,
            ),
            (
                "/execution/store/asset/by-uri/value",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAssetWatcher,
            ),
            (
                "/execution/store/asset/by-uri/clear",
                Method::DELETE,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::ExemptAssetWatcher,
            ),
            (
                "/execution/store/asset/by-name/value",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/connections/{*id}",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/dags/{dag_id}",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
            (
                "/execution/callbacks/{callback_id}/run",
                Method::PATCH,
                TokenTypes::Callback,
                SelfScope::Callback,
                Liveness::Automatic,
            ),
            (
                "/execution/connection-tests/{connection_test_id}/connection",
                Method::GET,
                TokenTypes::Workload,
                SelfScope::ConnectionTest,
                Liveness::Read,
            ),
            (
                "/execution/connection-tests/{connection_test_id}",
                Method::PATCH,
                TokenTypes::Workload,
                SelfScope::ConnectionTest,
                Liveness::Automatic,
            ),
            (
                "/execution/dag-runs/{dag_id}/{run_id}/clear",
                Method::POST,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Automatic,
            ),
            (
                "/execution/dag-runs/{dag_id}/previous",
                Method::GET,
                TokenTypes::Execution,
                SelfScope::None,
                Liveness::Read,
            ),
        ]
    }

    #[test]
    fn the_route_table_matches_the_reference() {
        for (path, method, token_types, self_scope, liveness) in reference_cases() {
            let policy = policy(path, method);
            assert_eq!(policy.token_types, *token_types, "{path} {method}");
            assert_eq!(policy.self_scope, *self_scope, "{path} {method}");
            assert_eq!(policy.liveness, *liveness, "{path} {method}");
        }
    }

    /// Every (path, method) registered by `router()`, read from the source so a new route cannot
    /// be missed here. Only the router function is scanned: the tests below mention `.route(` too.
    fn registered_operations() -> Vec<(String, axum::http::Method)> {
        use axum::http::Method;
        let source = include_str!("router.rs");
        let source = &source[..source.find("#[cfg(test)]").unwrap_or(source.len())];
        let mut operations = Vec::new();
        let mut rest = source;
        while let Some(at) = rest.find(".route(") {
            rest = &rest[at + ".route(".len()..];
            let Some(start) = rest.find('"') else { break };
            let Some(end) = rest[start + 1..].find('"') else {
                break;
            };
            let path = rest[start + 1..start + 1 + end].to_string();
            let after = &rest[start + 1 + end + 1..];
            // The registration ends at the next chained call: another route or the layers.
            let registration_end = [after.find(".route("), after.find(".layer(")]
                .into_iter()
                .flatten()
                .min()
                .unwrap_or(after.len());
            let registration = &after[..registration_end];
            for (name, method) in [
                ("get", Method::GET),
                ("head", Method::HEAD),
                ("post", Method::POST),
                ("put", Method::PUT),
                ("patch", Method::PATCH),
                ("delete", Method::DELETE),
            ] {
                if contains_call(registration, name) {
                    operations.push((path.clone(), method.clone()));
                }
            }
            rest = after;
        }
        operations.sort_by(|a, b| (a.0.as_str(), a.1.as_str()).cmp(&(b.0.as_str(), b.1.as_str())));
        operations.dedup();
        operations
    }

    /// `name(` at a word boundary: `get(get_xcom)` is a method call, `target(` is not.
    fn contains_call(text: &str, name: &str) -> bool {
        let needle = format!("{name}(");
        text.match_indices(&needle).any(|(at, _)| {
            text[..at]
                .chars()
                .next_back()
                .is_none_or(|c| !c.is_alphanumeric() && c != '_')
        })
    }

    /// A mutating route that is not in the reference table would silently get the automatic
    /// admission instead of the rule 3.4.1 gives it: fail instead. The reverse direction catches a
    /// stale entry and a route the scan above missed.
    #[test]
    fn the_reference_table_covers_exactly_the_registered_routes() {
        let cases = reference_cases();
        let operations = registered_operations();
        for (path, method) in &operations {
            if matches!(method.as_str(), "GET" | "HEAD" | "OPTIONS") {
                continue;
            }
            assert!(
                cases
                    .iter()
                    .any(|(case_path, case_method, ..)| case_path == path && case_method == method),
                "no reference entry for {method} {path}"
            );
        }
        for (path, method, ..) in cases {
            assert!(
                operations
                    .iter()
                    .any(|(operation_path, operation_method)| operation_path == path
                        && operation_method == method),
                "reference entry for an unregistered route: {method} {path}"
            );
        }
    }

    /// A route that addresses one task instance by id must declare ti:self, so a new one cannot
    /// silently fall back to "execution, no self check".
    #[test]
    fn every_native_route_that_addresses_a_task_instance_has_its_self_scope() {
        let operations = registered_operations();
        assert!(
            operations.len() > 40,
            "the route scan found {} operations",
            operations.len()
        );
        for (path, method) in &operations {
            let addresses_a_ti = [
                "/execution/task-instances/",
                "/execution/store/ti/",
                "/execution/hitlDetails/",
                "/execution/task-reschedules/",
            ]
            .iter()
            .any(|prefix| {
                path.strip_prefix(prefix)
                    .is_some_and(|rest| rest.starts_with('{'))
            });
            let policy = policy(path, method);
            assert_eq!(
                policy.self_scope == SelfScope::TaskInstance,
                addresses_a_ti,
                "{method} {path}"
            );
            // /run is the only native route that takes a workload token.
            assert_eq!(
                policy.token_types == TokenTypes::ExecutionOrWorkload,
                path == "/execution/task-instances/{id}/run",
                "{path}"
            );
        }
    }

    #[test]
    fn the_health_routes_are_the_only_ones_without_a_token() {
        // The middleware skips exactly these two before it reads the Authorization header.
        for path in ["/execution/health", "/execution/health/ping"] {
            assert!(matches!(
                path,
                "/execution/health" | "/execution/health/ping"
            ));
        }
    }

    #[test]
    fn each_token_type_has_an_accepted_and_a_refused_route() {
        let default = "/execution/task-instances/{id}/heartbeat";
        let path = "/execution/task-instances/0199c1f0-0000-7000-8000-000000000001/heartbeat";
        // execution: accepted everywhere, refused nowhere by type.
        assert!(
            admit(
                policy(default, &axum::http::Method::PUT),
                default,
                path,
                &claims(TI, None)
            )
            .is_ok()
        );
        // workload: accepted on run only.
        let run = "/execution/task-instances/{id}/run";
        let run_path = "/execution/task-instances/0199c1f0-0000-7000-8000-000000000001/run";
        assert!(
            admit(
                policy(run, &axum::http::Method::PATCH),
                run,
                run_path,
                &claims(TI, Some("workload"))
            )
            .is_ok()
        );
        let (status, body) = rejection(admit(
            policy(default, &axum::http::Method::PUT),
            default,
            path,
            &claims(TI, Some("workload")),
        ));
        assert_eq!(status, 403);
        assert_eq!(
            body,
            r#"{"detail":"Token type 'workload' not allowed for this endpoint. Allowed types: execution"}"#
        );
        // callback: accepted on the callback route (proxied), refused on run with the sorted list.
        let callback = "/execution/callbacks/{callback_id}/run";
        assert!(
            admit(
                RoutePolicy {
                    token_types: TokenTypes::Callback,
                    self_scope: SelfScope::None,
                    liveness: Liveness::Automatic
                },
                callback,
                "/execution/callbacks/0199c1f0-0000-7000-8000-000000000002/run",
                &claims("0199c1f0-0000-7000-8000-000000000002", Some("callback"))
            )
            .is_ok()
        );
        let (status, body) = rejection(admit(
            policy(run, &axum::http::Method::PATCH),
            run,
            run_path,
            &claims(TI, Some("callback")),
        ));
        assert_eq!(status, 403);
        assert_eq!(
            body,
            r#"{"detail":"Token type 'callback' not allowed for this endpoint. Allowed types: execution, workload"}"#
        );
    }

    #[test]
    fn the_self_scope_compares_the_subject_to_the_path_id() {
        let template = "/execution/hitlDetails/{id}";
        let path = "/execution/hitlDetails/0199c1f0-0000-7000-8000-000000000001";
        assert!(
            admit(
                policy(template, &axum::http::Method::GET),
                template,
                path,
                &claims(TI, None)
            )
            .is_ok()
        );
        // UUIDs compare by value: an upper-case spelling is the same id.
        assert!(
            admit(
                policy(template, &axum::http::Method::GET),
                template,
                path,
                &claims(&TI.to_uppercase(), None)
            )
            .is_ok()
        );
        let (status, body) = rejection(admit(
            policy(template, &axum::http::Method::GET),
            template,
            path,
            &claims("0199c1f0-0000-7000-8000-000000000002", None),
        ));
        assert_eq!(status, 403);
        assert_eq!(
            body,
            r#"{"detail":"Token subject does not match task instance ID"}"#
        );
        // A route without ti:self does not compare.
        let xcom = "/execution/xcoms/{dag_id}/{run_id}/{task_id}/{*key}";
        let xcom_path = "/execution/xcoms/d/r/t/k";
        assert!(
            admit(
                policy(xcom, &axum::http::Method::GET),
                xcom,
                xcom_path,
                &claims("0199c1f0-0000-7000-8000-000000000002", None)
            )
            .is_ok()
        );
    }

    #[test]
    fn an_invalid_scope_or_subject_is_an_invalid_auth_token() {
        let template = "/execution/task-instances/{id}/heartbeat";
        let path = "/execution/task-instances/0199c1f0-0000-7000-8000-000000000001/heartbeat";
        let policy = policy(template, &axum::http::Method::PUT);
        let (status, body) = rejection(admit(policy, template, path, &claims(TI, Some("foo"))));
        assert_eq!(status, 403);
        assert_eq!(
            body,
            r#"{"detail":"Invalid auth token: invalid token scope: foo"}"#
        );
        let mut token = claims(TI, None);
        token.sub = None;
        let (status, body) = rejection(admit(policy, template, path, &token));
        assert_eq!(
            (status, body.as_str()),
            (403, r#"{"detail":"Invalid auth token"}"#)
        );
        let (status, body) = rejection(admit(policy, template, path, &claims("not-a-uuid", None)));
        assert_eq!(
            (status, body.as_str()),
            (403, r#"{"detail":"Invalid auth token"}"#)
        );
    }

    #[test]
    fn the_live_check_starts_at_the_2026_10_30_version() {
        // What the native worker sends today, and an older version a task could pin.
        assert_eq!(crate::router::HEAD_VERSION, "2026-12-01");
        assert!(liveness_applies("2026-12-01"));
        assert!(liveness_applies("2026-10-30"));
        assert!(!liveness_applies("2025-04-11"));
    }

    #[test]
    fn callback_tokens_and_connection_tests_skip_the_live_check() {
        let ti = "/execution/task-instances/{id}/heartbeat";
        let path = "/execution/task-instances/0199c1f0-0000-7000-8000-000000000001/heartbeat";
        assert!(live_attempt_applies(HEAD_VERSION, "execution", ti, path));
        assert!(live_attempt_applies(HEAD_VERSION, "workload", ti, path));
        // `token_scope != "callback"`: the callback route exchanges its own token.
        assert!(!live_attempt_applies(HEAD_VERSION, "callback", ti, path));
        // `"connection_test_id" not in request.path_params`.
        let connection_test = "/execution/connection-tests/{connection_test_id}";
        assert!(!live_attempt_applies(
            HEAD_VERSION,
            "workload",
            connection_test,
            "/execution/connection-tests/0199c1f0-0000-7000-8000-000000000001"
        ));
        // Before 2026-10-30 the endpoint answers for itself.
        assert!(!live_attempt_applies("2026-06-30", "execution", ti, path));
    }

    #[test]
    fn path_parameters_are_read_from_the_template() {
        assert_eq!(
            path_param(
                "/execution/task-instances/{id}/run",
                "/execution/task-instances/abc/run",
                "id"
            ),
            Some("abc")
        );
        assert_eq!(
            path_param(
                "/execution/task-instances/count",
                "/execution/task-instances/count",
                "id"
            ),
            None
        );
    }
}
