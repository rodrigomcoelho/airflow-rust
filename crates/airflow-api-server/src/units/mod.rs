//! Route wiring: each unit is dispatched to its native handler or back to the original.

use std::collections::HashMap;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::request::Parts;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, patch, post, put};

use crate::original::{self, Original};

mod airflow_assets;
mod airflow_config;
mod airflow_conn;
mod airflow_dags;
mod airflow_dags_bulk;
mod airflow_db;
mod airflow_fab;
mod airflow_ops;
mod airflow_ui;
mod airflow_version;
mod api_docs;
mod fab_api;
mod fab_login;
pub mod permissions;
mod routes;
pub(crate) mod simple_auth;
mod system;
mod teams;
mod ui_i18n;
mod ui_writes;

/// Build the Dioxus router at startup when `[rust_ui] mode = rust` (the default), so a missing
/// or malformed `DIOXUS_PUBLIC_PATH` fails before the listener opens instead of on the first page
/// request.
pub fn init_ui() {
    airflow_ui::init();
    let configured =
        airflow_ui::Mode::from_config(::airflow_config::get("rust_ui", "mode").as_deref());
    if configured.is_rust() && !crate::auth::native_auth_manager() {
        eprintln!(
            "airflow: [core] auth_manager is not SimpleAuthManager or FabAuthManager; serving \
             the original React UI because the Rust UI server functions only know the native \
             permission rules"
        );
    }
}

/// Load the plugin-contributed UI translations once at startup (F4).
pub async fn init_i18n() {
    ui_i18n::init().await;
}

/// `RUST_ORIGINAL_UNIT_<NAME>=original` sends that unit back to the original.
fn sent_to_original(unit: &str) -> bool {
    std::env::var(format!("RUST_ORIGINAL_UNIT_{unit}")).is_ok_and(|v| v == "original")
}

/// A native `airflow-dags` list defers to the reference when the request carries a query key the
/// native answer does not apply, so a filter is never silently dropped (`?state=failed` must not
/// return successful rows just because the native list only reads limit/offset).
async fn dags_or_proxy(
    original: Original,
    route: &str,
    params: HashMap<String, String>,
    req: Request,
) -> Response {
    if ::airflow_dags::needs_reference(route, req.uri().query().unwrap_or_default()) {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(route, params, req).await
}

/// Whether the route admits the caller. The checks that pick between native and original read the
/// database, so they run only for an admitted caller; anyone else goes to the native handler, which
/// refuses the request (and logs the action first where the reference does).
fn admitted<'a>(
    route: &'a str,
    params: &'a HashMap<String, String>,
    req: &Request,
) -> impl Future<Output = Result<bool, Response>> + Send + 'a {
    // Read from the request up front: its body is not `Sync`.
    let method = req.method().clone();
    let token = crate::auth::token(req);
    let caller = crate::auth::caller(req);
    async move {
        let refusal = match crate::auth::require(token).await {
            Some(response) => Some(response),
            None => crate::auth::authorize(route, method.as_str(), caller, params).await,
        };
        match refusal {
            Some(response) if response.status().is_server_error() => Err(response),
            refusal => Ok(refusal.is_none()),
        }
    }
}

/// The task instance and task group PATCH routes: an unsupported `executor_config` encoding, a
/// run range or a loop goes to the reference server before anything is written.
async fn dags_write_or_proxy(
    original: Original,
    route: &str,
    params: HashMap<String, String>,
    req: Request,
) -> Response {
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    if !admitted {
        return airflow_dags::handle(route, params, req).await;
    }
    if let Some(dag_id) = params.get("dag_id")
        && ::airflow_dags::dag_has_unsupported_executor_config(dag_id).await
    {
        return original::proxy(State(original), req).await;
    }
    let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id")) else {
        return airflow_dags::handle(route, params, req).await;
    };
    let region_query = req.uri().query().is_some_and(|query| {
        form_urlencoded::parse(query.as_bytes())
            .any(|(name, _)| name == "region_id" || name == "region_index")
    });
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, original::MAX_PROXY_BODY).await else {
        return json_response(
            axum::http::StatusCode::BAD_REQUEST,
            r#"{"detail":"body too large"}"#.to_string(),
        );
    };
    let needed = ::airflow_dags::patch_needs_proxy(dag_id, run_id, &bytes, region_query).await;
    match checked_proxy_needed(needed).await {
        Ok(true) => original::proxy(State(original), rebuild(&parts, bytes)).await,
        Ok(false) => airflow_dags::handle(route, params, rebuild(&parts, bytes)).await,
        Err(response) => response,
    }
}

/// The parameters of `route` (`/users/{id}`, `/files/{*rest}`) in `path`, percent-decoded; one
/// whose escapes are not UTF-8 stays as sent.
pub(crate) fn path_params(route: &str, path: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let mut segments = path.trim_start_matches('/').split('/');
    for part in route.trim_start_matches('/').split('/') {
        if let Some(name) = part.strip_prefix("{*").and_then(|p| p.strip_suffix('}')) {
            let rest: Vec<&str> = segments.by_ref().collect();
            out.insert(name.to_string(), decode(&rest.join("/")));
            break;
        }
        let segment = segments.next().unwrap_or_default();
        if let Some(name) = part.strip_prefix('{').and_then(|p| p.strip_suffix('}')) {
            out.insert(name.to_string(), decode(segment));
        }
    }
    out
}

fn decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |at: usize| bytes.get(at).and_then(|b| char::from(*b).to_digit(16));
        if bytes[i] == b'%'
            && let (Some(high), Some(low)) = (hex(i + 1), hex(i + 2))
        {
            out.push((high * 16 + low) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| text.to_string())
}

/// `RUST_ORIGINAL_UNIT_AIRFLOW_EXECUTION=original` keeps the native Execution API off.
pub fn execution_enabled() -> bool {
    !sent_to_original("AIRFLOW_EXECUTION")
}

/// The front door with an already-built native Execution API router merged before the guards.
/// With `[core] multi_team` on no native answer knows the caller's teams, so
/// [`without_native_data`] guards every route; with it off the router is unchanged.
pub fn app_with_execution(original: Original, execution: Option<Router>) -> Router {
    let execution = execution.filter(|_| execution_enabled());
    build_app_with(
        original,
        ::airflow_config::multi_team(),
        airflow_ui::mode().is_rust(),
        execution,
    )
}

#[cfg(test)]
fn build_app(original: Original, multi_team: bool, rust_ui: bool) -> Router {
    build_app_with(original, multi_team, rust_ui, None)
}

fn build_app_with(
    original: Original,
    multi_team: bool,
    rust_ui: bool,
    execution: Option<Router>,
) -> Router {
    build_app_with_auth(
        original,
        multi_team,
        rust_ui,
        execution,
        ::airflow_auth::simple::enabled(),
    )
}

/// [`build_app_with`] with the auth manager explicit so tests can cover SimpleAuthManager and
/// every other manager (FAB, Keycloak) without touching process environment.
fn build_app_with_auth(
    original: Original,
    multi_team: bool,
    rust_ui: bool,
    execution: Option<Router>,
    simple_auth: bool,
) -> Router {
    let app = router().with_state(original.clone());
    // Merge before the layers: multi_team's `without_native_data` then keeps `/execution/*` on the
    // original, and the team guard applies only to `/api/v2/`. The execution router has no custom
    // fallback, so the router's `route_113` fallback remains for unknown paths.
    let app = match execution {
        Some(execution) => app.merge(execution),
        None => app,
    };
    let native_auth = crate::auth::native_auth_manager();
    let app = if !native_auth {
        // One gate for every route: a manager we cannot authorize for is the original's.
        app.layer(middleware::from_fn_with_state(
            (original, rust_ui),
            custom_auth_data,
        ))
    } else if !multi_team {
        if !::airflow_auth::simple::enabled() {
            app
        } else {
            app.layer(middleware::from_fn_with_state(original, without_team_rows))
        }
    } else if simple_auth {
        app.layer(middleware::from_fn_with_state(
            (original, rust_ui),
            simple_team_data,
        ))
    } else {
        app.layer(middleware::from_fn_with_state(
            (original, rust_ui),
            without_native_data,
        ))
    };
    // `JWTRefreshMiddleware` wraps the whole app: a bad `_token` cookie is cleared on every answer
    // that does not set its own (an original answer or a Dioxus route already does). It signs with
    // the native secret, so a custom auth manager keeps its own cookies untouched on the original.
    if native_auth {
        app.layer(middleware::from_fn(
            ::airflow_ui::data::middleware::refresh_jwt,
        ))
    } else {
        app
    }
}

/// shortcut: no native list filters by team, so while teams exist a Simple user who is not an admin
/// gets the original's API answers; drop this with [`without_native_data`].
async fn without_team_rows(State(original): State<Original>, req: Request, next: Next) -> Response {
    if req.uri().path().starts_with("/api/v2/")
        && let Some(user) = crate::auth::caller(&req)
            .as_ref()
            .and_then(::airflow_auth::simple::User::from_claims)
        && ::airflow_fab::authorize::team_restricted(&user)
            .await
            .unwrap_or(true)
    {
        return original::proxy(State(original), req).await;
    }
    next.run(req).await
}

/// Native authorization is FAB's, which has no teams: the original answers everything except the
/// UI shell and the static files, so a new native route is covered without being listed here. The
/// Dioxus server functions have no original to fall back to and are not found.
async fn without_native_data(
    State((original, rust_ui)): State<(Original, bool)>,
    req: Request,
    next: Next,
) -> Response {
    if team_native_request(&req, false) {
        return next.run(req).await;
    }
    let path = req.uri().path();
    if rust_ui && path.starts_with("/ui/api/") {
        return airflow_ui::not_found();
    }
    let shell = path == "/ui" || path.starts_with("/ui/") && !path.starts_with("/ui/auth/");
    if shell || path.starts_with("/static/") {
        return next.run(req).await;
    }
    original::proxy(State(original), req).await
}

/// The gate for an auth manager whose permissions are not ported (anything but Simple/FAB, a
/// subclass included): every route that reads or writes through it goes to the original. A new
/// native route is covered without being listed; only the paths in [`custom_auth_native`] stay.
async fn custom_auth_data(
    State((original, rust_ui)): State<(Original, bool)>,
    req: Request,
    next: Next,
) -> Response {
    if custom_auth_native(req.uri().path(), rust_ui) {
        return next.run(req).await;
    }
    // Never answer natively when the original is not there: a custom manager's rules are unknown.
    original::proxy(State(original), req).await
}

/// The only paths that stay native under a custom auth manager, each because it does not depend on
/// that manager:
/// - `/execution/*`: the Execution API verifies its own `[execution_api]` JWT
///   (`execution_api/security.py`), not the auth manager's token.
/// - `/api/v2/version` and `/api/v2/monitor/health`: 3.4.1 serves them on the public router and
///   `JWTRefreshMiddleware` skips them.
/// - `/static/*`: static assets, no user.
/// - the React UI shell (`/ui` and its page paths): static HTML. The `/ui` API paths, `/ui/api/*`
///   server functions and `/ui/auth/*` are not the shell and proxy.
///
/// With the Rust UI selected every `/ui` path proxies too: its server functions authorize with the
/// native rules, so only the React UI can honor a custom manager.
fn custom_auth_native(path: &str, rust_ui: bool) -> bool {
    if path == "/execution"
        || path.starts_with("/execution/")
        || matches!(path, "/api/v2/monitor/health" | "/api/v2/version")
        || path.starts_with("/static/")
    {
        return true;
    }
    !rust_ui
        && (path == "/ui"
            || path.starts_with("/ui/")
                && !at_or_below(path, "/ui/api")
                && !at_or_below(path, "/ui/auth")
                && !airflow_ui::api_path(path.strip_prefix("/ui/").unwrap_or_default()))
}

fn at_or_below(path: &str, prefix: &str) -> bool {
    path == prefix || path.starts_with(&format!("{prefix}/"))
}

/// The SimpleAuthManager + `core.multi_team` middleware: the same team-aware native allowlist as
/// the REST routes, plus the owned pages and every registered `/ui/api` server function, each of
/// which enforces authentication and team scope itself. Everything without a team-aware native
/// handler stays on the original.
async fn simple_team_data(
    State((original, rust_ui)): State<(Original, bool)>,
    req: Request,
    next: Next,
) -> Response {
    if team_native_request(&req, true) {
        return next.run(req).await;
    }
    let method = req.method().as_str();
    let path = req.uri().path();
    if rust_ui && path.starts_with("/ui/api/") {
        if team_native_route(method, path) {
            return next.run(req).await;
        }
        return airflow_ui::not_found();
    }
    if simple_login_route(method, path) {
        return next.run(req).await;
    }
    let shell = path == "/ui" || path.starts_with("/ui/") && !path.starts_with("/ui/auth/");
    let page = rust_ui
        && req.method() == axum::http::Method::GET
        && ::airflow_ui::route_ownership::owned(path);
    if shell || page || path.starts_with("/static/") {
        return next.run(req).await;
    }
    original::proxy(State(original), req).await
}

/// GET routes whose native answer already applies the caller's teams. Each multi-team unit
/// appends its own lines; everything else stays on the original.
const TEAM_NATIVE_ROUTES: &[(&str, &str)] = &[
    ("GET", "/api/v2/assets"),
    ("GET", "/api/v2/assets/events"),
    ("GET", "/api/v2/backfills"),
    ("GET", "/api/v2/backfills/{backfill_id}"),
    ("GET", "/api/v2/backfills/{backfill_id}/dag_runs"),
    ("GET", "/api/v2/connections"),
    ("GET", "/api/v2/connections/{connection_id}"),
    ("POST", "/api/v2/connections/test"),
    ("GET", "/api/v2/dagBundles"),
    ("GET", "/api/v2/dagBundles/{bundle_name}"),
    ("GET", "/api/v2/dagBundles/{bundle_name}/files"),
    ("GET", "/ui/dagBundles/count"),
    ("GET", "/api/v2/dagStats"),
    ("GET", "/api/v2/dags"),
    ("GET", "/api/v2/dags/{dag_id}"),
    ("GET", "/api/v2/dags/{dag_id}/dagRuns"),
    ("GET", "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}"),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}",
    ),
    ("GET", "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait"),
    ("GET", "/api/v2/dags/{dag_id}/details"),
    ("GET", "/api/v2/dags/{dag_id}/tasks"),
    ("GET", "/api/v2/dags/{dag_id}/tasks/{task_id}"),
    ("GET", "/api/v2/dags/{dag_id}/dagVersions"),
    ("GET", "/api/v2/dags/{dag_id}/dagVersions/diff"),
    ("GET", "/api/v2/dags/{dag_id}/dagVersions/{version_number}"),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents",
    ),
    ("GET", "/api/v2/dagSources/{dag_id}"),
    ("GET", "/api/v2/dagTags"),
    ("GET", "/api/v2/dagWarnings"),
    ("GET", "/api/v2/eventLogs"),
    ("GET", "/api/v2/eventLogs/{event_log_id}"),
    ("GET", "/api/v2/importErrors"),
    ("GET", "/api/v2/importErrors/{import_error_id}"),
    ("GET", "/api/v2/jobs"),
    ("GET", "/api/v2/monitor/health"),
    ("GET", "/api/v2/plugins"),
    ("GET", "/api/v2/pools"),
    ("GET", "/api/v2/pools/{pool_name}"),
    ("GET", "/api/v2/variables"),
    ("GET", "/api/v2/variables/{*variable_key}"),
    ("GET", "/ui/api/admin/configs"),
    ("GET", "/ui/api/admin/jobs"),
    ("GET", "/ui/api/admin/plugin-import-errors"),
    ("GET", "/ui/api/admin/plugins"),
    ("GET", "/ui/api/admin/providers"),
    ("GET", "/ui/api/assets"),
    ("GET", "/ui/api/assets/asset-events"),
    ("GET", "/ui/api/assets/dependencies"),
    ("GET", "/ui/api/assets/detail"),
    ("GET", "/ui/api/assets/partitions"),
    ("GET", "/ui/api/assets/state-store"),
    ("GET", "/ui/api/backfills"),
    ("GET", "/ui/api/backfills/{backfill_id}"),
    ("GET", "/ui/api/backfills/{backfill_id}/dag_runs"),
    ("GET", "/ui/api/calendar/{dag_id}"),
    ("GET", "/ui/api/calendar/{dag_id}/deadlines"),
    ("GET", "/ui/api/config"),
    ("GET", "/ui/api/connections"),
    ("GET", "/ui/api/connections/hook_meta"),
    ("GET", "/ui/api/dag/{dag_id}/runs"),
    ("GET", "/ui/api/dag_bundles"),
    ("GET", "/ui/api/dag_bundles/{bundle_name}"),
    ("GET", "/ui/api/dag_bundles/{bundle_name}/files"),
    ("GET", "/ui/api/dag_code/{dag_id}/source"),
    ("GET", "/ui/api/dag_code/{dag_id}/versions"),
    ("GET", "/ui/api/dag_code/{dag_id}/versions/diff"),
    (
        "GET",
        "/ui/api/dag_run/{dag_id}/{run_id}/callbacks/{callback_id}/logs",
    ),
    ("GET", "/ui/api/dag_run/{dag_id}/{run_id}"),
    ("GET", "/ui/api/dag_run/{dag_id}/{run_id}/stats"),
    (
        "GET",
        "/ui/api/dag_run/{dag_id}/{run_id}/upstream_asset_events",
    ),
    ("GET", "/ui/api/dag_runs"),
    ("GET", "/ui/api/dags"),
    ("GET", "/ui/api/dags/folders"),
    ("GET", "/ui/api/dags/recent_task_state_counts"),
    ("GET", "/ui/api/dags/run_state_counts"),
    ("GET", "/ui/api/dags/tags"),
    ("GET", "/ui/api/dags/timetable_types"),
    ("GET", "/ui/api/dashboard/asset_events"),
    ("GET", "/ui/api/dashboard/dag_stats"),
    ("GET", "/ui/api/dashboard/deadlines"),
    ("GET", "/ui/api/dashboard/favorite_dags"),
    ("GET", "/ui/api/dashboard/health"),
    ("GET", "/ui/api/dashboard/historical_metrics"),
    ("GET", "/ui/api/dashboard/hitl_pending"),
    ("GET", "/ui/api/dashboard/import_errors"),
    ("GET", "/ui/api/dashboard/plugin_import_errors"),
    ("GET", "/ui/api/deadlines"),
    ("GET", "/ui/api/detail/dag/{dag_id}"),
    ("GET", "/ui/api/detail/dag/{dag_id}/asset_events"),
    ("GET", "/ui/api/detail/dag/{dag_id}/run/{run_id}"),
    (
        "GET",
        "/ui/api/detail/dag/{dag_id}/run/{run_id}/task/{task_id}/instance",
    ),
    (
        "GET",
        "/ui/api/detail/dag/{dag_id}/run/{run_id}/task/{task_id}/mapped",
    ),
    ("GET", "/ui/api/detail/dag/{dag_id}/runs"),
    ("GET", "/ui/api/detail/dag/{dag_id}/task/{task_id}"),
    ("GET", "/ui/api/detail/dag/{dag_id}/task_instances"),
    ("GET", "/ui/api/detail/dag/{dag_id}/tasks"),
    ("GET", "/ui/api/detail/dags"),
    ("GET", "/ui/api/detail/grid_summaries/{dag_id}"),
    ("GET", "/ui/api/events"),
    ("GET", "/ui/api/grid/runs/{dag_id}"),
    ("GET", "/ui/api/grid/structure/{dag_id}"),
    ("GET", "/ui/api/grid/ti_summaries/{dag_id}"),
    ("GET", "/ui/api/graph/structure/{dag_id}"),
    ("GET", "/ui/api/health"),
    ("GET", "/ui/api/plugins"),
    ("GET", "/ui/api/pools"),
    ("GET", "/ui/api/required_actions"),
    ("GET", "/ui/api/required_actions/{dag_id}/{run_id}"),
    ("GET", "/ui/api/shell"),
    ("GET", "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}"),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/dependencies",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/hitl",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/hitl_try",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/tries",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/try/{try_number}",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/xcom_entries",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/xcom_entry",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/asset_events",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/links",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/logs/{try_number}",
    ),
    (
        "GET",
        "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/state_store",
    ),
    ("GET", "/ui/api/task_instances"),
    ("GET", "/ui/api/task_pages/hitl/{dag_id}"),
    ("GET", "/ui/api/task_pages/task_instances/{dag_id}/{run_id}"),
    ("GET", "/ui/api/teams"),
    ("GET", "/ui/api/variables"),
    ("GET", "/ui/api/xcoms"),
    // SimpleAuthManager multi-team write routes (Slice 1: Dag, Dag Run, Task Instance, backfills).
    ("POST", "/api/v2/backfills"),
    ("POST", "/api/v2/backfills/dry_run"),
    ("PUT", "/api/v2/backfills/{backfill_id}/cancel"),
    ("PUT", "/api/v2/backfills/{backfill_id}/pause"),
    ("PUT", "/api/v2/backfills/{backfill_id}/unpause"),
    ("POST", "/api/v2/dags/{dag_id}/clearDagRuns"),
    ("POST", "/api/v2/dags/{dag_id}/clearPartitions"),
    ("POST", "/api/v2/dags/{dag_id}/clearTaskInstances"),
    ("POST", "/api/v2/dags/{dag_id}/dagRuns"),
    ("DELETE", "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}"),
    ("PATCH", "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}"),
    ("POST", "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear"),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}",
    ),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run",
    ),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
    ),
    (
        "DELETE",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
    ),
    (
        "PUT",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
    ),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
    ),
    (
        "DELETE",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
    ),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run",
    ),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
    ),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run",
    ),
    ("POST", "/api/v2/dags/{dag_id}/favorite"),
    ("PATCH", "/api/v2/dags/{dag_id}"),
    ("POST", "/api/v2/dags/{dag_id}/unfavorite"),
    ("PUT", "/api/v2/parseDagFile/{file_token}"),
    // SimpleAuthManager multi-team write routes (Slice 2: admin resources and assets).
    ("POST", "/api/v2/pools"),
    ("PATCH", "/api/v2/pools"),
    ("PATCH", "/api/v2/pools/{pool_name}"),
    ("DELETE", "/api/v2/pools/{pool_name}"),
    ("POST", "/api/v2/variables"),
    ("PATCH", "/api/v2/variables/{*variable_key}"),
    ("DELETE", "/api/v2/variables/{*variable_key}"),
    ("POST", "/api/v2/connections"),
    ("PATCH", "/api/v2/connections/{connection_id}"),
    ("DELETE", "/api/v2/connections/{connection_id}"),
    ("POST", "/api/v2/assets/{asset_id}/materialize"),
    ("DELETE", "/api/v2/assets/{asset_id}/state-store"),
    ("PUT", "/api/v2/assets/{asset_id}/state-store/{*key}"),
    ("DELETE", "/api/v2/assets/{asset_id}/state-store/{*key}"),
    ("DELETE", "/api/v2/assets/{asset_id}/queuedEvents"),
    ("DELETE", "/api/v2/dags/{dag_id}/assets/queuedEvents"),
    (
        "DELETE",
        "/api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents",
    ),
    (
        "POST",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
    ),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
    ),
    (
        "DELETE",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
    ),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
    ),
    // Single-resource Rust UI write prerequisites.
    ("DELETE", "/api/v2/dags/{dag_id}"),
    (
        "DELETE",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
    ),
    ("POST", "/api/v2/assets/events"),
    // Bulk writes and bulk Rust UI server functions.
    ("PATCH", "/api/v2/dags/bulk"),
    ("PATCH", "/api/v2/dags"),
    ("PATCH", "/api/v2/dags/{dag_id}/dagRuns"),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
    ),
    ("PATCH", "/api/v2/variables"),
    ("PATCH", "/api/v2/connections"),
    // Dioxus token-generation server function (`POST /ui/auth/token`).
    ("POST", "/ui/api/auth/token"),
];

/// The SimpleAuthManager credential login routes (`POST /auth/token`, `POST /auth/token/cli`).
fn simple_login_route(method: &str, path: &str) -> bool {
    method == "POST" && matches!(path, "/auth/token" | "/auth/token/cli")
}

fn team_native_request(req: &Request, simple_auth: bool) -> bool {
    let method = req.method().as_str();
    let path = req.uri().path();
    if !team_native_route(method, path) {
        return false;
    }
    if method == "GET" && path == "/api/v2/monitor/health" {
        return true;
    }
    if !simple_auth {
        return false;
    }
    crate::auth::caller(req)
        .as_ref()
        .and_then(::airflow_auth::simple::User::from_claims)
        .is_some()
}

fn team_native_route(method: &str, path: &str) -> bool {
    // The token polling literal is declared before `/{connection_id}` upstream and FastAPI routes
    // the percent-decoded path.
    let decoded = decode(path);
    if method == "GET"
        && (decoded == "/api/v2/connections/enqueue-test"
            || decoded.starts_with("/api/v2/connections/enqueue-test/"))
    {
        return false;
    }
    TEAM_NATIVE_ROUTES
        .iter()
        .any(|(expected, pattern)| *expected == method && path_matches(pattern, path))
        || ui_writes::is_write_route(method, path)
}

fn path_matches(pattern: &str, path: &str) -> bool {
    match_path(
        &pattern
            .trim_start_matches('/')
            .split('/')
            .collect::<Vec<_>>(),
        &path.trim_start_matches('/').split('/').collect::<Vec<_>>(),
    )
}

fn match_path(pattern: &[&str], path: &[&str]) -> bool {
    let Some((head, rest)) = pattern.split_first() else {
        return path.is_empty();
    };
    if head.starts_with("{*") && head.ends_with('}') {
        return rest.is_empty()
            && !path.is_empty()
            && path.iter().all(|segment| !segment.is_empty());
    }
    let Some((segment, tail)) = path.split_first() else {
        return false;
    };
    if head.starts_with('{') && head.ends_with('}') {
        !segment.is_empty() && match_path(rest, tail)
    } else {
        *head == *segment && match_path(rest, tail)
    }
}

pub fn router() -> Router<Original> {
    routes::router().fallback(route_113)
}

/// A write the native handler must not take: the unit is switched off, or the body is not JSON and
/// FastAPI's answer to it is left to the original.
fn write_needs_original(unit: &str, req: &Request) -> bool {
    sent_to_original(unit) || !airflow_conn::is_json_content_type(req.headers())
}

/// The reference runs plugin listeners inside state patches and asset events; without
/// `RUST_API_LISTENER_CHILD` the port cannot.
async fn has_write_hooks() -> bool {
    ::airflow_dags::metadata::api_write_hooks().await
}

/// The global fallback: the Dioxus UI only for an owned page prefix, the original for
/// everything else. UI page URLs reach this handler because they are not `/api/v2` routes.
async fn route_113(State(original): State<Original>, req: Request) -> Response {
    airflow_ui::page_or_proxy(original, req).await
}

fn rebuild(parts: &Parts, body: Bytes) -> Request {
    let mut request = Request::builder()
        .method(parts.method.clone())
        .uri(parts.uri.clone())
        .version(parts.version);
    for (name, value) in &parts.headers {
        request = request.header(name, value);
    }
    request
        .body(axum::body::Body::from(body))
        .unwrap_or_else(|_| Request::new(axum::body::Body::empty()))
}

fn json_response(status: axum::http::StatusCode, body: String) -> Response {
    // `GZipMiddleware(minimum_size=1024)` advertises the encoding on eligible bodies.
    let eligible = body.len() >= 1024;
    let mut response = (
        status,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response();
    if eligible {
        response.headers_mut().insert(
            axum::http::header::VARY,
            "Accept-Encoding".parse().expect("static header"),
        );
    }
    response
}

fn proxy_check_error(err: ::airflow_dags::ApiError) -> Response {
    if let ::airflow_dags::ApiError::Internal(message) = &err {
        return json_response(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(message),
        );
    }
    json_response(
        axum::http::StatusCode::from_u16(err.status())
            .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR),
        err.body(),
    )
}

async fn checked_proxy_needed(
    result: Result<bool, ::airflow_dags::ApiError>,
) -> Result<bool, Response> {
    result.map_err(proxy_check_error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn team_native_routes_match_only_the_ported_reads() {
        for (method, path) in [
            ("GET", "/api/v2/backfills"),
            ("GET", "/api/v2/backfills/1"),
            ("GET", "/api/v2/backfills/1/dag_runs"),
            ("GET", "/api/v2/connections"),
            ("GET", "/api/v2/connections/some-id"),
            ("POST", "/api/v2/connections/test"),
            ("GET", "/api/v2/pools"),
            ("GET", "/api/v2/pools/ui_parity_pool"),
            ("GET", "/api/v2/variables"),
            ("GET", "/api/v2/variables/a%2Fb"),
            ("GET", "/api/v2/dags"),
            ("GET", "/api/v2/dags/ui_parity_healthy"),
            ("GET", "/api/v2/dags/ui_parity_healthy/dagRuns"),
            ("GET", "/api/v2/dags/~/dagRuns"),
            ("GET", "/api/v2/dags/ui_parity_healthy/dagRuns/seed"),
            ("GET", "/api/v2/dags/ui_parity_healthy/dagRuns/seed/wait"),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances",
            ),
            ("GET", "/api/v2/dags/~/dagRuns/~/taskInstances"),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/tries",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/tries/1",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/listMapped",
            ),
            ("GET", "/api/v2/dags/ui_parity_healthy/details"),
            ("GET", "/api/v2/dags/ui_parity_healthy/tasks"),
            ("GET", "/api/v2/dags/ui_parity_healthy/tasks/extract"),
            ("GET", "/api/v2/dags/ui_parity_healthy/dagVersions"),
            ("GET", "/api/v2/dags/~/dagVersions"),
            ("GET", "/api/v2/dags/ui_parity_healthy/dagVersions/diff"),
            ("GET", "/api/v2/dags/ui_parity_healthy/dagVersions/1"),
            ("GET", "/api/v2/dagSources/ui_parity_healthy"),
            ("GET", "/api/v2/dagTags"),
            ("GET", "/api/v2/dagWarnings"),
        ] {
            assert!(team_native_route(method, path), "{method} {path}");
        }
        for (method, path) in [
            ("POST", "/api/v2/dags"),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/logs/1",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/0",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/0/tries",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/0/tries/1",
            ),
            ("GET", "/api/v2/dags/ui_parity_healthy/"),
            ("PUT", "/api/v2/pools/a"),
            ("GET", "/api/v2/pools/"),
            ("GET", "/api/v2/connections/a/b"),
            ("GET", "/api/v2/connections/enqueue-test"),
            ("GET", "/api/v2/connections/%65nqueue-test"),
        ] {
            assert!(!team_native_route(method, path), "{method} {path}");
        }
    }

    #[test]
    fn team_dag_writes_are_allowlisted() {
        for (method, path) in [
            ("POST", "/api/v2/backfills"),
            ("POST", "/api/v2/backfills/dry_run"),
            ("PUT", "/api/v2/backfills/1/cancel"),
            ("PUT", "/api/v2/backfills/1/pause"),
            ("PUT", "/api/v2/backfills/1/unpause"),
            ("POST", "/api/v2/dags/ui_parity_healthy/favorite"),
            ("POST", "/api/v2/dags/ui_parity_healthy/unfavorite"),
            ("PATCH", "/api/v2/dags/ui_parity_healthy"),
            ("POST", "/api/v2/dags/ui_parity_healthy/clearDagRuns"),
            ("POST", "/api/v2/dags/ui_parity_healthy/clearPartitions"),
            ("POST", "/api/v2/dags/ui_parity_healthy/clearTaskInstances"),
            ("POST", "/api/v2/dags/ui_parity_healthy/dagRuns"),
            ("PATCH", "/api/v2/dags/ui_parity_healthy/dagRuns/seed"),
            ("DELETE", "/api/v2/dags/ui_parity_healthy/dagRuns/seed"),
            ("POST", "/api/v2/dags/ui_parity_healthy/dagRuns/seed/clear"),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract",
            ),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/dry_run",
            ),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/0",
            ),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/0/dry_run",
            ),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskGroupInstances/group_a",
            ),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskGroupInstances/group_a/dry_run",
            ),
            (
                "DELETE",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/state-store",
            ),
            (
                "PUT",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/state-store/a/b",
            ),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/state-store/key",
            ),
            (
                "DELETE",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/state-store/key",
            ),
            ("PUT", "/api/v2/parseDagFile/token"),
            ("DELETE", "/api/v2/dags/ui_parity_healthy"),
            (
                "DELETE",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract",
            ),
            ("PATCH", "/api/v2/dags/bulk"),
            ("PATCH", "/api/v2/dags"),
            ("PATCH", "/api/v2/dags/ui_parity_healthy/dagRuns"),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances",
            ),
        ] {
            assert!(team_native_route(method, path), "{method} {path}");
        }
        for (method, path) in [
            ("PATCH", "/api/v2/backfills/1/pause"),
            ("DELETE", "/api/v2/backfills/1/pause"),
            ("POST", "/api/v2/parseDagFile/token"),
            ("PUT", "/api/v2/pools/ui_parity_pool"),
            ("PUT", "/api/v2/variables/ui_parity_greeting"),
            ("POST", "/api/v2/connections/extra"),
            (
                "PUT",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/xcomEntries",
            ),
            (
                "POST",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/-1/hitlDetails",
            ),
            (
                "PUT",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/state-store/",
            ),
        ] {
            assert!(!team_native_route(method, path), "{method} {path}");
        }
    }

    #[test]
    fn team_admin_asset_and_xcom_writes_are_allowlisted() {
        for (method, path) in [
            ("POST", "/api/v2/pools"),
            ("PATCH", "/api/v2/pools"),
            ("PATCH", "/api/v2/pools/ui_parity_pool"),
            ("DELETE", "/api/v2/pools/ui_parity_pool"),
            ("POST", "/api/v2/variables"),
            ("PATCH", "/api/v2/variables"),
            ("PATCH", "/api/v2/variables/ui_parity_greeting"),
            ("DELETE", "/api/v2/variables/ui_parity_greeting"),
            ("POST", "/api/v2/connections"),
            ("PATCH", "/api/v2/connections"),
            ("PATCH", "/api/v2/connections/ui_parity_http"),
            ("DELETE", "/api/v2/connections/ui_parity_http"),
            ("PATCH", "/ui/api/variables/bulk"),
            ("POST", "/ui/api/connections/bulk_delete"),
            ("POST", "/api/v2/assets/920001/materialize"),
            ("DELETE", "/api/v2/assets/920001/state-store"),
            ("PUT", "/api/v2/assets/920001/state-store/a/b"),
            ("DELETE", "/api/v2/assets/920001/state-store/a/b"),
            ("DELETE", "/api/v2/assets/920001/queuedEvents"),
            (
                "DELETE",
                "/api/v2/dags/ui_parity_healthy/assets/queuedEvents",
            ),
            (
                "DELETE",
                "/api/v2/dags/ui_parity_healthy/assets/920001/queuedEvents",
            ),
            (
                "POST",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/xcomEntries",
            ),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/xcomEntries/return_value",
            ),
            (
                "DELETE",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/xcomEntries/return_value",
            ),
            (
                "PATCH",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/-1/hitlDetails",
            ),
            ("POST", "/api/v2/assets/events"),
        ] {
            assert!(team_native_route(method, path), "{method} {path}");
        }
        for (method, path) in [
            ("PUT", "/api/v2/pools/ui_parity_pool"),
            ("POST", "/api/v2/connections/ui_parity_http"),
            ("PATCH", "/api/v2/connections/a/b"),
            ("DELETE", "/api/v2/connections/a/b"),
            ("DELETE", "/api/v2/assets/920001/state-store/"),
            ("POST", "/api/v2/assets/920001/queuedEvents"),
            (
                "POST",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/xcomEntries/k",
            ),
            (
                "PUT",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/xcomEntries/k",
            ),
            (
                "POST",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/-1/hitlDetails",
            ),
        ] {
            assert!(!team_native_route(method, path), "{method} {path}");
        }
    }

    #[test]
    fn team_dag_ui_routes_are_allowlisted() {
        for (method, path) in [
            ("GET", "/ui/api/dags"),
            ("GET", "/ui/api/dags/folders"),
            ("GET", "/ui/api/dags/timetable_types"),
            ("GET", "/ui/api/dags/run_state_counts"),
            ("GET", "/ui/api/dags/recent_task_state_counts"),
            ("GET", "/ui/api/dags/tags"),
            ("GET", "/ui/api/detail/dags"),
            ("GET", "/ui/api/detail/dag/ui_parity_healthy"),
            ("GET", "/ui/api/detail/dag/ui_parity_healthy/tasks"),
            ("GET", "/ui/api/detail/dag/ui_parity_healthy/task/extract"),
            ("GET", "/ui/api/detail/grid_summaries/ui_parity_healthy"),
            ("GET", "/ui/api/dag_code/ui_parity_healthy/versions"),
            ("GET", "/ui/api/dag_code/ui_parity_healthy/source"),
            ("GET", "/ui/api/dag_code/ui_parity_healthy/versions/diff"),
            ("GET", "/ui/api/calendar/ui_parity_healthy"),
            ("GET", "/ui/api/grid/runs/ui_parity_healthy"),
            ("GET", "/ui/api/grid/structure/ui_parity_healthy"),
            ("GET", "/ui/api/grid/ti_summaries/ui_parity_healthy"),
            ("GET", "/ui/api/graph/structure/ui_parity_healthy"),
            ("PATCH", "/ui/api/dags"),
            ("DELETE", "/ui/api/dags"),
            ("POST", "/ui/api/dags/favorite"),
        ] {
            assert!(team_native_route(method, path), "{method} {path}");
        }
        for (method, path) in [
            ("POST", "/ui/api/dags"),
            ("PUT", "/ui/api/dags"),
            ("POST", "/ui/api/config"),
            ("DELETE", "/ui/api/teams"),
            (
                "GET",
                "/ui/api/detail/dag/ui_parity_healthy/asset_events/extra",
            ),
        ] {
            assert!(!team_native_route(method, path), "{method} {path}");
        }
    }

    #[test]
    fn team_ui_server_functions_are_allowlisted() {
        for (method, path) in [
            ("GET", "/ui/api/teams"),
            ("GET", "/ui/api/config"),
            ("GET", "/ui/api/shell"),
            ("GET", "/ui/api/health"),
            ("GET", "/ui/api/pools"),
            ("GET", "/ui/api/variables"),
            ("GET", "/ui/api/connections"),
            ("GET", "/ui/api/connections/hook_meta"),
            ("GET", "/ui/api/admin/configs"),
            ("GET", "/ui/api/admin/jobs"),
            ("GET", "/ui/api/admin/plugins"),
            ("GET", "/ui/api/admin/plugin-import-errors"),
            ("GET", "/ui/api/admin/providers"),
            ("GET", "/ui/api/dag_bundles"),
            ("GET", "/ui/api/dag_bundles/ui_parity"),
            ("GET", "/ui/api/dag_bundles/ui_parity/files"),
            ("GET", "/ui/api/assets"),
            ("GET", "/ui/api/assets/asset-events"),
            ("GET", "/ui/api/assets/detail"),
            ("GET", "/ui/api/assets/partitions"),
            ("GET", "/ui/api/assets/state-store"),
            ("GET", "/ui/api/dashboard/asset_events"),
            ("GET", "/ui/api/dashboard/dag_stats"),
            ("GET", "/ui/api/dashboard/deadlines"),
            ("GET", "/ui/api/dashboard/favorite_dags"),
            ("GET", "/ui/api/dashboard/health"),
            ("GET", "/ui/api/dashboard/historical_metrics"),
            ("GET", "/ui/api/dashboard/hitl_pending"),
            ("GET", "/ui/api/dashboard/import_errors"),
            ("GET", "/ui/api/dashboard/plugin_import_errors"),
            ("GET", "/ui/api/plugins"),
            ("GET", "/ui/api/detail/dag/ui_parity_healthy/asset_events"),
            (
                "GET",
                "/ui/api/dag_run/ui_parity_healthy/seed/upstream_asset_events",
            ),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/asset_events",
            ),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/links",
            ),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/logs/1",
            ),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/state_store",
            ),
            ("POST", "/ui/api/auth/token"),
        ] {
            assert!(team_native_route(method, path), "{method} {path}");
        }
    }

    #[test]
    fn team_graph_reads_are_allowlisted_only_as_get() {
        for (method, path) in [
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/dependencies",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/0/dependencies",
            ),
            ("GET", "/ui/api/assets/dependencies"),
            ("GET", "/ui/api/graph/structure/ui_parity_healthy"),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/dependencies",
            ),
        ] {
            assert!(team_native_route(method, path), "{method} {path}");
        }
        for (method, path) in [
            (
                "POST",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/dependencies",
            ),
            (
                "POST",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/0/dependencies",
            ),
            ("POST", "/ui/api/assets/dependencies"),
            ("POST", "/ui/api/graph/structure/ui_parity_healthy"),
            (
                "POST",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/dependencies",
            ),
            ("GET", "/ui/api/assets/dependencies/extra"),
        ] {
            assert!(!team_native_route(method, path), "{method} {path}");
        }
    }

    #[test]
    fn team_browse_ui_routes_are_allowlisted() {
        for (method, path) in [
            (
                "GET",
                "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/hitlDetails",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/-1/hitlDetails",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/-1/hitlDetails/tries/1",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/xcomEntries",
            ),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/xcomEntries/return_value",
            ),
            ("GET", "/api/v2/eventLogs"),
            ("GET", "/api/v2/eventLogs/1"),
            ("GET", "/ui/api/calendar/ui_parity_healthy/deadlines"),
            (
                "GET",
                "/ui/api/dag_run/ui_parity_healthy/seed/callbacks/00000000-0000-4000-8000-0000000000d2/logs",
            ),
            ("GET", "/ui/api/deadlines"),
            ("GET", "/ui/api/events"),
            ("GET", "/ui/api/required_actions"),
            ("GET", "/ui/api/required_actions/ui_parity_healthy/seed"),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/hitl",
            ),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/hitl_try",
            ),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/xcom_entries",
            ),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/xcom_entry",
            ),
            ("GET", "/ui/api/task_pages/hitl/ui_parity_healthy"),
            ("GET", "/ui/api/xcoms"),
            ("POST", "/ui/api/required_actions/respond"),
            ("POST", "/ui/api/task_instance/xcom/create"),
            ("POST", "/ui/api/task_instance/xcom/update"),
            ("POST", "/ui/api/task_instance/xcom/delete"),
        ] {
            assert!(team_native_route(method, path), "{method} {path}");
        }
        for (method, path) in [
            ("POST", "/api/v2/eventLogs"),
            (
                "POST",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/xcomEntries/return_value",
            ),
            (
                "POST",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/-1/hitlDetails",
            ),
            ("GET", "/ui/api/xcoms/extra"),
            ("GET", "/api/v2/eventLogs/1/extra"),
        ] {
            assert!(!team_native_route(method, path), "{method} {path}");
        }
    }

    #[test]
    fn team_native_routes_match_only_the_system_reads() {
        for (method, path) in [
            ("GET", "/api/v2/assets"),
            ("GET", "/api/v2/assets/events"),
            (
                "GET",
                "/api/v2/dags/ui_parity_healthy/dagRuns/seed/upstreamAssetEvents",
            ),
            ("GET", "/api/v2/dagBundles"),
            ("GET", "/api/v2/dagBundles/ui_parity"),
            ("GET", "/api/v2/dagBundles/ui_parity/files"),
            ("GET", "/ui/dagBundles/count"),
            ("GET", "/api/v2/dagStats"),
            ("GET", "/api/v2/importErrors"),
            ("GET", "/api/v2/importErrors/1"),
            ("GET", "/api/v2/jobs"),
            ("GET", "/api/v2/monitor/health"),
            ("GET", "/api/v2/plugins"),
        ] {
            assert!(team_native_route(method, path), "{method} {path}");
        }
        for (method, path) in [
            ("POST", "/api/v2/jobs"),
            ("GET", "/api/v2/providers"),
            ("GET", "/api/v2/plugins/importErrors"),
        ] {
            assert!(!team_native_route(method, path), "{method} {path}");
        }
    }

    #[tokio::test]
    async fn multi_team_health_stays_public_and_native() {
        use tower::ServiceExt;
        let original = echo_original("/").await;
        let app = build_app_with_auth(original, true, false, None, false);
        let request = Request::builder()
            .uri("/api/v2/monitor/health")
            .body(axum::body::Body::empty())
            .expect("request");
        let response = app.oneshot(request).await.expect("answer");
        assert_eq!(response.status(), 200);
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        assert_ne!(body.as_ref(), b"original GET /api/v2/monitor/health");
    }
    #[test]
    fn team_run_ui_routes_are_allowlisted() {
        for (method, path) in [
            ("GET", "/ui/api/backfills"),
            ("GET", "/ui/api/backfills/981001"),
            ("GET", "/ui/api/backfills/981001/dag_runs"),
            ("GET", "/ui/api/dag/ui_parity_healthy/runs"),
            ("GET", "/ui/api/dag_run/ui_parity_healthy/seed"),
            ("GET", "/ui/api/dag_run/ui_parity_healthy/seed/stats"),
            ("GET", "/ui/api/dag_runs"),
            (
                "GET",
                "/ui/api/dag_run/ui_parity_healthy/seed/upstream_asset_events",
            ),
            ("GET", "/ui/api/detail/dag/ui_parity_healthy/run/seed"),
            (
                "GET",
                "/ui/api/detail/dag/ui_parity_healthy/run/seed/task/extract/instance",
            ),
            (
                "GET",
                "/ui/api/detail/dag/ui_parity_healthy/run/seed/task/extract/mapped",
            ),
            ("GET", "/ui/api/detail/dag/ui_parity_healthy/runs"),
            ("GET", "/ui/api/detail/dag/ui_parity_healthy/task_instances"),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract",
            ),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/tries",
            ),
            (
                "GET",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract/try/1",
            ),
            ("GET", "/ui/api/task_instances"),
            (
                "GET",
                "/ui/api/task_pages/task_instances/ui_parity_healthy/seed",
            ),
            ("POST", "/ui/api/backfills"),
            ("POST", "/ui/api/backfills/dry_run"),
            ("PUT", "/ui/api/backfills/981001/pause"),
            ("PUT", "/ui/api/backfills/981001/unpause"),
            ("PUT", "/ui/api/backfills/981001/cancel"),
            ("POST", "/ui/api/dag_runs/patch"),
            ("POST", "/ui/api/dag_runs/bulk"),
            ("POST", "/ui/api/dag_runs/clear"),
            ("POST", "/ui/api/task_instances/patch"),
            ("POST", "/ui/api/task_instances/bulk"),
            ("POST", "/ui/api/task_instances/clear"),
        ] {
            assert!(team_native_route(method, path), "{method} {path}");
        }
        for (method, path) in [
            ("POST", "/ui/api/task_instances"),
            (
                "POST",
                "/ui/api/task_instance/ui_parity_healthy/seed/extract",
            ),
            (
                "POST",
                "/ui/api/dag_run/ui_parity_healthy/seed/upstream_asset_events",
            ),
        ] {
            assert!(!team_native_route(method, path), "{method} {path}");
        }
    }

    /// Selects the auth manager for this thread and restores it when the test ends, including on
    /// an assertion failure (test threads are reused).
    struct NativeAuth;

    impl NativeAuth {
        fn new(native: bool) -> Self {
            crate::auth::set_native_auth_manager_for_test(Some(native));
            Self
        }
    }

    impl Drop for NativeAuth {
        fn drop(&mut self) {
            crate::auth::set_native_auth_manager_for_test(None);
        }
    }

    async fn ask(app: Router, method: &str, path: &str) -> (u16, String) {
        ask_authorized(app, method, path, None).await
    }

    async fn ask_authorized(
        app: Router,
        method: &str,
        path: &str,
        authorization: Option<&str>,
    ) -> (u16, String) {
        use tower::ServiceExt;

        let mut request = Request::builder().method(method).uri(path);
        if let Some(value) = authorization {
            request = request.header(axum::http::header::AUTHORIZATION, value);
        }
        let request = request.body(axum::body::Body::empty()).expect("request");
        let response = app.oneshot(request).await.expect("answer");
        let status = response.status().as_u16();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    /// An original under `root` that answers every request with its method and path.
    async fn echo_original(root: &str) -> Original {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("address").port();
        let echo = Router::new().fallback(|req: Request| async move {
            format!("original {} {}", req.method(), req.uri().path())
        });
        tokio::spawn(async move { axum::serve(listener, echo).await });
        Original::stub(port, root)
    }

    #[tokio::test]
    async fn multi_team_sends_every_native_data_route_to_the_original() {
        let original = echo_original("/").await;
        for (method, path) in [
            ("GET", "/api/v2/dags"),
            ("GET", "/api/v2/dags/a/dagRuns/r/taskInstances"),
            ("GET", "/api/v2/pools"),
            ("POST", "/api/v2/variables"),
            ("PATCH", "/api/v2/connections/c"),
            ("DELETE", "/api/v2/pools/p"),
            ("PATCH", "/api/v2/dags/a"),
            ("POST", "/api/v2/dags/a/dagRuns"),
            ("DELETE", "/api/v2/dags/a/dagRuns/r"),
            ("POST", "/api/v2/dags/a/clearTaskInstances"),
            ("PUT", "/api/v2/parseDagFile/token"),
            ("POST", "/api/v2/backfills"),
            ("PUT", "/api/v2/backfills/1/pause"),
            ("GET", "/api/v2/eventLogs"),
            ("GET", "/api/v2/plugins"),
            ("GET", "/ui/auth/me"),
            ("POST", "/ui/auth/token"),
            ("POST", "/auth/token"),
            ("GET", "/ui/dags"),
        ] {
            for (rust_ui, simple_auth) in
                [(false, false), (true, false), (false, true), (true, true)]
            {
                let app = build_app_with_auth(original.clone(), true, rust_ui, None, simple_auth);
                assert_eq!(
                    ask(app, method, path).await,
                    (200, format!("original {method} {path}")),
                    "rust_ui={rust_ui} simple={simple_auth}"
                );
            }
        }
        // Owned pages stay on the React original unless rust UI + SimpleAuthManager open the gate.
        for (rust_ui, simple_auth, expected) in [
            (false, false, (200, "original GET /dags".to_string())),
            (true, false, (200, "original GET /dags".to_string())),
            (false, true, (200, "original GET /dags".to_string())),
            (true, true, (307, String::new())),
        ] {
            let app = build_app_with_auth(original.clone(), true, rust_ui, None, simple_auth);
            assert_eq!(
                ask(app, "GET", "/dags").await,
                expected,
                "rust_ui={rust_ui} simple={simple_auth}"
            );
        }
    }

    #[tokio::test]
    async fn non_simple_multi_team_hides_the_server_functions() {
        use tower::ServiceExt;
        let original = echo_original("/").await;
        for (method, path) in [
            ("GET", "/ui/api/dags"),
            ("GET", "/ui/api/grid/ti_summaries/a"),
            ("POST", "/ui/api/task_instances"),
        ] {
            let app = build_app_with_auth(original.clone(), true, true, None, false);
            let (status, _) = ask(app, method, path).await;
            assert_eq!(status, 404, "{method} {path}");
        }
        // A bridged UI write under Simple + multi_team reaches the REST route and answers 401.
        let previous = std::env::var_os("AIRFLOW__CORE__MULTI_TEAM");
        unsafe { std::env::set_var("AIRFLOW__CORE__MULTI_TEAM", "true") };
        for (method, path) in [
            ("POST", "/ui/api/pools"),
            ("POST", "/ui/api/dag_runs/bulk"),
            ("POST", "/ui/api/dag_runs/clear"),
            ("POST", "/ui/api/task_instances/bulk"),
            ("POST", "/ui/api/task_instances/clear"),
            ("PATCH", "/ui/api/variables/bulk"),
            ("POST", "/ui/api/connections/bulk_delete"),
        ] {
            let app = build_app_with_auth(original.clone(), true, true, None, true);
            let (status, body) = ask(app, method, path).await;
            assert_eq!(status, 401, "{method} {path}: {body}");
            assert!(body.contains("Not authenticated"), "{body}");
        }
        let app = build_app_with_auth(original, true, true, None, true);
        let request = Request::builder()
            .method("POST")
            .uri("/ui/api/pools")
            .header("sec-fetch-site", "cross-site")
            .body(axum::body::Body::empty())
            .expect("request");
        let response = app.oneshot(request).await.expect("answer");
        let cross_status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        match previous {
            Some(value) => unsafe { std::env::set_var("AIRFLOW__CORE__MULTI_TEAM", value) },
            None => unsafe { std::env::remove_var("AIRFLOW__CORE__MULTI_TEAM") },
        }
        assert_eq!(cross_status, 403);
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains(r#""message":"Forbidden""#), "{body}");
        assert!(body.contains(r#""code":403"#), "{body}");
    }

    #[tokio::test]
    async fn multi_team_also_guards_paths_under_the_base_url() {
        let original = echo_original("/airflow/").await;
        let app = crate::base_path::mount(
            build_app_with_auth(original, true, true, None, false),
            "/airflow/",
        );
        for path in ["/api/v2/dags", "/api/v2/version", "/ui/auth/me"] {
            let prefixed = format!("/airflow{path}");
            let answer = (200, format!("original GET {prefixed}"));
            assert_eq!(ask(app.clone(), "GET", &prefixed).await, answer);
            assert_eq!(ask(app.clone(), "GET", path).await, answer);
        }
        let (status, _) = ask(app, "GET", "/airflow/ui/api/dags").await;
        assert_eq!(status, 404);
    }

    #[tokio::test]
    async fn without_multi_team_the_native_routes_answer() {
        let app = build_app(echo_original("/").await, false, true);
        assert_eq!(
            ask(app, "GET", "/ui/auth/me").await,
            (401, r#"{"detail":"Not authenticated"}"#.to_string())
        );
    }

    #[tokio::test]
    async fn anonymous_clears_are_refused_before_any_fallback_check() {
        use tower::ServiceExt;

        // No database here: a fallback check that ran would answer 500.
        let app = build_app(echo_original("/").await, false, false);
        for (path, body) in [
            (
                "/api/v2/dags/a/clearTaskInstances",
                r#"{"dry_run":false,"dag_run_id":"r"}"#,
            ),
            ("/api/v2/dags/a/dagRuns/r/clear", r#"{"dry_run":false}"#),
            ("/api/v2/dags/a/clearDagRuns", r#"{"dry_run":false}"#),
            (
                "/api/v2/dags/a/clearPartitions",
                r#"{"dry_run":false,"partition_key":"k"}"#,
            ),
        ] {
            let request = Request::builder()
                .method("POST")
                .uri(path)
                .body(axum::body::Body::from(body))
                .expect("request");
            let response = app.clone().oneshot(request).await.expect("answer");
            assert_eq!(response.status(), 401, "{path}");
        }
    }

    #[tokio::test]
    async fn admin_bulk_writes_are_native_without_multi_team() {
        let app = build_app(echo_original("/").await, false, false);
        for path in ["/api/v2/pools", "/api/v2/variables", "/api/v2/connections"] {
            assert_eq!(
                ask(app.clone(), "PATCH", path).await,
                (401, r#"{"detail":"Not authenticated"}"#.to_string()),
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn dag_run_task_and_xcom_writes_are_native_without_multi_team() {
        let app = build_app(echo_original("/").await, false, false);
        let run = "/api/v2/dags/d/dagRuns/r";
        let ti = format!("{run}/taskInstances/t");
        // No bulk run/TI and asset event here: without a metadata child their hooks are unknown.
        for (method, path) in [
            ("PATCH", "/api/v2/dags".to_string()),
            ("PATCH", "/api/v2/dags/bulk".to_string()),
            ("DELETE", "/api/v2/dags/d".to_string()),
            ("DELETE", ti.clone()),
            ("PATCH", format!("{ti}/-1/hitlDetails")),
        ] {
            assert_eq!(
                ask(app.clone(), method, &path).await,
                (401, r#"{"detail":"Not authenticated"}"#.to_string()),
                "{method} {path}"
            );
        }
    }

    #[tokio::test]
    async fn writes_with_unknown_plugin_hooks_or_a_form_body_reach_the_original() {
        let app = build_app(echo_original("/").await, false, false);
        for (method, path) in [
            ("PATCH", "/api/v2/dags/d/dagRuns"),
            ("PATCH", "/api/v2/dags/d/dagRuns/r/taskInstances"),
            ("POST", "/api/v2/assets/events"),
        ] {
            assert_eq!(
                ask(app.clone(), method, path).await,
                (200, format!("original {method} {path}")),
                "{method} {path}"
            );
        }
        use tower::ServiceExt;
        let form = Request::builder()
            .method("PATCH")
            .uri("/api/v2/dags/bulk")
            .header(
                axum::http::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(axum::body::Body::empty())
            .expect("request");
        let response = app.oneshot(form).await.expect("answer");
        assert_eq!(response.status(), 200);
    }

    #[tokio::test]
    async fn custom_auth_manager_proxies_connection_admin_writes() {
        let _native = NativeAuth::new(false);
        let original = echo_original("/").await;
        let app = build_app(original, false, false);
        for (method, path) in [
            ("PATCH", "/api/v2/pools"),
            ("PATCH", "/api/v2/variables"),
            ("PATCH", "/api/v2/connections"),
            ("POST", "/api/v2/pools"),
            ("PATCH", "/api/v2/pools/p"),
            ("DELETE", "/api/v2/pools/p"),
            ("POST", "/api/v2/variables"),
            ("PATCH", "/api/v2/variables/v"),
            ("DELETE", "/api/v2/variables/v"),
            ("POST", "/api/v2/connections"),
            ("PATCH", "/api/v2/connections/c"),
            ("DELETE", "/api/v2/connections/c"),
        ] {
            assert_eq!(
                ask(app.clone(), method, path).await,
                (200, format!("original {method} {path}")),
                "{method} {path}"
            );
        }
    }

    /// Concrete path for a reference OpenAPI pattern: a parameter is `x`, a path converter `x/y`.
    fn concrete(pattern: &str) -> String {
        pattern
            .split('/')
            .map(|segment| {
                if !segment.starts_with('{') {
                    segment
                } else if segment.ends_with(":path}") {
                    "x/y"
                } else {
                    "x"
                }
            })
            .collect::<Vec<_>>()
            .join("/")
    }

    #[test]
    fn a_custom_auth_manager_only_leaves_the_documented_exceptions_native() {
        // Every API route the reference registers: only the two public ones stay native.
        for pattern in crate::api_routes::PATHS {
            let path = concrete(pattern);
            let expected = matches!(path.as_str(), "/api/v2/monitor/health" | "/api/v2/version");
            assert_eq!(custom_auth_native(&path, false), expected, "{path}");
        }
        // Every React UI BFF path, plus the auth pages and the Rust UI server functions.
        for pattern in airflow_ui::UI_API_PATTERNS {
            assert!(
                !custom_auth_native(&format!("/ui/{}", concrete(pattern)), false),
                "{pattern}"
            );
        }
        for path in [
            "/ui/api",
            "/ui/api/dags",
            "/ui/api/auth/token",
            "/ui/auth",
            "/ui/auth/me",
            "/ui/auth/token",
        ] {
            assert!(!custom_auth_native(path, false), "{path}");
        }
        // The shell, static files, the Execution API and the public endpoints do not read it.
        for path in [
            "/ui",
            "/ui/home",
            "/static/index.html",
            "/static/rust-ui/app.js",
            "/execution",
            "/execution/task-instances/1/run",
            "/api/v2/monitor/health",
            "/api/v2/version",
        ] {
            assert!(custom_auth_native(path, false), "{path}");
        }
        // With the Rust UI selected even its shell and pages proxy; the rest is unchanged.
        for path in ["/ui", "/ui/home"] {
            assert!(!custom_auth_native(path, true), "{path}");
        }
        assert!(custom_auth_native("/static/index.html", true));
        assert!(custom_auth_native("/execution/health", true));
    }

    #[tokio::test]
    async fn a_custom_auth_manager_proxies_every_native_route() {
        let _native = NativeAuth::new(false);
        let original = echo_original("/").await;
        let app = build_app_with_auth(original, false, false, None, false);
        for (method, path) in [
            ("GET", "/api/v2/dags"),
            ("GET", "/api/v2/dags/a/dagVersions/diff"),
            (
                "GET",
                "/api/v2/dags/a/dagRuns/r/taskInstances/t/dependencies",
            ),
            ("POST", "/api/v2/backfills"),
            ("POST", "/api/v2/dags/a/dagRuns"),
            ("PATCH", "/api/v2/dags/a/dagRuns/r"),
            ("PATCH", "/api/v2/dags/a/dagRuns/r/taskInstances/t"),
            ("POST", "/api/v2/variables"),
            ("PATCH", "/api/v2/connections"),
            ("GET", "/ui/dags"),
            ("GET", "/ui/auth/me"),
            ("POST", "/ui/auth/token"),
            ("POST", "/auth/token"),
            ("GET", "/auth/login/"),
            ("GET", "/ui/api/dags"),
        ] {
            assert_eq!(
                ask(app.clone(), method, path).await,
                (200, format!("original {method} {path}")),
                "{method} {path}"
            );
        }
        // The public endpoint stays native.
        let (status, body) = ask(app, "GET", "/api/v2/version").await;
        assert_eq!(status, 200);
        assert!(!body.starts_with("original "), "{body}");
    }

    #[tokio::test]
    async fn a_custom_auth_manager_without_the_original_answers_an_error() {
        let _native = NativeAuth::new(false);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("address").port();
        drop(listener);
        let app = build_app_with_auth(Original::stub(port, "/"), false, false, None, false);
        let (status, body) = ask(app, "GET", "/api/v2/dags").await;
        assert_eq!(status, 502, "{body}");
    }

    #[tokio::test]
    async fn a_custom_auth_manager_keeps_its_token_cookie() {
        let _native = NativeAuth::new(false);
        use tower::ServiceExt;
        let app = build_app_with_auth(echo_original("/").await, false, false, None, false);
        let request = Request::builder()
            .uri("/api/v2/dags")
            .header(axum::http::header::COOKIE, "_token=the-custom-managers")
            .body(axum::body::Body::empty())
            .expect("request");
        let response = app.oneshot(request).await.expect("answer");
        assert_eq!(response.status(), 200);
        assert!(
            response
                .headers()
                .get_all(axum::http::header::SET_COOKIE)
                .iter()
                .next()
                .is_none(),
            "the custom manager's cookie must not be cleared"
        );
    }

    #[tokio::test]
    async fn simple_and_fab_routes_stay_native() {
        let _native = NativeAuth::new(true);
        let original = echo_original("/").await;
        for simple_auth in [true, false] {
            let app = build_app_with_auth(original.clone(), false, false, None, simple_auth);
            for path in ["/ui/auth/me", "/api/v2/dags"] {
                let (status, body) = ask(app.clone(), "GET", path).await;
                assert!(
                    matches!(status, 401 | 403),
                    "simple={simple_auth} {path}: {status} {body}"
                );
                assert!(
                    !body.starts_with("original "),
                    "simple={simple_auth} {path} reached the original"
                );
            }
        }
    }

    #[tokio::test]
    async fn bad_credentials_are_refused_before_readable_dag_prechecks() {
        let original = echo_original("/").await;
        let app = build_app(original, false, false);
        for path in [
            "/api/v2/assets",
            "/api/v2/assets/events",
            "/api/v2/backfills?dag_id=d",
            "/api/v2/dagBundles",
            "/api/v2/dags",
            "/api/v2/dags/~/dagRuns",
            "/api/v2/dags/~/dagVersions",
            "/api/v2/dags/~/dagRuns/r/taskInstances",
            "/api/v2/dags/~/dagRuns/r/taskInstances/t/xcomEntries",
            "/api/v2/dags/~/dagRuns/r/hitlDetails",
            "/api/v2/dags/d/dagRuns",
            "/api/v2/dags/d/dagRuns?cursor=x",
            "/api/v2/dags/d/dagRuns/r/taskInstances?cursor=x",
            "/api/v2/dags/d/dagRuns/r/taskInstances/t/xcomEntries?exclude_internal_keys=true",
            "/api/v2/dags/d/dagRuns/r/upstreamAssetEvents",
            "/api/v2/dagSources/d",
            "/api/v2/dagStats",
            "/api/v2/dagTags",
            "/api/v2/dagWarnings",
            "/api/v2/eventLogs",
            "/api/v2/eventLogs/1",
            "/api/v2/importErrors",
            "/api/v2/importErrors/1",
        ] {
            assert_eq!(
                ask(app.clone(), "GET", path).await,
                (401, r#"{"detail":"Not authenticated"}"#.to_string()),
                "missing credential: {path}"
            );
            let (status, body) =
                ask_authorized(app.clone(), "GET", path, Some("Bearer not.a.token")).await;
            assert!(
                matches!(status, 401 | 403),
                "garbage credential on {path}: {status}"
            );
            assert!(
                !body.starts_with("original "),
                "garbage credential on {path} reached the original"
            );
        }
    }

    fn execution_stub() -> Router {
        Router::new().route("/execution/health", get(|| async { "native execution" }))
    }

    #[tokio::test]
    async fn execution_routes_merge_before_the_fallback() {
        let original = echo_original("/").await;
        let app = build_app_with(original, false, false, Some(execution_stub()));
        assert_eq!(
            ask(app.clone(), "GET", "/execution/health").await,
            (200, "native execution".to_string())
        );
        assert_eq!(
            ask(app, "GET", "/execution/unknown").await,
            (200, "original GET /execution/unknown".to_string())
        );
    }

    #[tokio::test]
    async fn multi_team_keeps_execution_on_the_original() {
        let original = echo_original("/").await;
        for simple_auth in [false, true] {
            let app = build_app_with_auth(
                original.clone(),
                true,
                false,
                Some(execution_stub()),
                simple_auth,
            );
            assert_eq!(
                ask(app, "GET", "/execution/health").await,
                (200, "original GET /execution/health".to_string()),
                "simple_auth={simple_auth}"
            );
        }
    }

    #[tokio::test]
    async fn simple_multi_team_serves_the_owned_surfaces_and_server_functions() {
        let original = echo_original("/").await;
        let app = build_app_with_auth(original.clone(), true, true, None, true);
        // An allowlisted server function reaches Dioxus and enforces authentication itself.
        let (status, body) = ask(app.clone(), "GET", "/ui/api/config").await;
        assert_eq!(status, 401, "{body}");
        assert!(body.contains("Not authenticated"), "{body}");
        let (status, body) = ask(app.clone(), "GET", "/ui/api/teams").await;
        assert_ne!(status, 404, "{body}");
        // Unknown server functions stay hidden.
        assert_eq!(ask(app.clone(), "GET", "/ui/api/nope").await.0, 404);
        // `/ui/api/auth/token` is a Dioxus route, it answers its own auth failure.
        use tower::ServiceExt;
        let request = Request::builder()
            .method("POST")
            .uri("/ui/api/auth/token")
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(r#"{"token_type":"api"}"#))
            .expect("request");
        let response = app.clone().oneshot(request).await.expect("answer");
        let status = response.status().as_u16();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        assert_eq!(status, 401, "{}", String::from_utf8_lossy(&body));
        // Owned page load without a session redirects to login (the gate is open).
        let (status, body) = ask(app.clone(), "GET", "/dags").await;
        assert_eq!(status, 307, "{body}");
        // Non-allowlisted REST data, execution and React auth routes stay on the original.
        for (method, path) in [
            ("GET", "/api/v2/config"),
            ("GET", "/api/v2/assets"),
            ("GET", "/ui/auth/me"),
            ("POST", "/ui/auth/token"),
            ("GET", "/ui/dags"),
        ] {
            assert_eq!(
                ask(app.clone(), method, path).await,
                (200, format!("original {method} {path}")),
                "{method} {path}"
            );
        }
        // The Simple login routes are the only auth POSTs taken off the original.
        assert!(simple_login_route("POST", "/auth/token"));
        assert!(simple_login_route("POST", "/auth/token/cli"));
        assert!(!simple_login_route("GET", "/auth/token"));
        assert!(!simple_login_route("POST", "/ui/auth/token"));
        // A non-Simple manager keeps the old path: pages, data and server functions stay hidden.
        let fab = build_app_with_auth(original, true, true, None, false);
        assert_eq!(
            ask(fab.clone(), "GET", "/dags").await,
            (200, "original GET /dags".to_string())
        );
        assert_eq!(ask(fab.clone(), "GET", "/ui/api/config").await.0, 404);
    }

    #[tokio::test]
    async fn execution_is_mounted_below_the_base_path() {
        let original = echo_original("/airflow/").await;
        let app = crate::base_path::mount(
            build_app_with(original, false, false, Some(execution_stub())),
            "/airflow/",
        );
        assert_eq!(
            ask(app.clone(), "GET", "/airflow/execution/health").await,
            (200, "native execution".to_string())
        );
        assert_eq!(
            ask(app, "GET", "/execution/health").await,
            (200, "native execution".to_string())
        );
    }

    #[test]
    fn the_front_door_router_builds() {
        // Catches a conflicting route (the two `/static` catch-alls) or a bad wildcard before
        // the binary starts.
        let _ = router();
    }

    #[test]
    fn the_ui_crate_registers_its_server_functions() {
        // `/ui/api/*` is only dispatched when the function is registered; inventory must reach
        // the api-server binary through the dependency.
        assert!(::airflow_ui::server::is_server_fn(
            &axum::http::Method::GET,
            "/ui/api/health"
        ));
    }

    #[tokio::test]
    async fn failed_loop_check_answers_5xx_instead_of_running_native() {
        let err = ::airflow_dags::ApiError::Internal("loop check failed".to_string());
        let response = checked_proxy_needed(Err(err))
            .await
            .expect_err("an error must fail closed");
        assert_eq!(response.status(), 500);
        assert!(!checked_proxy_needed(Ok(false)).await.expect("native"));
        assert!(checked_proxy_needed(Ok(true)).await.expect("proxy"));
    }
}
