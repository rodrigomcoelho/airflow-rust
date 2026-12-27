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
mod fab_login;
pub mod permissions;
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

/// The PATCH routes that can prepare a downstream attempt: an unsupported `executor_config`
/// encoding goes to the reference server before anything is written.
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
    if admitted
        && let Some(dag_id) = params.get("dag_id")
        && ::airflow_dags::dag_has_unsupported_executor_config(dag_id).await
    {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(route, params, req).await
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
    Router::new()
        .route("/ui", get(route_59).fallback(original::proxy))
        .route("/ui/teams", get(route_ui_teams).fallback(original::proxy))
        .route(
            "/ui/dashboard/dag_stats",
            get(route_ui_dashboard_dag_stats).fallback(original::proxy),
        )
        .route(
            "/ui/dashboard/historical_metrics_data",
            get(route_ui_dashboard_historical_metrics).fallback(original::proxy),
        )
        .route(
            "/ui/dagBundles/count",
            get(route_ui_dag_bundles_count).fallback(original::proxy),
        )
        .route("/ui/{*path}", get(route_60).fallback(original::proxy))
        .route("/ui/api/{*path}", any(route_111))
        .route("/static/{*path}", get(route_61).fallback(original::proxy))
        .route("/static/rust-ui/{*path}", get(route_112).fallback(original::proxy))
        .route("/auth/login", any(route_fab_login_no_slash))
        .route(
            "/auth/login/",
            get(route_fab_login)
                .post(route_fab_login)
                .fallback(original::proxy),
        )
        .route("/auth/logout", get(route_fab_logout).fallback(original::proxy))
        .route(
            "/auth/logout/",
            get(route_fab_logout_slash).fallback(original::proxy),
        )
        .route(
            "/auth/static/{*path}",
            get(route_fab_static).fallback(original::proxy),
        )
        .route("/auth/", get(route_fab_index).fallback(original::proxy))
        .route("/auth/token", get(route_114).post(route_51).fallback(original::proxy))
        .route("/auth/token/cli", post(route_115).fallback(original::proxy))
        .route("/auth/token/login", get(route_116).fallback(original::proxy))
        .route("/ui/auth/me", get(route_57).fallback(original::proxy))
        .route("/ui/auth/token", post(route_58).fallback(original::proxy))
        .route("/api/v2/auth/login", get(route_52).fallback(original::proxy))
        .route("/api/v2/auth/logout", get(route_53).fallback(original::proxy))
        .route("/api/v2/assets", get(route_33).fallback(original::proxy))
        .route("/api/v2/plugins", get(route_104).fallback(original::proxy))
        .route(
            "/api/v2/plugins/importErrors",
            get(route_plugins_import_errors).fallback(original::proxy),
        )
        .route("/api/v2/providers", get(route_105).fallback(original::proxy))
        .route(
            "/api/v2/backfills",
            get(route_38).post(route_102).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/dry_run",
            post(route_103).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}",
            get(route_94).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}/dag_runs",
            get(route_95).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}/pause",
            put(route_96).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}/unpause",
            put(route_97).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}/cancel",
            put(route_98).fallback(original::proxy),
        )
        .route("/api/v2/assets/aliases", get(route_34).fallback(original::proxy))
        .route("/api/v2/assets/aliases/{asset_alias_id}", get(route_35).fallback(original::proxy))
        .route("/api/v2/assets/{asset_id}", get(route_36).fallback(original::proxy))
        .route(
            "/api/v2/assets/{asset_id}/queuedEvents",
            get(route_37)
                .delete(route_queued_asset_delete)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/assets/queuedEvents",
            get(route_queued_dag_events)
                .delete(route_queued_dag_events_delete)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents",
            get(route_queued_dag_asset_events)
                .delete(route_queued_dag_asset_events_delete)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/events",
            get(route_89)
                .post(route_asset_events_create)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents",
            get(route_88).fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/{asset_id}/materialize",
            post(route_86).fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/{asset_id}/state-store",
            get(route_80).delete(route_81).fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/{asset_id}/state-store/{*key}",
            get(route_82)
                .put(route_83)
                .delete(route_84)
                .fallback(original::proxy),
        )
        .route("/api/v2/config", get(route_2).fallback(original::proxy))
        .route("/api/v2/config/section/{section}/option/{option}", get(route_3).fallback(original::proxy))
        .route(
            "/api/v2/connections",
            get(route_29)
                .post(route_46)
                .patch(route_bulk_connections)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/connections/test",
            get(route_47)
                .post(route_conn_test)
                .patch(route_50)
                .delete(route_48)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/connections/{*connection_id}",
            get(route_47).patch(route_50).delete(route_48).fallback(original::proxy),
        )
        .route(
            "/api/v2/pools/{pool_name}",
            get(route_39).patch(route_49).delete(route_41).fallback(original::proxy),
        )
        .route("/api/v2/dagBundles", get(route_26).fallback(original::proxy))
        .route(
            "/api/v2/dagBundles/{bundle_name}",
            get(route_dag_bundle).fallback(original::proxy),
        )
        .route(
            "/api/v2/dagBundles/{bundle_name}/files",
            get(route_dag_bundle_files).fallback(original::proxy),
        )
        .route("/api/v2/dagSources/{dag_id}", get(route_4).fallback(original::proxy))
        .route("/api/v2/dagStats", get(route_8).fallback(original::proxy))
        .route("/api/v2/dagTags", get(route_25).fallback(original::proxy))
        .route("/api/v2/dagWarnings", get(route_62).fallback(original::proxy))
        .route(
            "/api/v2/dags",
            get(route_21)
                .patch(route_patch_dags)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/bulk",
            patch(route_bulk_dags).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/favorite",
            post(route_63).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/unfavorite",
            post(route_64).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}",
            get(route_22)
                .patch(route_23)
                .delete(route_delete_dag)
                .fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/clearTaskInstances", post(route_24).fallback(original::proxy))
        .route(
            "/api/v2/dags/{dag_id}/clearDagRuns",
            post(route_93).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/clearPartitions",
            post(route_99).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns",
            get(route_15)
                .post(route_16)
                .patch(route_bulk_dag_runs)
                .fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}", get(route_17).patch(route_18).delete(route_65).fallback(original::proxy))
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait",
            get(route_108).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear",
            post(route_92).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
            get(route_67).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            get(route_68)
                .patch(route_hitl_patch)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}",
            get(route_69).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
            get(route_70).delete(route_71).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            get(route_72)
                .put(route_73)
                .patch(route_74)
                .delete(route_75)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/parseDagFile/{file_token}",
            put(route_85).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped",
            get(route_87).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies",
            get(route_78).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies",
            get(route_79).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
            get(route_76).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}",
            get(route_77).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
            get(route_9)
                .patch(route_bulk_task_instances)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
            get(route_10)
                .patch(route_13)
                .delete(route_delete_ti)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
            get(route_117).patch(route_118).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries",
            get(route_119).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries/{task_try_number}",
            get(route_120).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}",
            patch(route_109).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run",
            patch(route_110).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run",
            patch(route_106).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run",
            patch(route_107).fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries", get(route_11).fallback(original::proxy))
        .route("/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}", get(route_12).fallback(original::proxy))
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
            get(route_14)
                .post(route_xcom_post)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
            get(route_66)
                .patch(route_xcom_patch)
                .delete(route_xcom_delete)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links",
            get(route_101).fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/dagVersions", get(route_19).fallback(original::proxy))
        .route(
            "/api/v2/dags/{dag_id}/dagVersions/diff",
            get(route_100).fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/dagVersions/{version_number}", get(route_20).fallback(original::proxy))
        .route("/api/v2/dags/{dag_id}/details", get(route_7).fallback(original::proxy))
        .route("/api/v2/dags/{dag_id}/tasks", get(route_5).fallback(original::proxy))
        .route("/api/v2/dags/{dag_id}/tasks/{task_id}", get(route_6).fallback(original::proxy))
        .route("/api/v2/eventLogs", get(route_31).fallback(original::proxy))
        .route("/api/v2/importErrors", get(route_30).fallback(original::proxy))
        .route(
            "/api/v2/importErrors/{import_error_id}",
            get(route_90).fallback(original::proxy),
        )
        .route(
            "/api/v2/eventLogs/{event_log_id}",
            get(route_91).fallback(original::proxy),
        )
        .route("/api/v2/jobs", get(route_32).fallback(original::proxy))
        .route("/api/v2/monitor/health", get(route_1).fallback(original::proxy))
        .route(
            "/api/v2/pools",
            get(route_27)
                .post(route_40)
                .patch(route_bulk_pools)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/variables",
            get(route_28)
                .post(route_43)
                .patch(route_bulk_variables)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/variables/{*variable_key}",
            get(route_42).patch(route_44).delete(route_45).fallback(original::proxy),
        )
        .route("/api/v2/version", get(route_0).fallback(original::proxy))
        .fallback(route_113)
}

async fn route_0(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_VERSION") {
        return original::proxy(State(original), req).await;
    }
    airflow_version::handle("GET /api/v2/version", HashMap::new(), req).await
}

async fn route_1(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DB") {
        return original::proxy(State(original), req).await;
    }
    airflow_db::handle("GET /api/v2/monitor/health", HashMap::new(), req).await
}

async fn route_2(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONFIG") || airflow_api_core::config::expose_config() {
        return original::proxy(State(original), req).await;
    }
    airflow_config::handle("GET /api/v2/config", HashMap::new(), req).await
}

async fn route_3(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONFIG") || airflow_api_core::config::expose_config() {
        return original::proxy(State(original), req).await;
    }
    airflow_config::handle(
        "GET /api/v2/config/section/{section}/option/{option}",
        path_params(
            "/api/v2/config/section/{section}/option/{option}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_4(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    // One source file can define Dags the caller cannot read; the reference redacts it unless the
    // file's Dag set is a subset of the caller's readable Dags (`dag_sources.py:96-107`).
    airflow_dags::handle(
        "GET /api/v2/dagSources/{dag_id}",
        path_params("/api/v2/dagSources/{dag_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_5(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/tasks",
        path_params("/api/v2/dags/{dag_id}/tasks", req.uri().path()),
        req,
    )
    .await
}

async fn route_6(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/tasks/{task_id}",
        path_params("/api/v2/dags/{dag_id}/tasks/{task_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_7(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/details",
        path_params("/api/v2/dags/{dag_id}/details", req.uri().path()),
        req,
    )
    .await
}

async fn route_8(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle("GET /api/v2/dagStats", HashMap::new(), req).await
}

async fn route_9(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
        req.uri().path(),
    );
    dags_or_proxy(
        original,
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
        params,
        req,
    )
    .await
}

async fn route_10(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_11(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_12(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_13(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_14(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
        req.uri().path(),
    );
    dags_or_proxy(
        original,
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
        params,
        req,
    )
    .await
}

async fn route_15(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/dagRuns", req.uri().path());
    dags_or_proxy(original, "GET /api/v2/dags/{dag_id}/dagRuns", params, req).await
}

async fn route_16(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/dagRuns", req.uri().path());
    let route = "POST /api/v2/dags/{dag_id}/dagRuns";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    if admitted
        && let Some(dag_id) = params.get("dag_id")
        && ::airflow_dags::dag_has_unsupported_executor_config(dag_id).await
    {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(route, params, req).await
}

async fn route_17(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_18(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_19(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/dagVersions", req.uri().path());
    dags_or_proxy(
        original,
        "GET /api/v2/dags/{dag_id}/dagVersions",
        params,
        req,
    )
    .await
}

async fn route_20(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagVersions/{version_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagVersions/{version_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_21(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle("GET /api/v2/dags", HashMap::new(), req).await
}

async fn route_22(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}",
        path_params("/api/v2/dags/{dag_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_23(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}",
        path_params("/api/v2/dags/{dag_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_24(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/clearTaskInstances", req.uri().path());
    let route = "POST /api/v2/dags/{dag_id}/clearTaskInstances";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"body too large"}"#,
            )
                .into_response();
        }
    };
    if admitted && let Some(dag_id) = params.get("dag_id") {
        match checked_proxy_needed(
            ::airflow_dags::clear_task_instances_needs_proxy(dag_id, &bytes).await,
        )
        .await
        {
            Ok(true) => return original::proxy(State(original), rebuild(&parts, bytes)).await,
            Ok(false) => {}
            Err(response) => return response,
        }
    }
    airflow_dags::handle(route, params, rebuild(&parts, bytes)).await
}

async fn route_25(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle("GET /api/v2/dagTags", HashMap::new(), req).await
}

async fn route_26(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    system::dag_bundles_list(original, req).await
}

async fn route_dag_bundle(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let bundle_name = path_params("/api/v2/dagBundles/{bundle_name}", req.uri().path())
        .remove("bundle_name")
        .unwrap_or_default();
    system::dag_bundle(original, bundle_name, req).await
}

async fn route_dag_bundle_files(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let bundle_name = path_params("/api/v2/dagBundles/{bundle_name}/files", req.uri().path())
        .remove("bundle_name")
        .unwrap_or_default();
    system::dag_bundle_files(original, bundle_name, req).await
}

async fn route_27(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle("GET /api/v2/pools", HashMap::new(), req).await
}

async fn route_28(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle("GET /api/v2/variables", HashMap::new(), req).await
}

async fn route_29(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle("GET /api/v2/connections", HashMap::new(), req).await
}

async fn route_30(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle("GET /api/v2/importErrors", HashMap::new(), req).await
}

async fn route_31(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle("GET /api/v2/eventLogs", HashMap::new(), req).await
}

async fn route_32(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle("GET /api/v2/jobs", HashMap::new(), req).await
}

async fn route_33(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle("GET /api/v2/assets", HashMap::new(), req).await
}

async fn route_34(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle("GET /api/v2/assets/aliases", HashMap::new(), req).await
}

async fn route_35(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/aliases/{asset_alias_id}",
        path_params("/api/v2/assets/aliases/{asset_alias_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_36(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/{asset_id}",
        path_params("/api/v2/assets/{asset_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_37(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/{asset_id}/queuedEvents",
        path_params("/api/v2/assets/{asset_id}/queuedEvents", req.uri().path()),
        req,
    )
    .await
}

async fn queued_events_handle(original: Original, route: &'static str, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    let path = route.split_once(' ').map_or(route, |(_, path)| path);
    airflow_assets::handle(route, path_params(path, req.uri().path()), req).await
}

async fn route_queued_asset_delete(State(original): State<Original>, req: Request) -> Response {
    queued_events_handle(
        original,
        "DELETE /api/v2/assets/{asset_id}/queuedEvents",
        req,
    )
    .await
}

async fn route_queued_dag_events(State(original): State<Original>, req: Request) -> Response {
    queued_events_handle(
        original,
        "GET /api/v2/dags/{dag_id}/assets/queuedEvents",
        req,
    )
    .await
}

async fn route_queued_dag_events_delete(
    State(original): State<Original>,
    req: Request,
) -> Response {
    queued_events_handle(
        original,
        "DELETE /api/v2/dags/{dag_id}/assets/queuedEvents",
        req,
    )
    .await
}

async fn route_queued_dag_asset_events(State(original): State<Original>, req: Request) -> Response {
    queued_events_handle(
        original,
        "GET /api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents",
        req,
    )
    .await
}

async fn route_queued_dag_asset_events_delete(
    State(original): State<Original>,
    req: Request,
) -> Response {
    queued_events_handle(
        original,
        "DELETE /api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents",
        req,
    )
    .await
}

async fn route_38(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle("GET /api/v2/backfills", HashMap::new(), req).await
}

async fn route_39(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle(
        "GET /api/v2/pools/{pool_name}",
        path_params("/api/v2/pools/{pool_name}", req.uri().path()),
        req,
    )
    .await
}

async fn route_40(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_write("POST /api/v2/pools", HashMap::new(), req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_41(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/pools/{pool_name}", req.uri().path());
    match airflow_conn::handle_write("DELETE /api/v2/pools/{pool_name}", params, req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_42(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/variables/{*variable_key}", req.uri().path());
    airflow_conn::handle("GET /api/v2/variables/{*variable_key}", params, req).await
}

async fn route_43(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_write("POST /api/v2/variables", HashMap::new(), req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_44(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/variables/{*variable_key}", req.uri().path());
    match airflow_conn::handle_write("PATCH /api/v2/variables/{*variable_key}", params, req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_45(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/variables/{*variable_key}", req.uri().path());
    match airflow_conn::handle_write("DELETE /api/v2/variables/{*variable_key}", params, req).await
    {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_46(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_write("POST /api/v2/connections", HashMap::new(), req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_conn_test(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_test_connection(req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_47(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/connections/{*connection_id}", req.uri().path());
    airflow_conn::handle("GET /api/v2/connections/{*connection_id}", params, req).await
}

async fn route_48(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/connections/{*connection_id}", req.uri().path());
    match airflow_conn::handle_write("DELETE /api/v2/connections/{*connection_id}", params, req)
        .await
    {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_49(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/pools/{pool_name}", req.uri().path());
    match airflow_conn::handle_write("PATCH /api/v2/pools/{pool_name}", params, req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_50(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/connections/{*connection_id}", req.uri().path());
    match airflow_conn::handle_write("PATCH /api/v2/connections/{*connection_id}", params, req)
        .await
    {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_fab_login(State(original): State<Original>, req: Request) -> Response {
    fab_login::handle_login(original, req).await
}

async fn route_fab_login_no_slash(State(original): State<Original>, req: Request) -> Response {
    fab_login::handle_login_no_slash(original, req).await
}

async fn route_fab_logout(State(original): State<Original>, req: Request) -> Response {
    fab_login::handle_logout(original, req).await
}

async fn route_fab_logout_slash(State(original): State<Original>, req: Request) -> Response {
    fab_login::handle_logout_slash(original, req).await
}

async fn route_fab_static(State(original): State<Original>, req: Request) -> Response {
    fab_login::handle_static(original, req).await
}

async fn route_fab_index(State(original): State<Original>, req: Request) -> Response {
    fab_login::handle_index(original, req).await
}

async fn route_51(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    if ::airflow_auth::simple::enabled() {
        return simple_auth::handle_token(original, req, false).await;
    }
    airflow_fab::handle_login(original, req).await
}

/// The three routes below are `SimpleAuthManager`'s; another manager's belong to the original.
fn simple_auth_native() -> bool {
    ::airflow_auth::simple::enabled() && !sent_to_original("AIRFLOW_FAB")
}

async fn route_114(State(original): State<Original>, req: Request) -> Response {
    if !simple_auth_native() {
        return original::proxy(State(original), req).await;
    }
    simple_auth::handle_all_admins_token()
}

async fn route_115(State(original): State<Original>, req: Request) -> Response {
    if !simple_auth_native() {
        return original::proxy(State(original), req).await;
    }
    simple_auth::handle_token(original, req, true).await
}

async fn route_116(State(original): State<Original>, req: Request) -> Response {
    if !simple_auth_native() {
        return original::proxy(State(original), req).await;
    }
    simple_auth::handle_all_admins_login(&req)
}

async fn route_117(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_118(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_119(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_120(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries/{task_try_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries/{task_try_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_52(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    airflow_fab::handle_api_login(req).await
}

async fn route_53(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    airflow_fab::handle_api_logout(req).await
}

async fn route_57(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    airflow_fab::handle_me(req).await
}

async fn route_58(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    airflow_fab::handle_ui_token(req).await
}

async fn route_59(State(original): State<Original>, req: Request) -> Response {
    airflow_ui::ui_or_proxy(original, req).await
}

async fn route_ui_teams(State(original): State<Original>, req: Request) -> Response {
    teams::handle_teams(original, req).await
}

async fn route_ui_dashboard_dag_stats(State(original): State<Original>, req: Request) -> Response {
    system::dashboard_dag_stats(original, req).await
}

async fn route_ui_dashboard_historical_metrics(
    State(original): State<Original>,
    req: Request,
) -> Response {
    system::dashboard_historical_metrics(original, req).await
}

async fn route_ui_dag_bundles_count(req: Request) -> Response {
    system::dag_bundles_count(req).await
}

async fn route_60(State(original): State<Original>, req: Request) -> Response {
    // Upstream registers its UI API router before the SPA catch-all, so an API path must never
    // get `index.html`; the front door proxies those to the fallback and only unmatched paths
    // get the shell.
    let path = path_params("/ui/{*path}", req.uri().path())
        .remove("path")
        .unwrap_or_default();
    if airflow_ui::api_path(&path) {
        return original::proxy(State(original), req).await;
    }
    airflow_ui::ui_or_proxy(original, req).await
}

async fn route_61(State(original): State<Original>, req: Request) -> Response {
    let path = path_params("/static/{*path}", req.uri().path())
        .remove("path")
        .unwrap_or_default();
    airflow_ui::static_or_proxy(original, path, req).await
}

async fn route_111(State(original): State<Original>, req: Request) -> Response {
    match ui_writes::dispatch(original.clone(), req).await {
        Ok(response) => response,
        Err(req) => airflow_ui::ui_api_or_react(original, *req).await,
    }
}

/// A write the native handler must not take: the unit is switched off, or the body is not JSON and
/// FastAPI's answer to it is left to the original.
fn write_needs_original(unit: &str, req: &Request) -> bool {
    sent_to_original(unit) || !airflow_conn::is_json_content_type(req.headers())
}

/// The reference runs plugin listeners inside state patches and asset events; the port does not.
async fn has_write_hooks() -> bool {
    ::airflow_dags::metadata::api_write_hooks().await
}

async fn route_bulk_dags(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) {
        return original::proxy(State(original), req).await;
    }
    airflow_dags_bulk::handle_bulk_dags(req).await
}

async fn route_patch_dags(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) {
        return original::proxy(State(original), req).await;
    }
    airflow_dags_bulk::handle_patch_dags(req).await
}

async fn route_bulk_dag_runs(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) || has_write_hooks().await {
        return original::proxy(State(original), req).await;
    }
    airflow_dags_bulk::handle_bulk_dag_runs(req).await
}

async fn route_bulk_task_instances(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) || has_write_hooks().await {
        return original::proxy(State(original), req).await;
    }
    match airflow_dags_bulk::unsupported_bulk_task_instances(req).await {
        Ok(req) => airflow_dags_bulk::handle_bulk_task_instances(req).await,
        Err(req) => original::proxy(State(original), *req).await,
    }
}

async fn route_bulk_pools(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_bulk_write("PATCH /api/v2/pools", req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_bulk_variables(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_bulk_write("PATCH /api/v2/variables", req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_bulk_connections(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_bulk_write("PATCH /api/v2/connections", req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_delete_dag(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}",
        path_params("/api/v2/dags/{dag_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_delete_ti(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_asset_events_create(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_ASSETS", &req) || has_write_hooks().await {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle("POST /api/v2/assets/events", HashMap::new(), req).await
}

async fn route_112(State(original): State<Original>, req: Request) -> Response {
    let path = path_params("/static/rust-ui/{*path}", req.uri().path())
        .remove("path")
        .unwrap_or_default();
    airflow_ui::dioxus_asset_or_react(original, path, req).await
}

/// The global fallback: the Dioxus UI only for an owned page prefix, the original for
/// everything else. UI page URLs reach this handler because they are not `/api/v2` routes.
async fn route_113(State(original): State<Original>, req: Request) -> Response {
    airflow_ui::page_or_proxy(original, req).await
}

async fn route_62(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle("GET /api/v2/dagWarnings", HashMap::new(), req).await
}

async fn route_63(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/favorite", req.uri().path());
    airflow_dags::handle("POST /api/v2/dags/{dag_id}/favorite", params, req).await
}

async fn route_64(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/unfavorite", req.uri().path());
    airflow_dags::handle("POST /api/v2/dags/{dag_id}/unfavorite", params, req).await
}

async fn route_65(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
        req.uri().path(),
    );
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
        params,
        req,
    )
    .await
}

async fn route_66(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
        req.uri().path(),
    );
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
        params,
        req,
    )
    .await
}

async fn route_xcom_post(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req)
        || ::airflow_dags::xcom_write::has_legacy_rows().await
    {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_xcom_patch(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req)
        || ::airflow_dags::xcom_write::has_legacy_rows().await
    {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_xcom_delete(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") || ::airflow_dags::xcom_write::has_legacy_rows().await {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_hitl_patch(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_67(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
        req.uri().path(),
    );
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
        params,
        req,
    )
    .await
}

async fn route_68(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_69(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_70(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_71(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_72(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_73(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PUT /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_74(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_75(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_76(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
        req.uri().path(),
    );
    let route =
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    if !admitted {
        return airflow_dags::handle(route, params, req).await;
    }
    let query = req.uri().query().unwrap_or_default().to_string();
    let native = match (
        params.get("dag_id"),
        params.get("dag_run_id"),
        params.get("task_id"),
        params.get("try_number"),
    ) {
        (Some(dag_id), Some(run_id), Some(task_id), Some(try_number)) => {
            ::airflow_dags::logs::supported(dag_id, run_id, task_id, try_number, &query).await
        }
        _ => false,
    };
    if !native {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
        params,
        req,
    )
    .await
}

async fn route_77(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    if !::airflow_dags::logs::external_supported() {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_78(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies",
        req.uri().path(),
    );
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies",
        params,
        req,
    )
    .await
}

async fn route_79(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies",
        req.uri().path(),
    );
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies",
        params,
        req,
    )
    .await
}

async fn route_80(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/{asset_id}/state-store",
        path_params("/api/v2/assets/{asset_id}/state-store", req.uri().path()),
        req,
    )
    .await
}

async fn route_81(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "DELETE /api/v2/assets/{asset_id}/state-store",
        path_params("/api/v2/assets/{asset_id}/state-store", req.uri().path()),
        req,
    )
    .await
}

async fn route_82(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/{asset_id}/state-store/{*key}",
        path_params(
            "/api/v2/assets/{asset_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_83(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "PUT /api/v2/assets/{asset_id}/state-store/{*key}",
        path_params(
            "/api/v2/assets/{asset_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_84(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "DELETE /api/v2/assets/{asset_id}/state-store/{*key}",
        path_params(
            "/api/v2/assets/{asset_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_85(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PUT /api/v2/parseDagFile/{file_token}",
        path_params("/api/v2/parseDagFile/{file_token}", req.uri().path()),
        req,
    )
    .await
}

async fn route_86(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/assets/{asset_id}/materialize", req.uri().path());
    let route = "POST /api/v2/assets/{asset_id}/materialize";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    if admitted
        && let Some(asset_id) = params.get("asset_id").and_then(|id| id.parse::<i32>().ok())
        && let Ok(dags) = ::airflow_dags::dags_write::materializing_dags(asset_id).await
        && let [dag_id] = dags.as_slice()
        && ::airflow_dags::dag_has_unsupported_executor_config(dag_id).await
    {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(route, params, req).await
}

async fn route_87(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_or_proxy(
        original,
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_88(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_89(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    let query = req.uri().query().unwrap_or_default().to_string();
    if !::airflow_assets::upstream_events::asset_events_supported(&query) {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle("GET /api/v2/assets/events", HashMap::new(), req).await
}

async fn route_90(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "GET /api/v2/importErrors/{import_error_id}",
        path_params("/api/v2/importErrors/{import_error_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_91(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "GET /api/v2/eventLogs/{event_log_id}",
        path_params("/api/v2/eventLogs/{event_log_id}", req.uri().path()),
        req,
    )
    .await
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

async fn route_92(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear",
        req.uri().path(),
    );
    let route = "POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"body too large"}"#,
            )
                .into_response();
        }
    };
    if admitted
        && let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id"))
    {
        match checked_proxy_needed(
            ::airflow_dags::clear_run_needs_proxy(dag_id, run_id, &bytes).await,
        )
        .await
        {
            Ok(true) => return original::proxy(State(original), rebuild(&parts, bytes)).await,
            Ok(false) => {}
            Err(response) => return response,
        }
    }
    airflow_dags::handle(route, params, rebuild(&parts, bytes)).await
}

async fn route_93(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/clearDagRuns", req.uri().path());
    let route = "POST /api/v2/dags/{dag_id}/clearDagRuns";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"body too large"}"#,
            )
                .into_response();
        }
    };
    if admitted && let Some(dag_id) = params.get("dag_id") {
        match checked_proxy_needed(::airflow_dags::bulk_clear_needs_proxy(dag_id, &bytes).await)
            .await
        {
            Ok(true) => {
                return original::proxy(State(original), rebuild(&parts, bytes)).await;
            }
            Ok(false) => {}
            Err(response) => return response,
        }
    }
    airflow_dags::handle(route, params, rebuild(&parts, bytes)).await
}

async fn route_94(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "GET /api/v2/backfills/{backfill_id}",
        path_params("/api/v2/backfills/{backfill_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_95(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "GET /api/v2/backfills/{backfill_id}/dag_runs",
        path_params("/api/v2/backfills/{backfill_id}/dag_runs", req.uri().path()),
        req,
    )
    .await
}

async fn route_96(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "PUT /api/v2/backfills/{backfill_id}/pause",
        path_params("/api/v2/backfills/{backfill_id}/pause", req.uri().path()),
        req,
    )
    .await
}

async fn route_97(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "PUT /api/v2/backfills/{backfill_id}/unpause",
        path_params("/api/v2/backfills/{backfill_id}/unpause", req.uri().path()),
        req,
    )
    .await
}

async fn route_98(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "PUT /api/v2/backfills/{backfill_id}/cancel",
        path_params("/api/v2/backfills/{backfill_id}/cancel", req.uri().path()),
        req,
    )
    .await
}

async fn route_99(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/clearPartitions", req.uri().path());
    let route = "POST /api/v2/dags/{dag_id}/clearPartitions";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"body too large"}"#,
            )
                .into_response();
        }
    };
    if admitted && let Some(dag_id) = params.get("dag_id") {
        match checked_proxy_needed(
            ::airflow_dags::clear_partitions_needs_proxy(dag_id, &bytes).await,
        )
        .await
        {
            Ok(true) => {
                return original::proxy(State(original), rebuild(&parts, bytes)).await;
            }
            Ok(false) => {}
            Err(response) => return response,
        }
    }
    airflow_dags::handle(route, params, rebuild(&parts, bytes)).await
}

async fn route_100(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/dagVersions/diff", req.uri().path());
    airflow_dags::handle("GET /api/v2/dags/{dag_id}/dagVersions/diff", params, req).await
}

async fn route_101(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") || !::airflow_dags::extra_links_native() {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links",
            req.uri().path(),
        ),
        req,
    )
    .await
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

fn raw_body_dag_id(bytes: &[u8]) -> Result<Option<String>, Response> {
    let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(bytes)
    else {
        return Ok(None);
    };
    match map.get("dag_id") {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(json_response(
            axum::http::StatusCode::BAD_REQUEST,
            r#"{"detail":"'dag_id' must be a string"}"#.to_string(),
        )),
    }
}

fn backfill_error_response(err: ::airflow_ops::BackfillError) -> Response {
    json_response(
        axum::http::StatusCode::from_u16(err.status())
            .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR),
        err.body(),
    )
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

/// `POST /api/v2/backfills`: the native create, including reprocessing and the supported body
/// and timetable shapes.
async fn route_102(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json_response(
                axum::http::StatusCode::BAD_REQUEST,
                r#"{"detail":"body too large"}"#.to_string(),
            );
        }
    };
    let query = parts.uri.query().unwrap_or_default().to_string();
    let raw_dag_id = match raw_body_dag_id(&bytes) {
        Ok(dag_id) => dag_id,
        Err(response) => {
            record_create_backfill(&query, &bytes, user_id.as_deref()).await;
            return response;
        }
    };
    if let Some(response) = authorize_backfill_body(raw_dag_id.as_deref(), caller.as_ref()).await {
        record_create_backfill(&query, &bytes, user_id.as_deref()).await;
        return response;
    }
    let create = match ::airflow_ops::parse_create_backfill(&bytes) {
        Ok(create) => create,
        Err(err) => {
            record_create_backfill(&query, &bytes, user_id.as_deref()).await;
            return backfill_error_response(err);
        }
    };
    if create.drain_dag
        && let Some(response) = authorize_drain_dag(&create.dag_id, caller.as_ref()).await
    {
        record_create_backfill(&query, &bytes, user_id.as_deref()).await;
        return response;
    }
    let user_name = crate::action_log::user_display_name(user_id.as_deref())
        .await
        .unwrap_or_default();
    let result = ::airflow_ops::create_backfill(&create, &user_name).await;
    if matches!(&result, Err(::airflow_ops::BackfillError::Unsupported)) {
        // The reference audits proxied requests itself; do not record a second row.
        return original::proxy(State(original), rebuild(&parts, bytes)).await;
    }
    record_create_backfill(&query, &bytes, user_id.as_deref()).await;
    match result {
        Ok(body) => json_response(axum::http::StatusCode::OK, body),
        Err(err) => backfill_error_response(err),
    }
}

async fn record_create_backfill(query: &str, bytes: &[u8], user_id: Option<&str>) {
    crate::action_log::record_parts(
        "create_backfill",
        "POST",
        query,
        &HashMap::new(),
        bytes,
        user_id,
    )
    .await;
}

/// `POST /api/v2/backfills/dry_run`: the same filter without writes and without `action_logging`.
async fn route_103(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json_response(
                axum::http::StatusCode::BAD_REQUEST,
                r#"{"detail":"body too large"}"#.to_string(),
            );
        }
    };
    let raw_dag_id = match raw_body_dag_id(&bytes) {
        Ok(dag_id) => dag_id,
        Err(response) => return response,
    };
    if let Some(response) = authorize_backfill_body(raw_dag_id.as_deref(), caller.as_ref()).await {
        return response;
    }
    let create = match ::airflow_ops::parse_create_backfill(&bytes) {
        Ok(create) => create,
        Err(err) => return backfill_error_response(err),
    };
    match ::airflow_ops::dry_run_backfill(&create).await {
        Ok(body) => json_response(axum::http::StatusCode::OK, body),
        Err(::airflow_ops::BackfillError::Unsupported) => {
            original::proxy(State(original), rebuild(&parts, bytes)).await
        }
        Err(err) => backfill_error_response(err),
    }
}

/// `drain_dag=true`: `is_authorized_dag(method="PUT", details=DagDetails(id=dag_id))`.
async fn authorize_drain_dag(
    dag_id: &str,
    caller: Option<&::airflow_auth::Claims>,
) -> Option<Response> {
    let Some(caller) = caller else {
        return Some(json_response(
            axum::http::StatusCode::FORBIDDEN,
            r#"{"detail":"Forbidden"}"#.to_string(),
        ));
    };
    let permissions = match ::airflow_fab::authorize::Permissions::for_claims(caller).await {
        Ok(permissions) => permissions,
        Err(err) => {
            return Some(json_response(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(&err),
            ));
        }
    };
    if ::airflow_fab::authorize::authorize_dag_or_missing(
        &permissions,
        "PUT",
        Some(dag_id),
        ::airflow_fab::authorize::Entity::None,
    )
    .await
    {
        None
    } else {
        Some(json_response(
            axum::http::StatusCode::FORBIDDEN,
            serde_json::json!({
                "detail": format!("Draining requires permission to edit Dag: {dag_id}")
            })
            .to_string(),
        ))
    }
}

/// `requires_access_backfill(method="POST")`: RUN on the Dag named in the body.
async fn authorize_backfill_body(
    dag_id: Option<&str>,
    caller: Option<&::airflow_auth::Claims>,
) -> Option<Response> {
    let Some(caller) = caller else {
        return Some(json_response(
            axum::http::StatusCode::FORBIDDEN,
            r#"{"detail":"Forbidden"}"#.to_string(),
        ));
    };
    let permissions = match ::airflow_fab::authorize::Permissions::for_claims(caller).await {
        Ok(permissions) => permissions,
        Err(err) => {
            return Some(json_response(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(&err),
            ));
        }
    };
    if ::airflow_fab::authorize::authorize_dag_or_missing(
        &permissions,
        "POST",
        dag_id,
        ::airflow_fab::authorize::Entity::Run,
    )
    .await
    {
        None
    } else {
        Some(json_response(
            axum::http::StatusCode::FORBIDDEN,
            r#"{"detail":"Forbidden"}"#.to_string(),
        ))
    }
}

async fn route_106(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_107(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run",
            req.uri().path(),
        ),
        req,
    )
    .await
}

fn metadata_params(query: &str) -> Option<(Option<i64>, Option<i64>)> {
    let mut limit = None;
    let mut offset = None;
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        match key {
            "limit" | "offset" => {
                let parsed = value.parse::<i64>().ok().filter(|value| *value >= 0)?;
                if key == "limit" {
                    limit = Some(parsed);
                } else {
                    offset = Some(parsed);
                }
            }
            _ => {}
        }
    }
    Some((limit, offset))
}

async fn metadata_route(
    original: Original,
    req: Request,
    mode: &'static str,
    route: &'static str,
) -> Response {
    if sent_to_original("AIRFLOW_METADATA") || !::airflow_dags::metadata_native() {
        return original::proxy(State(original), req).await;
    }
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let query = req.uri().query().unwrap_or_default().to_string();
    let (limit, offset) = if mode == "plugins/importErrors" {
        (None, None)
    } else {
        let Some((limit, offset)) = metadata_params(&query) else {
            return original::proxy(State(original), req).await;
        };
        (limit, offset)
    };
    if let Some(response) = crate::auth::authorize(
        route,
        req.method().as_str(),
        crate::auth::caller(&req),
        &HashMap::new(),
    )
    .await
    {
        return response;
    }
    let teams = if mode == "plugins" && simple_auth::multi_team_enabled() {
        let Some(claims) = crate::auth::caller(&req) else {
            return original::proxy(State(original), req).await;
        };
        let Some(user) = ::airflow_auth::simple::User::from_claims(&claims) else {
            return original::proxy(State(original), req).await;
        };
        match simple_auth::teams(&user).await {
            Ok(teams) => teams,
            Err(err) => {
                return json_response(
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    crate::error::body(&err),
                );
            }
        }
    } else {
        None
    };
    let body = if mode == "plugins" {
        ::airflow_dags::fetch_plugins_metadata(limit, offset, teams.as_deref()).await
    } else {
        ::airflow_dags::fetch_metadata(mode, limit, offset).await
    };
    match body {
        Ok(body) => json_response(axum::http::StatusCode::OK, body),
        Err(err) => json_response(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(&err),
        ),
    }
}

async fn route_104(State(original): State<Original>, req: Request) -> Response {
    metadata_route(original, req, "plugins", "GET /api/v2/plugins").await
}

async fn route_plugins_import_errors(State(original): State<Original>, req: Request) -> Response {
    metadata_route(
        original,
        req,
        "plugins/importErrors",
        "GET /api/v2/plugins/importErrors",
    )
    .await
}

async fn route_105(State(original): State<Original>, req: Request) -> Response {
    metadata_route(original, req, "providers", "GET /api/v2/providers").await
}

async fn route_108(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_109(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_110(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run",
            req.uri().path(),
        ),
        req,
    )
    .await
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
