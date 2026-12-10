//! RT-33: `/plugin/:page/*`, the shared plugin page host.
//!
//! Ports `pages/ExternalView.tsx` (Apache Airflow 3.4.0) on top of the FND-18 host in
//! [`crate::plugins`]: an `external_views` entry renders its sandboxed iframe, a `react_apps`
//! entry renders through the React island, `legacy-fab-views` frames `/pluginsv2/`, and a page
//! that matches no contribution renders the 404 page. The lookup key is
//! `url_route ?? name.toLowerCase().replace(" ", "-")`, which the host already pins.
//!
//! The same `plugin/:page/*` child route exists under the Asset, Dag, run, task-instance, mapped
//! and task-group shells (`router.tsx:154,207,239,255,286,302`). The Dag and run units own their
//! plugin subtree and mount [`PluginView`] inside their `DetailsLayout` with the route
//! coordinates, so the catalog lookup, the loading rule and the deep link stay in one place
//! (research `ui-route-inventory.md` §3). The other shells keep the React fallback until their
//! units own the plugin tab.
//!
//! Plugin contributions are display gating only, never authorization
//! (`docs/administration-and-deployment/plugins.rst`, "Security").

use dioxus::prelude::*;

use crate::plugins::catalog::use_client_plugins;
use crate::plugins::external_view::ExternalViewPage;
use crate::plugins::props::PluginParams;
use crate::shell::use_shell;
use crate::Route;

/// `/plugin` owns the page and its deep-linked children. Every URL under it is this host: the
/// reference registers `pluginRoute` as the only child of every shell below `/plugin`.
pub(crate) const OWNED_PREFIXES: &[&str] = &["/plugin"];
pub(crate) const OWNED_ROUTES: &[&str] = &[];

const PLUGIN_CSS: &str = include_str!("plugin.css");

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::Plugin { page, rest } => Some(rsx! {
            PluginView { page: page.clone(), rest: rest.clone() }
        }),
        _ => None,
    }
}

/// The plugin surface for one route, shared by every shell.
///
/// `params` carries the shell coordinates (`dag_id`, `run_id`, `task_id`, `map_index`,
/// `asset_id`); the route's `page`, splat, query and fragment are added here. The reference
/// fetches the plugin list after mount (`ExternalView.tsx:33-64`), so SSR renders the progress
/// bar and the first client render repeats it; content and the 404 page follow the query. The
/// page stylesheet carries the shell preflight rule, so a shell that mounts this keeps it too.
#[component]
pub(crate) fn PluginView(
    page: String,
    #[props(default)] rest: Vec<String>,
    #[props(default)] params: PluginParams,
) -> Element {
    let shell = use_shell();
    let query = use_client_plugins().ok();
    let plugins = query
        .as_ref()
        .and_then(|result| result.data.clone())
        .map(|collection| collection.plugins);
    let failed = query
        .as_ref()
        .is_some_and(|result| result.error.is_some());
    let loading = plugins.is_none() && !failed;
    let params = PluginParams {
        page: Some(page.clone()),
        splat: rest,
        search: current_search(),
        hash: current_hash(),
        ..params
    };

    rsx! {
        style { dangerous_inner_html: PLUGIN_CSS }
        ExternalViewPage {
            page,
            plugins,
            loading,
            legacy_label: shell.t("common", "nav.legacyFabViews"),
            params,
        }
    }
}

/// The request query without its leading `?`, for the iframe deep link.
fn current_search() -> Option<String> {
    let query = crate::detail::query::current_query().to_query_string();
    (!query.is_empty()).then_some(query)
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn current_hash() -> Option<String> {
    web_sys::window()
        .and_then(|window| window.location().hash().ok())
        .filter(|hash| !hash.is_empty())
}

/// A fragment never reaches the server, and the SSR iframe starts at the entry src.
#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
fn current_hash() -> Option<String> {
    None
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use super::*;
    use crate::data::QueryClient;
    use crate::plugins::catalog::plugin_list_key;
    use crate::plugins::types::PluginCollection;
    use crate::server::test_ssr::get;
    use crate::shell::{Bootstrap, ShellData};
    use dioxus::server::axum;
    use dioxus::server::axum::body::Body;
    use dioxus::server::axum::http::Request;
    use dioxus::server::{DioxusRouterExt, ServeConfig};
    use tower::ServiceExt;

    /// The checked-in golden response of `harness/fixtures/plugins/plugin_fixture.py`.
    const FIXTURE: &str = include_str!("../../../../../harness/fixtures/plugins/plugin_fixture.json");

    fn fixture() -> PluginCollection {
        serde_json::from_str(FIXTURE).expect("fixture response decodes")
    }

    /// Seeds the plugin list where the disabled server query reads it, so the SSR probe renders
    /// the resolved page the browser paints after the catalog arrives.
    #[component]
    fn Fixture(page: String) -> Element {
        let client = use_context_provider(QueryClient::new);
        let _ = crate::shell::provide_shell_with(Bootstrap::default(), ShellData::default());
        client.seed(&plugin_list_key(), fixture());
        rsx! { PluginView { page } }
    }

    async fn render_probe(page: &str) -> String {
        let page = page.to_string();
        let app = move || rsx! { Fixture { page: page.clone() } };
        let response = axum::Router::new()
            .serve_api_application(ServeConfig::new(), app)
            .oneshot(
                Request::builder()
                    .uri("/plugin/probe")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    #[tokio::test]
    async fn an_external_view_renders_its_sandboxed_iframe() {
        let body = render_probe("fixture-embedded").await;
        assert!(body.contains(r#"data-plugin-iframe="Fixture Embedded""#), "{body}");
        assert!(
            body.contains(r#"src="/plugin-fixture/embed?dag={DAG_ID}&#38;run={RUN_ID}&#38;task={TASK_ID}""#),
            "{body}"
        );
        assert!(
            body.contains("allow-scripts allow-same-origin allow-forms allow-downloads"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn a_react_app_renders_the_island_slot() {
        let body = render_probe("fixture-react-page").await;
        assert!(
            body.contains(r#"id="airflow-plugin-page-fixture-react-page""#),
            "{body}"
        );
        assert!(body.contains(r#"data-plugin-name="Fixture React Page""#));
        assert!(body.contains(r#"data-plugin-bundle-url="/plugin-fixture/bundle.js""#));
        assert!(body.contains("airflow-plugin-slot--page"));
    }

    #[tokio::test]
    async fn legacy_fab_views_frames_the_legacy_app() {
        let body = render_probe("legacy-fab-views").await;
        assert!(body.contains(r#"src="/pluginsv2/""#), "{body}");
        assert!(body.contains(r#"title="Legacy Views""#));
        assert!(body.contains(r#"data-plugin-page="legacy-fab-views""#));
    }

    #[tokio::test]
    async fn an_unknown_plugin_page_renders_the_404_page() {
        let body = render_probe("no-such-plugin").await;
        assert!(body.contains(r#"class="airflow-error-page""#), "{body}");
        assert!(
            body.contains("Page Not Found. Please check the URL and try again."),
            "{body}"
        );
    }

    #[tokio::test]
    async fn ssr_shows_the_progress_bar_until_the_catalog_arrives() {
        // The real app never fetches the plugin list on the server (`ExternalView.tsx` timing);
        // the first paint is the indeterminate bar, and hydration replaces it.
        let (status, content_type, body) = get("/plugin/fixture-embedded").await;
        assert_eq!(status, axum::http::StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("airflow-plugin-progress"), "{body}");
        assert!(!body.contains("<iframe"));
        assert!(body.contains(r#"data-testid="main-content""#), "{body}");
    }
}
