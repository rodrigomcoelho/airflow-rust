//! `/plugin/:page/*` in every shell: an iframe, a route-level React app, or the 404 page.
//!
//! Source: `airflow-core/src/airflow/ui/src/pages/ExternalView.tsx` (Airflow 3.4.0). The lookup is
//! by `url_route ?? name.toLowerCase().replace(" ", "-")`; the single-space replace is pinned in
//! [`crate::plugins::types::ExternalView::route_key`].
//!
//! `page === "legacy-fab-views"` is synthesized from `appbuilder_views`, not read from the API: the
//! entry only exists when at least one FAB view has a non-empty name, and the React nav links it to
//! `/pluginsv2/`. The legacy FAB app itself stays on the Python side.
//!
//! The component does not own the route. RT-33 (the plugin page family) renders it with the
//! translated legacy label and the route parameters; a page that is not ported stays on the React
//! fallback, exactly like the other route families.

use dioxus::prelude::*;
use serde_json::Value;

use crate::plugins::catalog::PluginCatalog;
use crate::plugins::iframe::{EXTERNAL_VIEW_SANDBOX, Iframe};
use crate::plugins::props::{PluginParams, PluginProps};
use crate::plugins::react_plugin::ReactPluginView;
use crate::plugins::types::{ExternalView, ExternalViewDestination, PluginResponse, ReactApp};
use crate::shell::ErrorPage;

/// The virtual nav entry for the legacy FAB app (`ExternalView.tsx:39-46`).
pub const LEGACY_FAB_PAGE: &str = "legacy-fab-views";
/// The FAB mount point (`api_fastapi/core_api/app.py:239-268`).
pub const LEGACY_FAB_HREF: &str = "/pluginsv2/";

/// Build the legacy entry the UI shows when `appbuilder_views` has a named view.
pub fn legacy_fab_view(label: &str) -> ExternalView {
    ExternalView {
        name: label.to_string(),
        href: airflow_ui_api::with_base(LEGACY_FAB_HREF),
        url_route: Some(LEGACY_FAB_PAGE.to_string()),
        destination: Some(ExternalViewDestination::Nav),
        ..Default::default()
    }
}

/// The first external view whose route key is `page`, in plugin order.
pub fn find_external_view<'a>(
    plugins: &'a [PluginResponse],
    page: &str,
) -> Option<&'a ExternalView> {
    plugins
        .iter()
        .flat_map(|plugin| plugin.external_views.iter())
        .find(|view| view.route_key() == page)
}

/// The first React app whose route key is `page`, in plugin order.
pub fn find_react_app<'a>(plugins: &'a [PluginResponse], page: &str) -> Option<&'a ReactApp> {
    plugins
        .iter()
        .flat_map(|plugin| plugin.react_apps.iter())
        .find(|app| app.route_key() == page)
}

/// The thin indeterminate bar `ExternalView` shows while the plugin list loads
/// (`system-components/ProgressBar.tsx`).
#[component]
pub fn PluginProgress() -> Element {
    rsx! {
        div {
            class: "airflow-plugin-progress",
            role: "progressbar",
            "aria-label": "Loading",
            div { class: "airflow-plugin-progress__bar" }
        }
    }
}

/// The page-level plugin surface.
#[component]
pub fn ExternalViewPage(
    page: String,
    #[props(default)] plugins: Option<Vec<PluginResponse>>,
    #[props(default)] loading: bool,
    #[props(default = "Legacy FAB views".to_string())] legacy_label: String,
    #[props(default)] params: PluginParams,
    #[props(default)] props: PluginProps,
    #[props(default)] theme: Option<Value>,
    #[props(default = airflow_ui_api::base_path().to_string())] base_path: String,
) -> Element {
    let catalog = try_consume_context::<PluginCatalog>();
    let plugins = plugins
        .or_else(|| catalog.map(|catalog| catalog.plugins()))
        .unwrap_or_default();

    if loading {
        return rsx! {
            div { class: "airflow-plugin-view", PluginProgress {} }
        };
    }

    let params = PluginParams {
        page: Some(page.clone()),
        ..params
    };

    let external_view = if page == LEGACY_FAB_PAGE {
        Some(legacy_fab_view(&legacy_label))
    } else {
        find_external_view(&plugins, &page).cloned()
    };

    if let Some(external_view) = external_view {
        return rsx! {
            div { class: "airflow-plugin-frame-wrap", "data-plugin-page": page.clone(),
                Iframe {
                    external_view,
                    params,
                    sandbox: EXTERNAL_VIEW_SANDBOX.to_string(),
                    base_path,
                }
            }
        };
    }

    if let Some(react_app) = find_react_app(&plugins, &page).cloned() {
        return rsx! {
            div { class: "airflow-plugin-frame-wrap", "data-plugin-page": page.clone(),
                ReactPluginView {
                    react_app,
                    props: props.with_params(&params),
                    theme,
                }
            }
        };
    }

    rsx! { ErrorPage {} }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::types::{ExternalViewDestination, ReactAppDestination};

    fn plugins() -> Vec<PluginResponse> {
        vec![PluginResponse {
            name: "fixture".into(),
            external_views: vec![
                ExternalView {
                    name: "Embedded".into(),
                    url_route: Some("embedded".into()),
                    href: "/fixture/embedded".into(),
                    destination: Some(ExternalViewDestination::Nav),
                    ..Default::default()
                },
                ExternalView {
                    name: "Fallback Route".into(),
                    href: "/fixture/fallback".into(),
                    destination: Some(ExternalViewDestination::Dag),
                    ..Default::default()
                },
            ],
            react_apps: vec![ReactApp {
                name: "React Page".into(),
                url_route: Some("react-page".into()),
                bundle_url: "/fixture/react-apps.js".into(),
                destination: Some(ReactAppDestination::Nav),
                ..Default::default()
            }],
            ..Default::default()
        }]
    }

    #[test]
    fn the_route_key_falls_back_to_the_name() {
        assert_eq!(
            find_external_view(&plugins(), "fallback-route").map(|view| view.href.as_str()),
            Some("/fixture/fallback")
        );
        assert!(find_external_view(&plugins(), "missing").is_none());
    }

    #[test]
    fn an_iframe_view_renders_the_sandboxed_frame() {
        let html = dioxus_ssr::render_element(rsx! {
            ExternalViewPage {
                page: "embedded".to_string(),
                plugins: Some(plugins()),
                params: PluginParams { page: Some("embedded".into()), ..Default::default() },
            }
        });
        assert!(html.contains(r#"src="/fixture/embedded""#), "{html}");
        assert!(html.contains(EXTERNAL_VIEW_SANDBOX));
        assert!(html.contains(r#"data-plugin-page="embedded""#));
    }

    #[test]
    fn a_react_app_renders_an_empty_page_slot() {
        let html = dioxus_ssr::render_element(rsx! {
            ExternalViewPage {
                page: "react-page".to_string(),
                plugins: Some(plugins()),
                props: PluginProps {
                    dag_id: Some("etl".into()),
                    ..Default::default()
                },
            }
        });
        assert!(
            html.contains(r#"id="airflow-plugin-page-react-page""#),
            "{html}"
        );
        assert!(html.contains(r#"data-plugin-name="React Page""#));
        assert!(html.contains(r#"data-plugin-bundle-url="/fixture/react-apps.js""#));
        assert!(html.contains("airflow-plugin-slot--page"));
        assert!(!html.contains("plugin-host.js"));
    }

    #[test]
    fn legacy_fab_views_frame_pluginsv2() {
        let html = dioxus_ssr::render_element(rsx! {
            ExternalViewPage {
                page: LEGACY_FAB_PAGE.to_string(),
                plugins: Some(plugins()),
                legacy_label: "Legacy views".to_string(),
            }
        });
        assert!(html.contains(r#"src="/pluginsv2/""#), "{html}");
        assert!(html.contains(r#"title="Legacy views""#));
        assert!(html.contains(r#"data-plugin-page="legacy-fab-views""#));
    }

    #[test]
    fn loading_renders_the_progress_bar_before_any_lookup() {
        let html = dioxus_ssr::render_element(rsx! {
            ExternalViewPage { page: "embedded".to_string(), plugins: Some(plugins()), loading: true }
        });
        assert!(html.contains("airflow-plugin-progress"), "{html}");
        assert!(!html.contains("<iframe"));
    }
}
