//! Inline `react_apps` slots: `base`, `dashboard`, `dag_overview` and `task_overview`.
//!
//! Upstream mounts these inside a page (`BaseLayout.tsx:120-130`,
//! `pages/Dashboard/Dashboard.tsx:65-70,159-161`, `pages/Dag/Overview/Overview.tsx:109-111`,
//! `pages/Task/Overview/Overview.tsx:89-91`). The component reserves one empty wrapper per
//! matching app; the wrapper is `display: contents`, so the plugin's own root — not the wrapper —
//! participates in the page's flex/VStack layout and can use CSS `order`, exactly as the React
//! pages document.
//!
//! Scoping follows the upstream call sites: `base` and `dashboard` filter only by destination and
//! never evaluate `applies_to`; `dag_overview` and `task_overview` go through
//! `useScopedPluginViews`, which withholds a scoped app until the Dag/task context resolves.

use dioxus::prelude::*;
use serde_json::Value;

use crate::plugins::applies_to::{AppliesToContext, is_visible};
use crate::plugins::catalog::PluginCatalog;
use crate::plugins::island::slot_id;
use crate::plugins::props::PluginProps;
use crate::plugins::react_plugin::ReactPluginMount;
use crate::plugins::types::{PluginResponse, ReactApp};

/// The `base` destination, mounted above every page by the shell.
pub const BASE: &str = "base";
/// The Dashboard page slot.
pub const DASHBOARD: &str = "dashboard";
/// The Dag overview page slot.
pub const DAG_OVERVIEW: &str = "dag_overview";
/// The Task overview page slot.
pub const TASK_OVERVIEW: &str = "task_overview";

fn matching_apps(
    plugins: &[PluginResponse],
    destination: &str,
    context: &AppliesToContext,
) -> Vec<ReactApp> {
    let scoped = matches!(destination, DAG_OVERVIEW | TASK_OVERVIEW);
    plugins
        .iter()
        .flat_map(|plugin| plugin.react_apps.iter())
        .filter(|app| app.destination_str() == Some(destination))
        .filter(|app| !scoped || is_visible(*app, destination, context))
        .cloned()
        .collect()
}

/// Reserves the slot(s) for one inline destination.
///
/// `plugins` is the catalog override a page or SSR test can pass; without it the component reads
/// the catalog provided above the router by [`crate::plugins::catalog::PluginCatalogProvider`].
#[component]
pub fn PluginSlot(
    destination: String,
    #[props(default)] plugins: Option<Vec<PluginResponse>>,
    #[props(default)] props: PluginProps,
    #[props(default)] context: AppliesToContext,
    #[props(default)] theme: Option<Value>,
) -> Element {
    let catalog = try_consume_context::<PluginCatalog>();
    let plugins = plugins
        .or_else(|| catalog.map(|catalog| catalog.plugins()))
        .unwrap_or_default();
    let apps = matching_apps(&plugins, &destination, &context);

    rsx! {
        for app in apps {
            ReactPluginMount {
                id: slot_id("slot", &app.name, Some(&destination)),
                react_app: app,
                props: props.clone(),
                theme: theme.clone(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::types::{AppliesTo, ReactAppDestination};
    use serde_json::json;

    fn app(
        name: &str,
        destination: ReactAppDestination,
        applies_to: Option<AppliesTo>,
    ) -> ReactApp {
        ReactApp {
            name: name.to_string(),
            bundle_url: format!("/fixture/{name}.js"),
            destination: Some(destination),
            applies_to,
            ..Default::default()
        }
    }

    fn plugins() -> Vec<PluginResponse> {
        let mut scoped = AppliesTo::new();
        scoped.insert("dag.tags.name".into(), vec!["ml".into()]);
        vec![PluginResponse {
            name: "fixture".into(),
            react_apps: vec![
                app("Base", ReactAppDestination::Base, None),
                app(
                    "Overview",
                    ReactAppDestination::DagOverview,
                    Some(scoped.clone()),
                ),
                app("Dashboard", ReactAppDestination::Dashboard, Some(scoped)),
            ],
            ..Default::default()
        }]
    }

    #[test]
    fn base_mounts_without_evaluating_applies_to() {
        let html = dioxus_ssr::render_element(rsx! {
            PluginSlot { destination: BASE.to_string(), plugins: Some(plugins()) }
        });
        assert!(html.contains(r#"data-plugin-name="Base""#), "{html}");
        assert!(!html.contains("Overview"));
        assert!(!html.contains("Dashboard"));
    }

    #[test]
    fn dashboard_ignores_applies_to_like_the_upstream_page() {
        let html = dioxus_ssr::render_element(rsx! {
            PluginSlot {
                destination: DASHBOARD.to_string(),
                plugins: Some(plugins()),
                context: AppliesToContext::default(),
            }
        });
        assert!(html.contains(r#"data-plugin-name="Dashboard""#), "{html}");
    }

    #[test]
    fn dag_overview_is_scoped_and_withheld_while_loading() {
        let loading = dioxus_ssr::render_element(rsx! {
            PluginSlot {
                destination: DAG_OVERVIEW.to_string(),
                plugins: Some(plugins()),
                context: AppliesToContext { is_loading: true, ..Default::default() },
            }
        });
        assert!(!loading.contains("Overview"), "{loading}");

        let matching = dioxus_ssr::render_element(rsx! {
            PluginSlot {
                destination: DAG_OVERVIEW.to_string(),
                plugins: Some(plugins()),
                context: AppliesToContext {
                    dag: Some(json!({"dag_id": "etl", "tags": [{"name": "ml"}]})),
                    ..Default::default()
                },
            }
        });
        assert!(
            matching.contains(r#"data-plugin-name="Overview""#),
            "{matching}"
        );

        let missing = dioxus_ssr::render_element(rsx! {
            PluginSlot {
                destination: DAG_OVERVIEW.to_string(),
                plugins: Some(plugins()),
                context: AppliesToContext {
                    dag: Some(json!({"dag_id": "etl", "tags": [{"name": "sales"}]})),
                    ..Default::default()
                },
            }
        });
        assert!(!missing.contains("Overview"), "{missing}");
    }

    #[test]
    fn the_slot_is_empty_without_plugins() {
        let html = dioxus_ssr::render_element(rsx! {
            PluginSlot { destination: BASE.to_string(), plugins: Some(Vec::new()) }
        });
        assert_eq!(html, "");
    }
}
