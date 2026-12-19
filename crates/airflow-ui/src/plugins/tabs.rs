//! Plugin tabs: the `plugin/<url_route>` entries a details page adds beside its own tabs.
//!
//! Source: `airflow-core/src/airflow/ui/src/hooks/usePluginTabs.tsx` and
//! `hooks/useScopedPluginViews.ts` (Airflow 3.4.0). A tab is an `external_views` or `react_apps`
//! contribution for the destination:
//!
//! - a contribution without `url_route` is invisible in a non-nav destination. Only nav items
//!   work without a route; the filter is upstream's `Boolean(url_route)`, not a "fix".
//! - `applies_to` is evaluated exactly like views; a scoped tab is withheld while the entity
//!   context loads, so it cannot flicker in.
//! - the icon is the contribution's, falling back to `LuPlug`; `icon_dark_mode` is used only in
//!   dark mode (`utils/pluginIcon.ts`).
//!
//! The detail layouts own the tab strip's exact recipes; this component renders the same anchors
//! with the host's classes so a page can drop it in. `prefix` is the current entity route
//! (`/dags/<id>`, `/dags/<id>/runs/<id>`, ...); a global tab strip passes an empty prefix.

use dioxus::prelude::*;

use crate::plugins::applies_to::{AppliesToContext, scoped_views};
use crate::plugins::icons::plug_icon;
use crate::plugins::types::PluginResponse;

/// One tab, ready to render. `route` is the `url_route` value, not a path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginTab {
    pub name: String,
    pub route: String,
    pub icon: Option<String>,
    pub icon_dark_mode: Option<String>,
    pub show_icon_with_label: bool,
}

impl PluginTab {
    /// The path for this tab under `prefix` (which may be empty for a global strip).
    pub fn href(&self, prefix: &str, base_path: &str) -> String {
        let prefix = prefix.trim_end_matches('/');
        let base_path = base_path.trim_end_matches('/');
        format!("{base_path}{prefix}/plugin/{}", self.route)
    }

    fn icon_for(&self, dark: bool) -> Option<&str> {
        match dark {
            true => self.icon_dark_mode.as_deref().or(self.icon.as_deref()),
            false => self.icon.as_deref(),
        }
    }
}

/// Build the tabs for `destination`, preserving `plugin -> external_views then react_apps` order.
pub fn plugin_tabs(
    plugins: &[PluginResponse],
    destination: &str,
    context: &AppliesToContext,
    dark: bool,
) -> Vec<PluginTab> {
    scoped_views(plugins, destination, context)
        .into_iter()
        .map(|view| PluginTab {
            name: view.name().to_string(),
            route: view.url_route().to_string(),
            icon: view.icon_for(dark).map(str::to_string),
            icon_dark_mode: view.icon_for(true).map(str::to_string),
            // `show_icon_with_label` without an `icon` for both themes has no effect.
            show_icon_with_label: view.show_icon_with_label() && view.icon().is_some(),
        })
        .collect()
}

/// A tab strip for one destination.
#[component]
pub fn PluginTabs(
    tabs: Vec<PluginTab>,
    #[props(default)] prefix: String,
    #[props(default = airflow_ui_api::base_path().to_string())] base_path: String,
    #[props(default)] current_path: String,
    #[props(default)] dark: bool,
) -> Element {
    if tabs.is_empty() {
        return rsx! {};
    }
    rsx! {
        nav { class: "airflow-plugin-tabs", "data-testid": "plugin-tabs",
            for tab in tabs {
                {
                    let href = tab.href(&prefix, &base_path);
                    let active = same_path(&tab.href(&prefix, "/"), &current_path);
                    rsx! {
                        a {
                            class: if active { "airflow-plugin-tab airflow-plugin-tab--active" } else { "airflow-plugin-tab" },
                            href,
                            "aria-current": if active { "page" },
                            "data-plugin-tab": tab.route.clone(),
                            {
                                match tab.icon_for(dark) {
                                    Some(icon) => rsx! {
                                        img {
                                            alt: "",
                                            src: icon.to_string(),
                                            style: "height:1rem;width:1rem;",
                                        }
                                    },
                                    None => plug_icon(),
                                }
                            }
                            span { "{tab.name}" }
                        }
                    }
                }
            }
        }
    }
}

fn same_path(left: &str, right: &str) -> bool {
    let normalize = |value: &str| {
        value
            .split(['?', '#'])
            .next()
            .unwrap_or(value)
            .trim_end_matches('/')
            .to_string()
    };
    !right.is_empty() && normalize(left) == normalize(right)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::types::{AppliesTo, ExternalViewDestination, ReactAppDestination};
    use serde_json::json;

    fn plugins() -> Vec<PluginResponse> {
        let mut tags = AppliesTo::new();
        tags.insert("dag.tags.name".into(), vec!["ml".into()]);
        vec![PluginResponse {
            name: "fixture".into(),
            external_views: vec![
                crate::plugins::types::ExternalView {
                    name: "Embedded".into(),
                    url_route: Some("embedded".into()),
                    href: "/embedded".into(),
                    destination: Some(ExternalViewDestination::DagRun),
                    icon: Some("/light.svg".into()),
                    ..Default::default()
                },
                crate::plugins::types::ExternalView {
                    name: "No route".into(),
                    href: "/nothing".into(),
                    destination: Some(ExternalViewDestination::DagRun),
                    ..Default::default()
                },
            ],
            react_apps: vec![crate::plugins::types::ReactApp {
                name: "Scoped".into(),
                url_route: Some("scoped".into()),
                bundle_url: "/scoped.js".into(),
                destination: Some(ReactAppDestination::DagRun),
                applies_to: Some(tags),
                ..Default::default()
            }],
            ..Default::default()
        }]
    }

    fn context(tags: &[&str]) -> AppliesToContext {
        AppliesToContext {
            dag: Some(json!({
                "dag_id": "etl",
                "tags": tags.iter().map(|name| json!({"name": name})).collect::<Vec<_>>(),
            })),
            ..Default::default()
        }
    }

    #[test]
    fn tabs_are_scoped_and_keep_the_upstream_order() {
        let tabs = plugin_tabs(&plugins(), "dag_run", &context(&["ml"]), false);
        assert_eq!(tabs.len(), 2);
        assert_eq!(tabs[0].name, "Embedded");
        assert_eq!(tabs[0].route, "embedded");
        assert_eq!(tabs[1].name, "Scoped");

        let hidden = plugin_tabs(&plugins(), "dag_run", &context(&["sales"]), false);
        assert_eq!(hidden.len(), 1);
        assert_eq!(hidden[0].name, "Embedded");
    }

    #[test]
    fn a_view_without_a_url_route_is_not_a_tab() {
        let tabs = plugin_tabs(&plugins(), "dag_run", &context(&["ml"]), false);
        assert!(tabs.iter().all(|tab| tab.name != "No route"));
    }

    #[test]
    fn tabs_are_withheld_while_the_context_loads() {
        let loading = AppliesToContext {
            is_loading: true,
            ..Default::default()
        };
        let tabs = plugin_tabs(&plugins(), "dag_run", &loading, false);
        assert_eq!(tabs.len(), 1);
        assert_eq!(tabs[0].name, "Embedded");
    }

    #[test]
    fn show_icon_with_label_needs_the_flag_and_a_theme_independent_icon() {
        use crate::plugins::types::{ExternalView, ExternalViewDestination};
        let view = |icon: Option<&str>, dark: Option<&str>, flag: Option<bool>| PluginResponse {
            name: "p".into(),
            external_views: vec![ExternalView {
                name: "Tab".into(),
                url_route: Some("tab".into()),
                href: "/tab".into(),
                destination: Some(ExternalViewDestination::Dag),
                icon: icon.map(str::to_string),
                icon_dark_mode: dark.map(str::to_string),
                show_icon_with_label: flag,
                ..Default::default()
            }],
            ..Default::default()
        };
        let tabs = |response: PluginResponse| {
            plugin_tabs(&[response], "dag", &context(&[]), false)
                .remove(0)
                .show_icon_with_label
        };
        assert!(!tabs(view(Some("/icon.svg"), None, None)));
        assert!(tabs(view(Some("/icon.svg"), None, Some(true))));
        assert!(!tabs(view(None, None, Some(true))));
        assert!(!tabs(view(None, Some("/dark.svg"), Some(true))));
    }

    #[test]
    fn a_tab_href_is_under_the_entity_prefix_and_base_path() {
        let tab = PluginTab {
            name: "Review".into(),
            route: "review".into(),
            icon: None,
            icon_dark_mode: None,
            show_icon_with_label: false,
        };
        assert_eq!(tab.href("/dags/etl", "/"), "/dags/etl/plugin/review");
        assert_eq!(
            tab.href("/dags/etl/", "/airflow/"),
            "/airflow/dags/etl/plugin/review"
        );
        assert_eq!(tab.href("", "/"), "/plugin/review");
    }

    #[test]
    fn the_strip_marks_only_the_active_tab() {
        let tabs = vec![PluginTab {
            name: "Review".into(),
            route: "review".into(),
            icon: None,
            icon_dark_mode: None,
            show_icon_with_label: false,
        }];
        let html = dioxus_ssr::render_element(rsx! {
            PluginTabs {
                tabs: tabs.clone(),
                prefix: "/dags/etl".to_string(),
                current_path: "/dags/etl/plugin/review".to_string(),
            }
        });
        assert!(html.contains(r#"href="/dags/etl/plugin/review""#), "{html}");
        assert!(html.contains(r#"aria-current="page""#));
        assert!(html.contains(r#"data-plugin-tab="review""#));
        assert!(html.contains("Review"));

        let inactive = dioxus_ssr::render_element(rsx! {
            PluginTabs { tabs, prefix: "/dags/etl".to_string(), current_path: "/dags/etl".to_string() }
        });
        assert!(!inactive.contains(r#"aria-current="page""#));
    }
}
