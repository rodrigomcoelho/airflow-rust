//! The wire types of `GET /api/v2/plugins`.
//!
//! Source: `airflow-core/src/airflow/ui/openapi-gen/requests/types.gen.ts:1622-1990,2076-2100`
//! (Airflow 3.4.0) and the pydantic models the generated types mirror. Field names and the
//! optionality are the API's, not a UI convenience: `total_entries` is ignored by the React host
//! but is part of the response, and `destination` is absent on a view that only contributes a
//! nav link.
//!
//! The UI only reads fields, so unknown fields are ignored and every collection defaults to
//! empty. That is deliberate: a plugin the Python loader accepts must not make the Rust UI's
//! `/ui/api/plugins` decoding fail because a future 3.4.x adds a field.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// `PluginAppliesToResponse`: path -> accepted values. OR within a path, AND across paths.
pub type AppliesTo = BTreeMap<String, Vec<String>>;

/// `PluginCollectionResponse`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PluginCollection {
    #[serde(default)]
    pub plugins: Vec<PluginResponse>,
    #[serde(default)]
    pub total_entries: i64,
}

/// `PluginResponse`. The shell only needs the UI contributions; the rest is kept so the response
/// decodes and the `appbuilder_views` legacy check has its input.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PluginResponse {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub team_name: Option<String>,
    #[serde(default)]
    pub macros: Vec<String>,
    #[serde(default)]
    pub flask_blueprints: Vec<String>,
    #[serde(default)]
    pub fastapi_apps: Vec<FastApiApp>,
    #[serde(default)]
    pub fastapi_root_middlewares: Vec<FastApiRootMiddleware>,
    #[serde(default)]
    pub external_views: Vec<ExternalView>,
    #[serde(default)]
    pub react_apps: Vec<ReactApp>,
    #[serde(default)]
    pub ui_actions: Vec<PluginAction>,
    #[serde(default)]
    pub appbuilder_views: Vec<AppBuilderView>,
    #[serde(default)]
    pub appbuilder_menu_items: Vec<AppBuilderMenuItem>,
    #[serde(default)]
    pub global_operator_extra_links: Vec<String>,
    #[serde(default)]
    pub operator_extra_links: Vec<String>,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub listeners: Vec<String>,
    #[serde(default)]
    pub timetables: Vec<String>,
}

impl PluginResponse {
    /// `Nav.tsx:135-145`: the legacy FAB entry appears when any view has a non-empty name.
    pub fn has_named_appbuilder_view(&self) -> bool {
        self.appbuilder_views
            .iter()
            .any(|view| view.name.as_deref().is_some_and(|name| !name.is_empty()))
    }
}

/// `ExternalViewResponse`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExternalView {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default)]
    pub icon_dark_mode: Option<String>,
    #[serde(default)]
    pub url_route: Option<String>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub nav_top_level: Option<bool>,
    #[serde(default)]
    pub applies_to: Option<AppliesTo>,
    #[serde(default)]
    pub show_icon_with_label: Option<bool>,
    #[serde(default)]
    pub href: String,
    #[serde(default)]
    pub destination: Option<ExternalViewDestination>,
}

impl ExternalView {
    /// `ExternalView.tsx:39-52`: `url_route ?? name.toLowerCase().replace(" ", "-")`.
    ///
    /// JavaScript's `String.replace` with a string replaces only the **first** space, and a view
    /// named `My Fancy View` really does become `my-fancy view`. `replacen` pins that quirk.
    pub fn route_key(&self) -> String {
        self.url_route
            .clone()
            .unwrap_or_else(|| self.name.to_lowercase().replacen(' ', "-", 1))
    }

    /// `collected` by `usePluginTabs` only when `url_route` is present (`usePluginTabs.tsx:48`).
    pub fn tab_route(&self) -> Option<&str> {
        self.url_route.as_deref()
    }

    /// `getPluginIconSrc` (`utils/pluginIcon.ts:17-33`).
    pub fn icon_for(&self, dark: bool) -> Option<&str> {
        match dark {
            true => self.icon_dark_mode.as_deref().or(self.icon.as_deref()),
            false => self.icon.as_deref(),
        }
    }

    pub fn destination_str(&self) -> Option<&'static str> {
        self.destination.map(ExternalViewDestination::as_str)
    }
}

/// `destination` of an `ExternalViewResponse`. `base` is in the API's literal but a base external
/// view is never mounted (`BaseLayout` only mounts `react_apps`); it is kept for the wire type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalViewDestination {
    Nav,
    Dag,
    DagRun,
    Task,
    TaskInstance,
    Asset,
    Base,
}

impl ExternalViewDestination {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nav => "nav",
            Self::Dag => "dag",
            Self::DagRun => "dag_run",
            Self::Task => "task",
            Self::TaskInstance => "task_instance",
            Self::Asset => "asset",
            Self::Base => "base",
        }
    }
}

/// `ReactAppResponse`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ReactApp {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default)]
    pub icon_dark_mode: Option<String>,
    #[serde(default)]
    pub url_route: Option<String>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub nav_top_level: Option<bool>,
    #[serde(default)]
    pub applies_to: Option<AppliesTo>,
    #[serde(default)]
    pub show_icon_with_label: Option<bool>,
    #[serde(default)]
    pub bundle_url: String,
    #[serde(default)]
    pub destination: Option<ReactAppDestination>,
}

impl ReactApp {
    /// The same single-space fallback as [`ExternalView::route_key`].
    pub fn route_key(&self) -> String {
        self.url_route
            .clone()
            .unwrap_or_else(|| self.name.to_lowercase().replacen(' ', "-", 1))
    }

    pub fn tab_route(&self) -> Option<&str> {
        self.url_route.as_deref()
    }

    pub fn icon_for(&self, dark: bool) -> Option<&str> {
        match dark {
            true => self.icon_dark_mode.as_deref().or(self.icon.as_deref()),
            false => self.icon.as_deref(),
        }
    }

    pub fn destination_str(&self) -> Option<&'static str> {
        self.destination.map(ReactAppDestination::as_str)
    }
}

/// `destination` of a `ReactAppResponse`; the inline slots are the extra values over
/// [`ExternalViewDestination`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReactAppDestination {
    Nav,
    Dag,
    DagRun,
    Task,
    TaskInstance,
    Asset,
    Base,
    Dashboard,
    DagOverview,
    TaskOverview,
}

impl ReactAppDestination {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nav => "nav",
            Self::Dag => "dag",
            Self::DagRun => "dag_run",
            Self::Task => "task",
            Self::TaskInstance => "task_instance",
            Self::Asset => "asset",
            Self::Base => "base",
            Self::Dashboard => "dashboard",
            Self::DagOverview => "dag_overview",
            Self::TaskOverview => "task_overview",
        }
    }
}

/// `ui_actions` element: a discriminated union on `action_type`
/// (`components/PluginActions/types.ts:34-41`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action_type")]
pub enum PluginAction {
    #[serde(rename = "link")]
    Link(PluginLinkAction),
    #[serde(rename = "react")]
    React(PluginReactAction),
}

impl PluginAction {
    pub fn name(&self) -> &str {
        match self {
            Self::Link(action) => &action.name,
            Self::React(action) => &action.name,
        }
    }

    pub fn destination(&self) -> ActionDestination {
        match self {
            Self::Link(action) => action.destination,
            Self::React(action) => action.destination,
        }
    }

    pub fn destination_str(&self) -> &'static str {
        self.destination().as_str()
    }

    pub fn icon_for(&self, dark: bool) -> Option<&str> {
        let (icon, dark_icon) = match self {
            Self::Link(action) => (action.icon.as_deref(), action.icon_dark_mode.as_deref()),
            Self::React(action) => (action.icon.as_deref(), action.icon_dark_mode.as_deref()),
        };
        match dark {
            true => dark_icon.or(icon),
            false => icon,
        }
    }

    pub fn applies_to(&self) -> Option<&AppliesTo> {
        match self {
            Self::Link(action) => action.applies_to.as_ref(),
            Self::React(action) => action.applies_to.as_ref(),
        }
    }

    /// The `href` of a link action; `None` for a React action.
    pub fn href(&self) -> Option<&str> {
        match self {
            Self::Link(action) => Some(&action.href),
            Self::React(_) => None,
        }
    }

    /// The `bundle_url` of a React action; `None` for a link action.
    pub fn bundle_url(&self) -> Option<&str> {
        match self {
            Self::Link(_) => None,
            Self::React(action) => Some(&action.bundle_url),
        }
    }
}

/// `PluginLinkActionResponse`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PluginLinkAction {
    #[serde(default)]
    pub name: String,
    pub destination: ActionDestination,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default)]
    pub icon_dark_mode: Option<String>,
    #[serde(default)]
    pub applies_to: Option<AppliesTo>,
    #[serde(default)]
    pub href: String,
}

/// `PluginReactActionResponse`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PluginReactAction {
    #[serde(default)]
    pub name: String,
    pub destination: ActionDestination,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default)]
    pub icon_dark_mode: Option<String>,
    #[serde(default)]
    pub applies_to: Option<AppliesTo>,
    #[serde(default)]
    pub bundle_url: String,
}

/// The three destinations a `ui_actions` entry may have (`plugins_manager.py:389`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionDestination {
    #[default]
    Dag,
    DagRun,
    TaskInstance,
}

impl ActionDestination {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dag => "dag",
            Self::DagRun => "dag_run",
            Self::TaskInstance => "task_instance",
        }
    }
}

/// `FastAPIAppResponse`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FastApiApp {
    #[serde(default)]
    pub app: String,
    #[serde(default)]
    pub url_prefix: String,
    #[serde(default)]
    pub name: String,
}

/// `FastAPIRootMiddlewareResponse`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FastApiRootMiddleware {
    #[serde(default)]
    pub middleware: String,
    #[serde(default)]
    pub name: String,
}

/// `AppBuilderViewResponse`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AppBuilderView {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub view: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
}

/// `AppBuilderMenuItemResponse`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AppBuilderMenuItem {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub href: String,
    #[serde(default)]
    pub category: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> &'static str {
        r#"{
            "plugins": [{
                "name": "fixture",
                "macros": [],
                "flask_blueprints": [],
                "fastapi_apps": [],
                "fastapi_root_middlewares": [],
                "external_views": [{
                    "name": "My Fancy View",
                    "href": "/embedded",
                    "destination": "nav"
                }],
                "react_apps": [{
                    "name": "Overview",
                    "bundle_url": "/bundle.js",
                    "destination": "dag_overview",
                    "applies_to": {"dag.tags.name": ["ml"]}
                }],
                "ui_actions": [
                    {"name": "Runbook", "destination": "dag", "action_type": "link", "href": "/dags/{DAG_ID}"},
                    {"name": "Review", "destination": "task_instance", "action_type": "react", "bundle_url": "/review.js"}
                ],
                "appbuilder_views": [{"name": "Legacy"}],
                "appbuilder_menu_items": [],
                "global_operator_extra_links": [],
                "operator_extra_links": [],
                "source": "plugins/fixture.py",
                "listeners": [],
                "timetables": []
            }],
            "total_entries": 1
        }"#
    }

    #[test]
    fn decodes_the_upstream_response_shape() {
        let collection: PluginCollection = serde_json::from_str(fixture()).expect("decode");
        assert_eq!(collection.total_entries, 1);
        let plugin = &collection.plugins[0];
        assert_eq!(plugin.name, "fixture");
        assert!(plugin.has_named_appbuilder_view());
        assert_eq!(plugin.external_views[0].route_key(), "my-fancy view");
        assert_eq!(plugin.react_apps[0].destination_str(), Some("dag_overview"));
        assert_eq!(plugin.ui_actions[0].name(), "Runbook");
        assert_eq!(plugin.ui_actions[1].destination_str(), "task_instance");
        assert!(plugin.ui_actions[1].bundle_url().is_some());
        assert!(plugin.ui_actions[0].href().is_some());
    }

    #[test]
    fn a_react_app_route_falls_back_to_the_first_space_only() {
        let app = ReactApp {
            name: "My Fancy View".to_string(),
            ..Default::default()
        };
        assert_eq!(app.route_key(), "my-fancy view");
        assert_eq!(app.tab_route(), None);
    }

    #[test]
    fn icons_prefer_the_dark_variant_only_in_dark_mode() {
        let view = ExternalView {
            icon: Some("light.svg".into()),
            icon_dark_mode: Some("dark.svg".into()),
            ..Default::default()
        };
        assert_eq!(view.icon_for(false), Some("light.svg"));
        assert_eq!(view.icon_for(true), Some("dark.svg"));
        let light_only = ExternalView {
            icon: Some("light.svg".into()),
            ..Default::default()
        };
        assert_eq!(light_only.icon_for(true), Some("light.svg"));
    }

    #[test]
    fn missing_collections_default_to_empty() {
        let collection: PluginCollection =
            serde_json::from_str(r#"{"plugins":[{"name":"x"}]}"#).expect("decode");
        assert_eq!(collection.total_entries, 0);
        assert!(collection.plugins[0].react_apps.is_empty());
        assert!(collection.plugins[0].ui_actions.is_empty());
    }
}
