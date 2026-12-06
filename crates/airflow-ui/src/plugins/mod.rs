//! UI plugins: the React island contract, external views, actions, `applies_to` and plugin tabs.
//!
//! Airflow 3.4.0 plugins contribute UI through `GET /api/v2/plugins`
//! (`api_fastapi/core_api/routes/public/plugins.py`). The Dioxus UI keeps every contribution
//! working without reimplementing plugin code:
//!
//! - [`catalog`] fetches the list once through the data layer and shares it above the router;
//! - [`slot`] and [`react_plugin`] mount inline `react_apps` through the React island
//!   (ADR-110, `docs/research/ui-plugins-and-ui-switch.md` §3.2);
//! - [`iframe`] and [`external_view`] port `pages/Iframe.tsx` and `pages/ExternalView.tsx`,
//!   including deep links and the `legacy-fab-views` virtual page;
//! - [`actions`] renders `ui_actions`; link actions are native DOM, React actions open through
//!   the island on click;
//! - [`applies_to`] is a faithful port of `utils/pluginAppliesTo.ts`;
//! - [`tabs`] builds the plugin tab strip from `hooks/usePluginTabs.tsx`.
//!
//! The island source lives in `crates/airflow-ui/plugin-host/` and is published to
//! `/static/rust-ui/plugin-host/plugin-host.js`. It is the only JavaScript in the Rust UI: plugin
//! components are React components in the Airflow 3.4.0 Chakra/Emotion world
//! (`docs/DECISIONS.md` ADR-110). Everything else in this module is plain Rust.
//!
//! `applies_to` is display gating only, never authorization
//! (`docs/administration-and-deployment/plugins.rst`, "Security").

pub mod actions;
pub mod applies_to;
pub mod catalog;
pub mod external_view;
pub mod icons;
pub mod iframe;
pub mod island;
pub mod links;
pub mod props;
pub mod react_plugin;
pub mod slot;
pub mod tabs;
pub mod template;
pub mod types;

pub use actions::{PluginActionEntity, PluginActionSize, PluginActions, PluginHostStyles};
pub use applies_to::{
    AppliesToContext, EntityContext, filter_visible, has_criteria, is_pending, is_visible,
    matches_applies_to, merge_applies_to_context, scoped_views,
};
pub use catalog::{
    PluginCatalog, PluginCatalogProvider, plugin_list_key, use_client_plugins, use_plugins,
};
pub use external_view::{ExternalViewPage, LEGACY_FAB_HREF, LEGACY_FAB_PAGE, legacy_fab_view};
pub use iframe::{DEFAULT_SANDBOX, EXTERNAL_VIEW_SANDBOX, Iframe};
pub use island::{ISLAND_URL, IslandActionPayload, IslandMountPayload};
pub use props::{PluginParams, PluginProps};
pub use react_plugin::{ReactPluginMount, ReactPluginView};
pub use slot::{BASE, DAG_OVERVIEW, DASHBOARD, PluginSlot, TASK_OVERVIEW};
pub use tabs::{PluginTab, PluginTabs, plugin_tabs};
pub use template::{TemplateTokens, apply_plugin_template};
pub use types::{
    ActionDestination, AppliesTo, ExternalView, ExternalViewDestination, PluginAction,
    PluginCollection, PluginResponse, ReactApp, ReactAppDestination,
};

/// The host stylesheet: plugin slots, trigger buttons, tabs, the progress bar and iframe frames.
///
/// It is rendered once by [`PluginHostStyles`] rather than added to the shell's global CSS so
/// this unit stays inside its module. Every value is a Chakra token variable, like the shell.
/// Sources: `components/PluginActions/*`, `hooks/usePluginTabs.tsx`,
/// `system-components/ProgressBar.tsx`, `pages/ExternalView.tsx` (Airflow 3.4.0).
pub const PLUGIN_HOST_CSS: &str = r#"
/* An inline plugin participates in the page layout as if the wrapper were not there
   (`ReactPlugin` renders the component directly; the wrapper only carries the mount id). */
.airflow-plugin-slot--inline { display: contents; }
.airflow-plugin-slot--page { display: block; height: 100%; min-height: 0; }

/* `ExternalView` uses `Box flexGrow=1 height=100% m=-2 minHeight=0` (ExternalView.tsx:69-78). */
.airflow-plugin-frame-wrap {
  flex-grow: 1;
  height: 100%;
  min-height: 0;
  margin: calc(var(--chakra-spacing-2) * -1);
}
.airflow-plugin-frame { display: block; width: 100%; height: 100%; border: none; }

/* `IconButton` shape used by link and React actions (`PluginLinkAction.tsx`, `PluginReactAction.tsx`). */
.airflow-plugin-action {
  position: relative;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  border: none;
  border-radius: var(--chakra-radii-md);
  background: transparent;
  color: var(--chakra-colors-fg-muted);
  cursor: pointer;
}
.airflow-plugin-action:hover { background: var(--chakra-colors-bg-subtle); color: var(--chakra-colors-fg); }
.airflow-plugin-action:focus-visible { outline: 2px solid var(--chakra-colors-brand-focus-ring); outline-offset: 2px; }
.airflow-plugin-action--xs { width: var(--chakra-sizes-6); height: var(--chakra-sizes-6); }
.airflow-plugin-action--sm { width: var(--chakra-sizes-8); height: var(--chakra-sizes-8); }
.airflow-plugin-action--md { width: var(--chakra-sizes-10); height: var(--chakra-sizes-10); }
.airflow-plugin-action__icon { width: 1rem; height: 1rem; }
.airflow-plugin-action__external { position: absolute; top: 2px; right: 2px; color: var(--chakra-colors-fg-muted); }

/* `PluginTabs`: measured from `DagsLayout`'s tab strip; the label and icon match `usePluginTabs`. */
.airflow-plugin-tabs {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--chakra-spacing-4);
  margin-block-end: var(--chakra-spacing-2);
  border-bottom: 1px solid var(--chakra-colors-border);
}
.airflow-plugin-tab {
  display: inline-flex;
  align-items: center;
  gap: var(--chakra-spacing-2);
  padding-block: var(--chakra-spacing-2);
  color: var(--chakra-colors-fg-muted);
  font-size: var(--chakra-font-sizes-sm);
  border-bottom: 2px solid transparent;
}
.airflow-plugin-tab:hover { color: var(--chakra-colors-fg); }
.airflow-plugin-tab--active { color: var(--chakra-colors-fg); border-bottom-color: var(--chakra-colors-brand-solid); }

/* `ProgressBar`: 2 px indeterminate bar (`system-components/ProgressBar.tsx`). */
.airflow-plugin-progress { height: 2px; width: 100%; overflow: hidden; background: var(--chakra-colors-brand-subtle); }
.airflow-plugin-progress__bar {
  height: 100%;
  width: 40%;
  background: var(--chakra-colors-brand-solid);
  animation: airflow-plugin-progress 1.2s ease-in-out infinite;
}
@keyframes airflow-plugin-progress {
  from { transform: translateX(-100%); }
  to { transform: translateX(250%); }
}
@media (prefers-reduced-motion: reduce) {
  .airflow-plugin-progress__bar { animation: none; width: 100%; opacity: 0.5; }
}
"#;

#[cfg(test)]
mod tests {
    use super::*;

    /// The checked-in golden response of the fixture plugin
    /// (`harness/fixtures/plugins/plugin_fixture.py`). It exercises every UI extension type, so
    /// the Rust side is tested against the same shape a deployment serves.
    const FIXTURE: &str = include_str!("../../../../harness/fixtures/plugins/plugin_fixture.json");

    fn fixture() -> PluginCollection {
        serde_json::from_str(FIXTURE).expect("fixture response decodes")
    }

    #[test]
    fn the_fixture_decodes_every_ui_extension_type() {
        let collection = fixture();
        let plugin = &collection.plugins[0];
        assert_eq!(plugin.name, "plugin_fixture");
        assert!(!plugin.external_views.is_empty(), "external_views");
        assert!(!plugin.react_apps.is_empty(), "react_apps");
        assert!(!plugin.ui_actions.is_empty(), "ui_actions");
        assert!(plugin.has_named_appbuilder_view(), "appbuilder_views");
        assert!(!plugin.fastapi_apps.is_empty(), "fastapi_apps");
    }

    #[test]
    fn the_hitl_review_action_is_the_first_parity_case() {
        let collection = fixture();
        let review = collection.plugins[0]
            .ui_actions
            .iter()
            .find(|action| action.name() == "HITL Review")
            .expect("the fixture ships the HITL Review action");
        assert_eq!(review.destination_str(), "task_instance");
        assert!(review.bundle_url().is_some());
        assert!(matches!(review, PluginAction::React(_)));
    }

    #[test]
    fn every_react_app_destination_is_covered() {
        let collection = fixture();
        let destinations: Vec<&str> = collection.plugins[0]
            .react_apps
            .iter()
            .filter_map(ReactApp::destination_str)
            .collect();
        for destination in [
            "base",
            "dashboard",
            "dag_overview",
            "task_overview",
            "nav",
            "dag_run",
        ] {
            assert!(destinations.contains(&destination), "missing {destination}");
        }
    }

    #[test]
    fn the_stylesheet_keeps_the_slot_contract() {
        assert!(PLUGIN_HOST_CSS.contains(".airflow-plugin-slot--inline { display: contents; }"));
        assert!(PLUGIN_HOST_CSS.contains(".airflow-plugin-action"));
        assert!(PLUGIN_HOST_CSS.contains("prefers-reduced-motion"));
    }
}
