//! Mounts one `react_apps` contribution into a reserved, SSR-empty slot.
//!
//! Source: `airflow-core/src/airflow/ui/src/pages/ReactPlugin.tsx` (Airflow 3.4.0). The component
//! keeps upstream's contract and failure behavior:
//!
//! - the slot is empty in SSR and on the first client render, then the island mounts in an
//!   effect, so hydration never sees plugin markup the server did not produce;
//! - a bundle that fails to import leaves the slot empty and logs to the console; a plugin that
//!   will not load is a deployment problem, not this page's (`ReactPlugin.tsx:80-89`);
//! - a `base` app gets no spinner because it sits above every page (`ReactPlugin.tsx:152-153`).
//!
//! The island itself resolves `bundle_url` against `document.baseURI`, clears the shared
//! `AirflowPlugin` slot, caches the component by bundle URL and name, and wraps it in the host's
//! Chakra system/Router/error boundary.

use dioxus::prelude::*;
use serde_json::Value;

use crate::plugins::island::{self, IslandMountPayload};
use crate::plugins::props::PluginProps;
use crate::plugins::types::ReactApp;

/// A mounted React app. The caller chooses the slot class (`inline` vs full-page).
#[component]
pub fn ReactPluginMount(
    id: String,
    react_app: ReactApp,
    #[props(default)] props: PluginProps,
    #[props(default)] theme: Option<Value>,
    #[props(default = "airflow-plugin-slot airflow-plugin-slot--inline".to_string())] class: String,
) -> Element {
    let payload = IslandMountPayload {
        bundle_url: react_app.bundle_url.clone(),
        name: react_app.name.clone(),
        destination: react_app.destination_str().unwrap_or("base").to_string(),
        props,
        theme,
    };
    let mount = island::mount_script(&id, &payload);
    // `use_effect` runs after every render; `mountView` updates the existing root with the new
    // payload, so plugin state survives parent refreshes. A changed id (the same component slot
    // now hosts a different plugin) unmounts the old root first.
    let mut mounted_id = use_signal(|| None::<String>);
    let effect_id = id.clone();
    use_effect(move || {
        let previous = mounted_id.peek().clone();
        if previous.as_deref() != Some(effect_id.as_str()) {
            if let Some(previous) = previous {
                island::run(island::unmount_script(&previous));
            }
            mounted_id.set(Some(effect_id.clone()));
        }
        island::run(mount.clone());
    });

    use_drop(move || {
        if let Some(id) = mounted_id.peek().clone() {
            island::run(island::unmount_script(&id));
        }
    });

    let destination = react_app.destination_str().unwrap_or("base");
    rsx! {
        div {
            id: id.clone(),
            class,
            "data-plugin-slot": "react-app",
            "data-plugin-name": react_app.name.clone(),
            "data-plugin-destination": destination,
            "data-plugin-bundle-url": react_app.bundle_url.clone(),
        }
    }
}

/// A route-level React app (`ExternalView` mounts this): fill the content box.
#[component]
pub fn ReactPluginView(
    react_app: ReactApp,
    #[props(default)] props: PluginProps,
    #[props(default)] theme: Option<Value>,
) -> Element {
    let id = island::slot_id("page", &react_app.name, None);
    rsx! {
        ReactPluginMount {
            id,
            react_app,
            props,
            theme,
            class: "airflow-plugin-slot airflow-plugin-slot--page",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::types::ReactAppDestination;

    fn app() -> ReactApp {
        ReactApp {
            name: "Fixture Overview".into(),
            bundle_url: "/fixture/react-apps.js".into(),
            destination: Some(ReactAppDestination::DagOverview),
            ..Default::default()
        }
    }

    #[test]
    fn the_slot_reserves_an_ssr_empty_container() {
        let html = dioxus_ssr::render_element(rsx! {
            ReactPluginMount { id: "slot-1".to_string(), react_app: app() }
        });
        assert!(html.contains(r#"id="slot-1""#), "{html}");
        assert!(html.contains(r#"data-plugin-slot="react-app""#));
        assert!(html.contains(r#"data-plugin-name="Fixture Overview""#));
        assert!(html.contains(r#"data-plugin-destination="dag_overview""#));
        assert!(html.contains(r#"data-plugin-bundle-url="/fixture/react-apps.js""#));
        assert!(!html.contains("plugin-host.js"), "no island script in SSR");
    }
}
