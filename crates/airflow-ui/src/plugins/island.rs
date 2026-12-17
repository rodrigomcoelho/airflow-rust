//! The Rust side of the React island contract.
//!
//! ADR-110: plugin React content is mounted by a small, permanent React island loaded from
//! `/static/rust-ui/plugin-host/plugin-host.js`. The Rust component reserves an empty DOM slot in
//! SSR and the first client render, then calls `mountView` from a `use_effect`; the island is
//! never imported on the server (`ui-plugins-and-ui-switch.md` §3.2/§3.7, traps 21).
//!
//! The payloads here are the entire contract:
//!
//! ```text
//! mountView(element, { bundleUrl, name, destination, props, theme })
//! unmount(id)
//! openAction({ id, bundleUrl, name, props, theme, trigger })
//! closeAction(id)
//! ```
//!
//! Slots and actions use deterministic ids derived from the plugin name and entity identifiers,
//! not a per-render counter: SSR HTML and the hydrating client must produce the same id.

use serde::Serialize;
use serde_json::Value;

use crate::plugins::props::PluginProps;

/// Where `dx build` (or the documented island build) publishes the island, relative to the
/// deployment root. The api-server serves `DIOXUS_PUBLIC_PATH` under `/static/rust-ui/`.
pub const ISLAND_URL: &str = "/static/rust-ui/plugin-host/plugin-host.js";

/// `mountView` options, minus the element (found by id).
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IslandMountPayload {
    pub bundle_url: String,
    pub name: String,
    pub destination: String,
    pub props: PluginProps,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub theme: Option<Value>,
}

/// `openAction` options, minus the trigger element (found by id).
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IslandActionPayload {
    pub id: String,
    pub bundle_url: String,
    pub name: String,
    pub props: PluginProps,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub theme: Option<Value>,
}

/// A DOM-id-safe, deterministic identifier for a plugin name and optional entity key.
///
/// React app names and React action names are unique across a deployment (the Python loader keeps
/// `react_component_owners`), so name plus entity is enough for a row's action button.
pub fn slot_id(prefix: &str, name: &str, entity: Option<&str>) -> String {
    let mut id = format!("airflow-plugin-{prefix}-{}", slug(name));
    if let Some(entity) = entity.filter(|entity| !entity.is_empty()) {
        id.push('-');
        id.push_str(&slug(entity));
    }
    id
}

fn slug(value: &str) -> String {
    let mut slug = String::with_capacity(value.len());
    let mut last_was_separator = false;
    for character in value.chars() {
        if character.is_ascii_alphanumeric() {
            slug.push(character.to_ascii_lowercase());
            last_was_separator = false;
        } else if !last_was_separator {
            slug.push('-');
            last_was_separator = true;
        }
    }
    let trimmed = slug.trim_matches('-');
    if trimmed.is_empty() {
        "plugin".to_string()
    } else {
        trimmed.to_string()
    }
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
}

fn json_value<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_string())
}

/// Loads the island (once per document) and mounts one view into `element_id`.
pub fn mount_script(element_id: &str, payload: &IslandMountPayload) -> String {
    let element = json_string(element_id);
    let payload = json_value(payload);
    let island = json_string(&airflow_ui_api::with_base(ISLAND_URL));
    format!(
        "(async () => {{\
           try {{\
             const host = globalThis.__airflowPluginHost ??= await import({island});\
             host.mountView(document.getElementById({element}), {payload});\
           }} catch (error) {{ console.error('Airflow plugin host failed to load:', error); }}\
         }})();"
    )
}

/// Unmounts the view registered under `element_id`, if any.
pub fn unmount_script(element_id: &str) -> String {
    let element = json_string(element_id);
    format!("globalThis.__airflowPluginHost?.unmount({element});")
}

/// Loads the island if needed and opens (or re-opens) a React action's surface.
pub fn open_action_script(trigger_id: &str, payload: &IslandActionPayload) -> String {
    let trigger = json_string(trigger_id);
    let payload = json_value(payload);
    let island = json_string(&airflow_ui_api::with_base(ISLAND_URL));
    format!(
        "(async () => {{\
           try {{\
             const host = globalThis.__airflowPluginHost ??= await import({island});\
             host.openAction({{ ...{payload}, trigger: document.getElementById({trigger}) }});\
           }} catch (error) {{ console.error('Airflow plugin action failed to load:', error); }}\
         }})();"
    )
}

/// Tells an opened action to close without unmounting it (upstream keeps it mounted).
pub fn close_action_script(action_id: &str) -> String {
    let action = json_string(action_id);
    format!("globalThis.__airflowPluginHost?.closeAction({action});")
}

/// Runs a script in the browser. On the server this is a no-op; the plugin slot is SSR-empty.
pub fn run(script: String) {
    #[cfg(target_arch = "wasm32")]
    {
        let _ = dioxus::document::eval(&script);
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let _ = script;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ids_are_deterministic_and_dom_safe() {
        assert_eq!(
            slot_id("slot", "HITL Review", None),
            "airflow-plugin-slot-hitl-review"
        );
        assert_eq!(
            slot_id("action", "Runbook", Some("etl_sales/manual__1")),
            "airflow-plugin-action-runbook-etl-sales-manual-1"
        );
        assert_eq!(slot_id("slot", "***", None), "airflow-plugin-slot-plugin");
        assert_eq!(
            slot_id("slot", "My Fancy View", None),
            "airflow-plugin-slot-my-fancy-view"
        );
    }

    #[test]
    fn the_mount_script_embeds_the_payload_as_json() {
        let payload = IslandMountPayload {
            bundle_url: "/fixture/react-apps.js".into(),
            name: "fixture".into(),
            destination: "dag_overview".into(),
            props: PluginProps {
                dag_id: Some("etl".into()),
                ..Default::default()
            },
            theme: Some(json!({"tokens": null})),
        };
        let script = mount_script("airflow-plugin-slot-fixture", &payload);
        assert!(script.contains(r#""bundleUrl":"/fixture/react-apps.js""#));
        assert!(script.contains(r#""dagId":"etl""#));
        assert!(script.contains("document.getElementById(\"airflow-plugin-slot-fixture\")"));
        assert!(script.contains(ISLAND_URL));
    }

    #[test]
    fn scripts_close_over_the_id_safely() {
        let script = unmount_script("a\"b");
        assert!(script.contains(r#""a\"b""#));
        let script = close_action_script("x");
        assert_eq!(
            script,
            r#"globalThis.__airflowPluginHost?.closeAction("x");"#
        );
    }
}
