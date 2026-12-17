//! Plugin `ui_actions`: link actions natively, React actions through the island.
//!
//! Sources: `airflow-core/src/airflow/ui/src/components/PluginActions/*` and
//! `hooks/usePluginActions.ts`, `components/PluginActions/pluginActionContext.ts` (Airflow 3.4.0).
//!
//! - `link` actions are pure data/DOM and stay in Rust: template substitution, the URL scheme
//!   allowlist, internal-vs-external classification, `target="_blank"` plus `noopener
//!   noreferrer`, and the external badge.
//! - `react` actions get an Airflow-owned trigger button; the component mounts on the first click
//!   and stays mounted after `onClose`, exactly as `PluginReactAction.tsx` describes. Nothing is
//!   loaded for an action nobody clicks.
//! - the props come from the entity whose button was clicked, not the page URL. A table row's
//!   record wins for its entity; the route's Dag wins only when it is the same Dag
//!   (`pluginActionContext.ts`, `mergeAppliesToContext`).
//! - `applies_to` is display gating only, never authorization.

use dioxus::prelude::*;
use serde_json::Value;

use crate::plugins::applies_to::{
    AppliesToContext, EntityContext, is_visible, merge_applies_to_context,
};
use crate::plugins::catalog::PluginCatalog;
use crate::plugins::icons::{external_link_icon, plug_icon};
use crate::plugins::island::{self, IslandActionPayload, slot_id};
use crate::plugins::links::{CurrentLocation, internal_route_to, safe_external_url};
use crate::plugins::props::PluginProps;
use crate::plugins::template::{TemplateTokens, apply_plugin_template};
use crate::plugins::types::{ActionDestination, PluginAction, PluginResponse};

/// The entity a surface is rendering actions for.
///
/// Discriminated like `PluginActionEntity` in `components/PluginActions/types.ts:53-75`, so adding
/// a destination breaks the context construction rather than silently falling through.
#[derive(Clone, Debug, PartialEq)]
pub enum PluginActionEntity {
    Dag {
        dag: Value,
        /// The full `DAGDetailsResponse`; only the Dag detail page has it. A list row carries
        /// fewer fields and cannot stand in.
        dag_details: Option<Value>,
    },
    DagRun {
        dag_run: Value,
    },
    TaskInstance {
        task_instance: Value,
    },
}

impl PluginActionEntity {
    pub fn destination(&self) -> ActionDestination {
        match self {
            Self::Dag { .. } => ActionDestination::Dag,
            Self::DagRun { .. } => ActionDestination::DagRun,
            Self::TaskInstance { .. } => ActionDestination::TaskInstance,
        }
    }

    /// A stable, id-safe identity for the row, so two rows with the same action get two roots.
    fn key(&self) -> String {
        match self {
            Self::Dag { dag, .. } => string_field(dag, "dag_id").unwrap_or_default(),
            Self::DagRun { dag_run } => format!(
                "{}/{}",
                string_field(dag_run, "dag_id").unwrap_or_default(),
                string_field(dag_run, "dag_run_id").unwrap_or_default()
            ),
            Self::TaskInstance { task_instance } => format!(
                "{}/{}/{}/{}",
                string_field(task_instance, "dag_id").unwrap_or_default(),
                string_field(task_instance, "dag_run_id").unwrap_or_default(),
                string_field(task_instance, "task_id").unwrap_or_default(),
                string_field(task_instance, "map_index").unwrap_or_default()
            ),
        }
    }

    /// The record half of the scoping context (`pluginActionContext.ts`).
    pub fn applies_to(&self) -> EntityContext {
        match self {
            Self::Dag { dag, .. } => EntityContext {
                dag: Some(dag.clone()),
                ..Default::default()
            },
            Self::DagRun { dag_run } => EntityContext {
                dag_run: Some(dag_run.clone()),
                ..Default::default()
            },
            Self::TaskInstance { task_instance } => EntityContext {
                task_instance: Some(task_instance.clone()),
                ..Default::default()
            },
        }
    }

    /// The props a React action's component receives.
    pub fn plugin_props(&self) -> PluginProps {
        match self {
            Self::Dag { dag, dag_details } => PluginProps {
                dag: dag_details.clone(),
                dag_id: string_field(dag, "dag_id"),
                ..Default::default()
            },
            Self::DagRun { dag_run } => PluginProps {
                dag_id: string_field(dag_run, "dag_id"),
                dag_run: Some(dag_run.clone()),
                run_id: string_field(dag_run, "dag_run_id"),
                ..Default::default()
            },
            Self::TaskInstance { task_instance } => PluginProps {
                dag_id: string_field(task_instance, "dag_id"),
                map_index: string_field(task_instance, "map_index"),
                run_id: string_field(task_instance, "dag_run_id"),
                task_id: string_field(task_instance, "task_id"),
                task_instance: Some(task_instance.clone()),
                ..Default::default()
            },
        }
    }

    /// The tokens a link action's URL interpolates.
    pub fn tokens(&self) -> TemplateTokens {
        match self {
            Self::Dag { dag, .. } => TemplateTokens {
                dag_id: string_field(dag, "dag_id"),
                ..Default::default()
            },
            Self::DagRun { dag_run } => TemplateTokens {
                dag_id: string_field(dag_run, "dag_id"),
                run_id: string_field(dag_run, "dag_run_id"),
                ..Default::default()
            },
            Self::TaskInstance { task_instance } => TemplateTokens {
                dag_id: string_field(task_instance, "dag_id"),
                map_index: string_field(task_instance, "map_index"),
                region_id: string_field(task_instance, "region_id"),
                region_index: string_field(task_instance, "region_index"),
                run_id: string_field(task_instance, "dag_run_id"),
                task_id: string_field(task_instance, "task_id"),
                ..Default::default()
            },
        }
    }
}

/// JS `String(value)` for the id/number leaves these DTOs carry.
fn string_field(value: &Value, field: &str) -> Option<String> {
    match value.get(field)? {
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        _ => None,
    }
}

/// The subset of the trigger button's Chakra size that changes layout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PluginActionSize {
    Xs,
    #[default]
    Sm,
    Md,
}

impl PluginActionSize {
    const fn class(self) -> &'static str {
        match self {
            Self::Xs => "airflow-plugin-action--xs",
            Self::Sm => "airflow-plugin-action--sm",
            Self::Md => "airflow-plugin-action--md",
        }
    }
}

fn gather_actions(plugins: &[PluginResponse], destination: ActionDestination) -> Vec<PluginAction> {
    plugins
        .iter()
        .flat_map(|plugin| plugin.ui_actions.iter())
        .filter(|action| action.destination() == destination)
        .cloned()
        .collect()
}

/// The plugin actions for one entity, rendered after its built-in ones.
///
/// A deployment with no plugin actions returns before doing any per-row work. Pass `plugins` (or
/// the catalog override) once per page; a table row passes the same list down, as the upstream
/// provider does, so the cell does not rebuild on every refresh tick.
#[component]
pub fn PluginActions(
    entity: PluginActionEntity,
    #[props(default)] actions: Option<Vec<PluginAction>>,
    #[props(default)] plugins: Option<Vec<PluginResponse>>,
    #[props(default)] route_context: AppliesToContext,
    #[props(default)] theme: Option<Value>,
    #[props(default)] dark: bool,
    #[props(default)] size: PluginActionSize,
    /// The deployment origin, when a server render knows it; relative links are still internal
    /// without it, but an absolute same-origin link is classified as external.
    #[props(default)]
    origin: Option<String>,
    #[props(default = airflow_ui_api::base_path().to_string())] base_path: String,
    #[props(default)] current_path: Option<String>,
    #[props(default)] current_search: Option<String>,
) -> Element {
    let catalog = try_consume_context::<PluginCatalog>();
    let resolved = actions.unwrap_or_else(|| {
        let plugins = plugins
            .or_else(|| catalog.map(|catalog| catalog.plugins()))
            .unwrap_or_default();
        gather_actions(&plugins, entity.destination())
    });
    if resolved.is_empty() {
        return rsx! {};
    }

    let context = merge_applies_to_context(route_context, entity.applies_to());
    let destination = entity.destination().as_str();
    let visible: Vec<&PluginAction> = resolved
        .iter()
        .filter(|action| is_visible(*action, destination, &context))
        .collect();
    if visible.is_empty() {
        return rsx! {};
    }

    let props = entity.plugin_props();
    let tokens = entity.tokens();
    let key = entity.key();
    let location = current_path.as_deref().map(|pathname| CurrentLocation {
        pathname,
        search: current_search.as_deref().unwrap_or_default(),
    });

    rsx! {
        for action in visible {
            {
                let action = action.clone();
                match &action {
                    PluginAction::Link(link) => {
                        let href = apply_plugin_template(&link.href, &tokens);
                        match safe_external_url(&href) {
                            None => rsx! {},
                            Some(href) => {
                                let internal = internal_route_to(
                                    &href,
                                    origin.as_deref(),
                                    &base_path,
                                    location,
                                );
                                let label = link.name.clone();
                                match internal {
                                    Some(internal) => rsx! {
                                        a {
                                            class: "airflow-plugin-action {size.class()}",
                                            href: internal,
                                            aria_label: label.clone(),
                                            title: label,
                                            PluginActionIcon { action: action.clone(), dark }
                                        }
                                    },
                                    None => rsx! {
                                        a {
                                            class: "airflow-plugin-action {size.class()}",
                                            href,
                                            target: "_blank",
                                            rel: "noopener noreferrer",
                                            aria_label: label.clone(),
                                            title: label,
                                            PluginActionIcon { action: action.clone(), dark }
                                            span {
                                                class: "airflow-plugin-action__external",
                                                aria_hidden: "true",
                                                {external_link_icon()}
                                            }
                                        }
                                    },
                                }
                            }
                        }
                    }
                    PluginAction::React(react) => {
                        let id = slot_id("action", &react.name, Some(&key));
                        let trigger_id = format!("{id}-trigger");
                        let payload = IslandActionPayload {
                            id: id.clone(),
                            bundle_url: react.bundle_url.clone(),
                            name: react.name.clone(),
                            props: props.clone(),
                            theme: theme.clone(),
                        };
                        let trigger = trigger_id.clone();
                        rsx! {
                            button {
                                id: trigger_id.clone(),
                                r#type: "button",
                                class: "airflow-plugin-action {size.class()}",
                                aria_label: react.name.clone(),
                                aria_haspopup: "dialog",
                                aria_expanded: "false",
                                title: react.name.clone(),
                                onclick: move |_| {
                                    island::run(island::open_action_script(
                                        &trigger,
                                        &payload,
                                    ));
                                },
                                PluginActionIcon { action: action.clone(), dark }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `PluginActionIcon.tsx`: the plugin's own icon, or a generic plug. The image is `alt=""`
/// because the surrounding button already carries the action name.
#[component]
fn PluginActionIcon(action: PluginAction, #[props(default)] dark: bool) -> Element {
    match action.icon_for(dark) {
        Some(src) => rsx! {
            img {
                alt: "",
                src: src.to_string(),
                style: "height:1rem;width:1rem;",
            }
        },
        None => plug_icon(),
    }
}

/// The plugin host stylesheet. Rendered once by the shell's base slot; pages do not repeat it.
#[component]
pub fn PluginHostStyles() -> Element {
    rsx! {
        style { "data-airflow-plugin-host": "styles", dangerous_inner_html: crate::plugins::PLUGIN_HOST_CSS }
    }
}

/// The fixture action list used by SSR tests and by the documented plugin fixture.
pub fn fixture_actions() -> Vec<PluginAction> {
    serde_json::from_value(Value::Array(vec![
        serde_json::json!({
            "name": "Open DAG",
            "destination": "dag",
            "action_type": "link",
            "href": "/dags/{DAG_ID}?from={DAG_ID}"
        }),
        serde_json::json!({
            "name": "Runbook",
            "destination": "dag_run",
            "action_type": "link",
            "href": "https://example.com/runs/{RUN_ID}",
            "applies_to": { "state": ["failed"] }
        }),
        serde_json::json!({
            "name": "Review",
            "destination": "task_instance",
            "action_type": "react",
            "bundle_url": "/fixture/hitl-review.js",
            "applies_to": { "try_number": ["2"] }
        }),
    ]))
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dag() -> PluginActionEntity {
        PluginActionEntity::Dag {
            dag: json!({"dag_id": "etl", "tags": [{"name": "ml"}]}),
            dag_details: Some(json!({"dag_id": "etl", "schedule": "0 0 * * *"})),
        }
    }

    fn dag_run() -> PluginActionEntity {
        PluginActionEntity::DagRun {
            dag_run: json!({"dag_id": "etl", "dag_run_id": "manual__1", "state": "failed"}),
        }
    }

    fn task_instance() -> PluginActionEntity {
        PluginActionEntity::TaskInstance {
            task_instance: json!({
                "dag_id": "etl",
                "dag_run_id": "manual__1",
                "map_index": 3,
                "region_id": "region-1",
                "region_index": 2,
                "task_id": "consume",
                "try_number": 2,
            }),
        }
    }

    #[test]
    fn link_actions_are_native_and_escape_their_tokens() {
        let html = dioxus_ssr::render_element(rsx! {
            PluginActions { entity: dag(), actions: Some(fixture_actions()) }
        });
        assert!(html.contains(r#"aria-label="Open DAG""#), "{html}");
        assert!(html.contains(r#"href="/dags/etl?from=etl""#), "{html}");
        assert!(
            !html.contains("Open DAG</a>"),
            "no text label in an icon button"
        );
        assert!(html.contains("airflow-plugin-action--sm"));
    }

    #[test]
    fn external_links_open_a_new_tab_with_a_badge() {
        let html = dioxus_ssr::render_element(rsx! {
            PluginActions {
                entity: dag_run(),
                actions: Some(fixture_actions()),
                origin: Some("https://airflow.example.com".to_string()),
            }
        });
        assert!(
            html.contains(r#"href="https://example.com/runs/manual__1""#),
            "{html}"
        );
        assert!(html.contains(r#"target="_blank""#));
        assert!(html.contains(r#"rel="noopener noreferrer""#));
        assert!(html.contains("plugin-action-external-indicator"));
    }

    #[test]
    fn applies_to_keeps_hidden_actions_out_and_waits_for_context() {
        let visible = dioxus_ssr::render_element(rsx! {
            PluginActions { entity: dag_run(), actions: Some(fixture_actions()) }
        });
        assert!(visible.contains("Runbook"), "{visible}");

        let hidden = dioxus_ssr::render_element(rsx! {
            PluginActions {
                entity: PluginActionEntity::DagRun {
                    dag_run: json!({"dag_id": "etl", "dag_run_id": "manual__2", "state": "success"}),
                },
                actions: Some(fixture_actions()),
            }
        });
        assert!(!hidden.contains("Runbook"), "{hidden}");

        let loading = dioxus_ssr::render_element(rsx! {
            PluginActions {
                entity: dag_run(),
                actions: Some(fixture_actions()),
                route_context: AppliesToContext { is_loading: true, ..Default::default() },
            }
        });
        assert!(!loading.contains("Runbook"), "{loading}");
    }

    #[test]
    fn react_actions_render_an_airflow_trigger_only() {
        let html = dioxus_ssr::render_element(rsx! {
            PluginActions { entity: task_instance(), actions: Some(fixture_actions()) }
        });
        assert!(html.contains(r#"aria-label="Review""#), "{html}");
        assert!(html.contains(r#"aria-haspopup="dialog""#));
        assert!(html.contains(r#"aria-expanded="false""#));
        assert!(
            html.contains(r#"id="airflow-plugin-action-review-etl-manual-1-consume-3-trigger""#),
            "{html}"
        );
        assert!(
            !html.contains("plugin-host.js"),
            "the island loads on click"
        );
    }

    #[test]
    fn a_react_action_gets_the_entity_and_region_tokens() {
        let entity = task_instance();
        let props = entity.plugin_props();
        assert_eq!(props.map_index.as_deref(), Some("3"));
        assert_eq!(props.run_id.as_deref(), Some("manual__1"));
        assert!(props.task_instance.is_some());
        let tokens = entity.tokens();
        assert_eq!(tokens.region_id.as_deref(), Some("region-1"));
        assert_eq!(tokens.region_index.as_deref(), Some("2"));
    }

    #[test]
    fn dag_actions_use_the_details_record_like_the_header_card() {
        let entity = dag();
        let props = entity.plugin_props();
        assert_eq!(
            props.dag.as_ref().and_then(|dag| dag.get("schedule")),
            Some(&json!("0 0 * * *"))
        );
        assert_eq!(props.dag_id.as_deref(), Some("etl"));
    }

    #[test]
    fn an_action_with_no_safe_href_renders_nothing() {
        let actions: Vec<PluginAction> = serde_json::from_value(json!([{
            "name": "Bad",
            "destination": "dag",
            "action_type": "link",
            "href": "javascript:alert(1)"
        }]))
        .expect("action");
        let html = dioxus_ssr::render_element(rsx! {
            PluginActions { entity: dag(), actions: Some(actions) }
        });
        assert!(!html.contains("Bad"), "{html}");
    }

    #[test]
    fn the_host_stylesheet_renders_once_with_the_slot_and_action_classes() {
        let html = dioxus_ssr::render_element(rsx! {
            PluginHostStyles {}
        });
        assert!(html.contains("airflow-plugin-slot--inline"), "{html}");
        assert!(html.contains("airflow-plugin-action"), "{html}");
        assert!(
            html.contains(r#"data-airflow-plugin-host="styles""#),
            "{html}"
        );
    }

    #[test]
    fn action_props_are_serialized_for_the_island() {
        let payload = IslandActionPayload {
            id: "x".into(),
            bundle_url: "/b.js".into(),
            name: "Review".into(),
            props: task_instance().plugin_props(),
            theme: None,
        };
        let json = serde_json::to_value(payload).expect("serialize");
        assert_eq!(json["props"]["dagId"], json!("etl"));
        assert_eq!(json["props"]["mapIndex"], json!("3"));
    }
}
