//! The Asset Events panel beside the historical metrics (`components/Assets/AssetEvents.tsx`).
//!
//! A card-mode DataTable: a brand badge with the total, the `Asset Events` heading and the
//! Newest/Oldest select in the header. Each card is `AssetEvent.tsx`: timestamp, asset link,
//! source Dag run link (or `API`/`Trigger` when the event came from the REST API or a trigger) and
//! the triggering/included Dag run rows.

use dioxus::prelude::*;

use airflow_ui_api::dto::dashboard::{AssetEvent, AssetEventCollection, DagRunAssetReference};
use airflow_ui_kit::components::{BadgeSize, StateBadge, Time};
use airflow_ui_kit::state::TaskState;
use airflow_ui_kit::table::{DataTable, DataTableRow, TableDisplay, format_number};

use crate::shell::context::use_shell;
use crate::shell::table_labels;

use super::ChevronDown;
use super::icons::fi_database;

#[component]
pub(crate) fn AssetEvents(
    data: Option<AssetEventCollection>,
    loading: bool,
    order: String,
    on_order: EventHandler<String>,
) -> Element {
    let shell = use_shell();
    let mut menu_open = use_signal(|| false);
    let asset_events = data
        .as_ref()
        .map(|data| data.asset_events.clone())
        .unwrap_or_default();
    let total = data.as_ref().map(|data| data.total_entries).unwrap_or(0);
    let rows = asset_events
        .into_iter()
        .map(|event| {
            DataTableRow::new(event.id.to_string(), Vec::new())
                .with_card(rsx! { AssetEventCard { event } })
        })
        .collect::<Vec<_>>();
    let sort_label = if order.starts_with('-') {
        shell.t("dashboard", "sortBy.newestFirst")
    } else {
        shell.t("dashboard", "sortBy.oldestFirst")
    };
    let model_name = shell.t_args(
        "common",
        "assetEvent",
        &airflow_ui_i18n::TranslateArgs::new().count(total as f64),
    );
    let heading = rsx! {
        div { class: "dashboard-asset-heading-row",
            StateBadge {
                state: None,
                palette: airflow_ui_kit::state::Palette::Brand,
                size: BadgeSize::Md,
                show_icon: false,
                children: rsx! {
                    {fi_database("1em")}
                    "{format_number(total.max(0) as usize)}"
                },
            }
            h2 { class: "dashboard-asset-heading", "{shell.t_args(\"common\", \"assetEvent\", &airflow_ui_i18n::TranslateArgs::new().count(total as f64))}" }
        }
    };
    let actions = rsx! {
        div { class: "dashboard-asset-sort", "data-testid": "asset-sort-duration",
            div { class: "dashboard-select-anchor",
                button {
                    r#type: "button",
                    class: "dashboard-select-trigger",
                    aria_haspopup: "listbox",
                    aria_expanded: menu_open(),
                    onclick: move |_| menu_open.toggle(),
                    span { class: "dashboard-select-value", "{sort_label}" }
                    span { class: "dashboard-select-indicator", aria_hidden: "true",
                        ChevronDown {}
                    }
                }
                if menu_open() {
                    div { class: "dashboard-select-popup", role: "listbox",
                        for (value, label) in [
                            ("-timestamp", shell.t("dashboard", "sortBy.newestFirst")),
                            ("timestamp", shell.t("dashboard", "sortBy.oldestFirst")),
                        ] {
                            button {
                                r#type: "button",
                                role: "option",
                                class: "dashboard-select-option",
                                aria_selected: order == value,
                                onclick: move |_| {
                                    on_order.call(value.to_string());
                                    menu_open.set(false);
                                },
                                "{label}"
                            }
                        }
                    }
                }
            }
        }
    };
    rsx! {
        div { class: "dashboard-asset-events",
            DataTable {
                columns: Vec::new(),
                rows,
                model_name,
                display_mode: TableDisplay::Card,
                is_loading: loading,
                skeleton_count: 5,
                total: (!loading).then_some(total.max(0) as usize),
                hide_row_count_heading: true,
                heading_extra: heading,
                presentation_actions: actions,
                no_rows_message: rsx! { "{shell.t(\"dashboard\", \"noAssetEvents\")}" },
                card_skeleton: rsx! { div { class: "dashboard-asset-skeleton" } },
                labels: table_labels(&shell),
            }
        }
    }
}

#[component]
fn AssetEventCard(event: AssetEvent) -> Element {
    let shell = use_shell();
    let extra = event.extra.as_ref();
    let from_rest_api = extra
        .and_then(|extra| extra.get("from_rest_api"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let from_trigger = extra
        .and_then(|extra| extra.get("from_trigger"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let source = if from_rest_api {
        Some("API")
    } else if from_trigger {
        Some("Trigger")
    } else {
        None
    };
    let task_href = event.source_run_id.as_ref().map(|run_id| {
        let map_index = if event.source_map_index > -1 {
            format!("/mapped/{}", event.source_map_index)
        } else {
            String::new()
        };
        format!(
            "/dags/{}/runs/{run_id}/tasks/{}{map_index}",
            event.source_dag_id.as_deref().unwrap_or_default(),
            event.source_task_id.as_deref().unwrap_or_default(),
        )
    });
    let triggered: Vec<DagRunAssetReference> = event
        .created_dagruns
        .iter()
        .filter(|run| run.triggering)
        .cloned()
        .collect();
    let included: Vec<DagRunAssetReference> = event
        .created_dagruns
        .iter()
        .filter(|run| !run.triggering)
        .cloned()
        .collect();

    rsx! {
        div { class: "dashboard-asset-card",
            p { class: "dashboard-asset-time",
                Time {
                    datetime: Some(event.timestamp.clone()),
                    timezone: shell.timezone(),
                }
            }
            div { class: "dashboard-asset-name-row",
                span { class: "dashboard-asset-icon", aria_hidden: "true", {fi_database("1em")} }
                a { class: "dashboard-link dashboard-asset-name", href: airflow_ui_api::with_base(format!("/assets/{}", event.asset_id)),
                    "{event.name.clone().unwrap_or_default()}"
                }
            }
            div { class: "dashboard-asset-source-row",
                span { "{shell.t(\"dashboard\", \"source\")}: " }
                if let Some(source) = source {
                    "{source}"
                } else if let Some(href) = task_href {
                    a { class: "dashboard-link", href: airflow_ui_api::with_base(&href),
                        "{event.source_dag_id.clone().unwrap_or_default()}"
                    }
                }
            }
            if !triggered.is_empty() {
                DagRunGroup { runs: triggered, prefix: shell.t("common", "triggered") }
            }
            if !included.is_empty() {
                DagRunGroup { runs: included, prefix: shell.t("common", "includedIn") }
            }
            if let Some(partition_key) = event.partition_key {
                div { class: "dashboard-asset-partition",
                    "{shell.t(\"common\", \"dagRun.partitionKey\")}: {partition_key}"
                }
            }
        }
    }
}

#[component]
fn DagRunGroup(runs: Vec<DagRunAssetReference>, prefix: String) -> Element {
    let shell = use_shell();
    let count = runs.len();
    if count == 1 {
        let run = &runs[0];
        return rsx! {
            div { class: "dashboard-asset-runs",
                p { class: "dashboard-asset-run-label",
                    "{prefix} {shell.t_args(\"common\", \"dagRun_one\", &airflow_ui_i18n::TranslateArgs::new().count(1.0))}: "
                }
                StateBadge {
                    state: TaskState::from_api(&run.state),
                    show_icon: true,
                }
                a { class: "dashboard-asset-run-link", href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}", run.dag_id, run.run_id)),
                    "{run.dag_id}"
                }
            }
        };
    }
    let label = shell.t_args(
        "common",
        "dagRun_other",
        &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
    );
    rsx! {
        div { class: "dashboard-asset-runs",
            button { class: "dashboard-asset-runs-button", r#type: "button",
                "{format_number(count)} {prefix} {label}"
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shell::context::provide_shell_with;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;

    #[component]
    fn Fixture(children: Element) -> Element {
        let _ = provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    #[test]
    fn the_card_renders_the_triggering_and_included_groups() {
        let event = AssetEvent {
            id: 970002,
            asset_id: 920002,
            uri: Some("s3://ui-parity/curated/orders".into()),
            name: Some("ui_parity_curated_orders".into()),
            group: Some("asset".into()),
            extra: Some(serde_json::json!({})),
            source_task_id: Some("load".into()),
            source_dag_id: Some("ui_parity_healthy".into()),
            source_run_id: Some("scheduled__2026-01-15T06:00:00+00:00".into()),
            source_map_index: -1,
            source_task_instance_id: None,
            source_region_id: None,
            source_region_index: None,
            created_dagruns: vec![DagRunAssetReference {
                run_id: "scheduled__2026-01-15T06:00:00+00:00".into(),
                dag_id: "ui_parity_healthy".into(),
                logical_date: None,
                start_date: None,
                end_date: None,
                state: "success".into(),
                data_interval_start: None,
                data_interval_end: None,
                partition_key: None,
                triggering: true,
            }],
            timestamp: "2026-01-15T06:00:40Z".into(),
            partition_key: None,
        };
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { AssetEventCard { event } }
        });
        assert!(html.contains("Triggered Dag Run"), "{html}");
        assert!(!html.contains("Included in Dag Run"), "{html}");
    }
}
