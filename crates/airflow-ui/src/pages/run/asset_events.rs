//! RT-12: the run Asset Events tab.
//!
//! Ports `pages/Run/AssetEvents.tsx` with `components/Assets/AssetEvents.tsx` and `AssetEvent.tsx`
//! (Apache Airflow 3.4.0): the upstream events that triggered an asset-triggered run, rendered as
//! the shared card list with the count badge and the source-asset-event heading.
//!
//! The upstream query is `enabled` only when `run_type === "asset_triggered"`; every other run
//! renders the empty list, exactly like the reference.

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{DataTable, DataTableColumn, DataTableRow, TableDisplay, TableLabels, Time};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::dag::{AssetEventCollection, AssetEventRow};
use crate::data::server_fns::run as run_api;
use crate::shell::use_shell;

/// The Asset Events tab.
#[component]
pub(crate) fn AssetEventsTab(
    dag_id: String,
    run_id: String,
    #[props(default)] run_type: Option<String>,
) -> Element {
    let shell = use_shell();
    let enabled = run_type.as_deref() == Some("asset_triggered");
    let events_query = use_query(
        run_api::upstream_asset_events_key(&dag_id, &run_id),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                async move {
                    run_api::upstream_asset_events(dag_id, run_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled,
            ..QueryOptions::default()
        },
    )?;
    let events = if enabled {
        events_query.data.clone().unwrap_or(AssetEventCollection {
            asset_events: Vec::new(),
            total_entries: 0,
        })
    } else {
        AssetEventCollection {
            asset_events: Vec::new(),
            total_entries: 0,
        }
    };
    let timezone = shell.timezone();
    let total = events.total_entries.max(0) as usize;
    let rows: Vec<DataTableRow> = events
        .asset_events
        .iter()
        .map(|event| {
            DataTableRow::new(event.id.to_string(), Vec::new())
                .with_card(rsx! { AssetEventCard { event: event.clone(), timezone: timezone.clone() } })
        })
        .collect();
    let title = shell.t_args(
        "common",
        "sourceAssetEvent",
        &TranslateArgs::new().count(total as f64),
    );
    // The reference badge stays blank while the upstream-events query is disabled (a run that is
    // not asset-triggered); the heading still uses the zero count.
    let count = if enabled {
        airflow_ui_kit::format_number(total)
    } else {
        String::new()
    };
    let model_name = shell.t_args(
        "common",
        "assetEvent",
        &TranslateArgs::new().count(total as f64),
    );
    let no_events = shell.t("dashboard", "noAssetEvents");
    let loading = enabled && events_query.is_loading();
    let error = events_query.error.clone();

    rsx! {
        div { class: "run-asset-events",
            DataTable {
                columns: Vec::<DataTableColumn>::new(),
                rows,
                model_name,
                display_mode: TableDisplay::Card,
                heading_extra: rsx! {
                    airflow_ui_kit::StateBadge {
                        palette: Some(airflow_ui_kit::Palette::Brand),
                        show_icon: false,
                        style: "font-size: var(--chakra-font-sizes-md)",
                        {database_icon()}
                        "{count}"
                    }
                    h2 { class: "run-asset-events__title", "{title}" }
                },
                hide_row_count_heading: true,
                skeleton_count: 5,
                is_loading: loading,
                total: Some(total),
                no_rows_message: rsx! { "{no_events}" },
                error_message: error.map(|error| {
                    rsx! {
                        airflow_ui_kit::ErrorAlert {
                            error: airflow_ui_kit::ApiError {
                                status: error.status.unwrap_or(0),
                                message: error.message,
                                detail: None,
                            }
                        }
                    }
                }),
                labels: TableLabels::default(),
            }
        }
    }
}

/// `components/Assets/AssetEvent.tsx`: time, asset link, source and created runs.
#[component]
fn AssetEventCard(event: AssetEventRow, timezone: String) -> Element {
    let extra = event
        .extra
        .as_ref()
        .and_then(|value| value.as_object())
        .cloned()
        .unwrap_or_default();
    let source = if extra
        .get("from_rest_api")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        Some("API")
    } else if extra
        .get("from_trigger")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        Some("Trigger")
    } else {
        None
    };
    let name = event.name.clone().unwrap_or_default();
    let uri = event.uri.clone().unwrap_or_default();
    rsx! {
        div { class: "run-asset-event",
            div { class: "run-asset-event__time",
                Time { datetime: Some(event.timestamp.clone()), timezone: timezone.clone() }
            }
            div { class: "run-asset-event__asset",
                {database_icon()}
                a {
                    href: format!("/assets/{}", event.asset_id),
                    title: "URI: {uri}",
                    "{name}"
                }
            }
            div { class: "run-asset-event__source",
                span { "Source: " }
                if let Some(source) = source {
                    "{source}"
                } else {
                    a {
                        href: format!(
                            "/dags/{}/runs/{}/tasks/{}{}",
                            event.source_dag_id.clone().unwrap_or_default(),
                            event.source_run_id.clone().unwrap_or_default(),
                            event.source_task_id.clone().unwrap_or_default(),
                            if event.source_map_index > -1 {
                                format!("/mapped/{}", event.source_map_index)
                            } else {
                                String::new()
                            },
                        ),
                        "{event.source_dag_id.clone().unwrap_or_default()}"
                    }
                }
            }
            if let Some(partition_key) = event.partition_key.clone() {
                div { class: "run-asset-event__partition",
                    "Partition Key: {partition_key}"
                }
            }
        }
    }
}

fn database_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "14",
            height: "14",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            "aria-hidden": "true",
            ellipse { cx: "12", cy: "5", rx: "8", ry: "3" }
            path { d: "M4 5v14c0 1.7 3.6 3 8 3s8-1.3 8-3V5" }
            path { d: "M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3" }
        }
    }
}
