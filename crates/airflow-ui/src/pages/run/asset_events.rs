//! RT-12: the run Asset Events tab.
//!
//! Ports `pages/Run/AssetEvents.tsx` with `components/Assets/AssetEvents.tsx` and `AssetEvent.tsx`
//! (Apache Airflow 3.4.0): the upstream events that triggered an asset-triggered run, rendered as
//! the shared card list with the count badge and the source-asset-event heading.
//!
//! The upstream query is `enabled` only when `run_type === "asset_triggered"`; every other run
//! renders the empty list, exactly like the reference.

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{DataTable, DataTableColumn, DataTableRow, TableDisplay};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::dag::AssetEventCollection;
use crate::data::server_fns::run as run_api;
use crate::pages::asset::events::{database_icon, AssetEventCard};
use crate::shell::{table_labels, use_shell};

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
            DataTableRow::new(event.id.to_string(), Vec::new()).with_card(rsx! {
                AssetEventCard {
                    row: event.clone(),
                    timezone: timezone.clone(),
                    show_asset: true,
                }
            })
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
                    span { class: "run-asset-events__badge", "data-testid": "state-badge",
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
                labels: table_labels(&shell),
            }
        }
    }
}
