//! `/dag_runs`: the global Dag Run list (RT-03).
//!
//! Ports `pages/DagRuns/DagRuns.tsx` and `DagRunsFilters.tsx` of Apache Airflow 3.4.0: the
//! column set and defaults, the cursor-paginated `GET /api/v2/dags/~/dagRuns`, the filter bar,
//! expand/collapse-all for `conf`, row actions (note, clear, mark, delete, plugin actions) and
//! the selection ActionBar with bulk clear/mark/delete.

use std::collections::BTreeMap;

use airflow_ui_api::dto::runs::{DagRunCollection, DagRunResponse};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::filters::{FilterBar, FilterValues};
use airflow_ui_kit::{
    ActionBar, ActionBarCloseTrigger, ActionBarSelectionTrigger, ActionBarSeparator, DataTable,
    DataTableColumn, DataTableRow, DurationCell, TableDisplay, TableLabels, Time, TruncatedText,
};
use dioxus::document::Title;
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::refresh::RefetchInterval;
use crate::data::runs_server as server;
use crate::shell::{DagsLayout, ShellContext, use_shell};

use super::actions::{
    BulkClearDagRunsButton, BulkDeleteDagRunsButton, BulkMarkDagRunsButton, ClearDagRunButton,
    DagRunNoteButton, DeleteDagRunButton, MarkDagRunButton, PageToasterProvider,
};
use super::cells;
use super::filters::{
    DAG_RUNS_PATH, ListKind, RunsUrlState, api_query, current_query, dag_run_configs, dag_run_key,
    filter_bar_labels, model_name, push_url, replace_url, state_from_preset,
};
use super::icons;
use super::preset_menu::RunsPresetMenu;

/// The initial column visibility (`DagRuns.tsx:184-190`).
fn initial_visibility() -> BTreeMap<String, bool> {
    [
        ("dag_version", false),
        ("end_date", false),
        ("logical_date", false),
        ("partition_key", false),
    ]
    .into_iter()
    .map(|(id, visible)| (id.to_string(), visible))
    .collect()
}

fn columns(shell: &ShellContext) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text("dag_display_name", shell.t("common", "dagId")).not_sortable(),
        DataTableColumn::text("dag_run_id", shell.t("common", "dagRunId")),
        DataTableColumn::text("run_after", shell.t("common", "dagRun.runAfter")),
        DataTableColumn::text("logical_date", shell.t("common", "logicalDate")),
        DataTableColumn::text("state", shell.t("common", "state")),
        DataTableColumn::text("run_type", shell.t("common", "dagRun.runType")).not_sortable(),
        DataTableColumn::text(
            "triggering_user_name",
            shell.t("common", "dagRun.triggeringUser"),
        )
        .not_sortable(),
        DataTableColumn::text("start_date", shell.t("common", "startDate")),
        DataTableColumn::text("end_date", shell.t("common", "endDate")),
        DataTableColumn::text("duration", shell.t("common", "duration")),
        DataTableColumn::text("dag_versions", shell.t("common", "dagRun.dagVersions"))
            .not_sortable(),
        DataTableColumn::text("partition_key", shell.t("common", "dagRun.partitionKey"))
            .not_sortable(),
        DataTableColumn::text("conf", shell.t("common", "dagRun.conf")),
        DataTableColumn::new("actions", rsx! { "" })
            .not_sortable()
            .not_hideable()
            .skeleton_width(10),
    ]
}

fn truncated(text: String) -> Element {
    rsx! { TruncatedText { text } }
}

/// One row's cells, in column order.
fn cells_for(shell: &ShellContext, run: &DagRunResponse, expanded_all: bool) -> Vec<Element> {
    let timezone = shell.timezone();
    let dag_href = format!("/dags/{}", run.dag_id);
    let run_href = cells::dag_run_href(run);
    let state = cells::state_badge(shell, run.state.as_deref(), None);
    let run_type = cells::run_type_cell(shell, &run.run_type);
    let versions = cells::dag_versions_cell(shell, &run.dag_versions);
    let plugin_entity = serde_json::to_value(run).unwrap_or(Value::Null);
    vec![
        rsx! { a { href: dag_href, {truncated(run.dag_display_name.clone())} } },
        rsx! { a { class: "runs-strong-link", href: run_href.clone(), {truncated(run.dag_run_id.clone())} } },
        rsx! { a { class: "runs-strong-link", href: run_href.clone(), Time { datetime: run.run_after.clone(), timezone: timezone.clone() } } },
        rsx! { Time { datetime: run.logical_date.clone(), timezone: timezone.clone() } },
        rsx! { {state} },
        rsx! { {run_type} },
        rsx! {
            p { class: "runs-text", "{run.triggering_user_name.clone().unwrap_or_default()}" }
        },
        rsx! { Time { datetime: run.start_date.clone(), timezone: timezone.clone() } },
        rsx! { Time { datetime: run.end_date.clone(), timezone: timezone.clone() } },
        rsx! { DurationCell { duration: run.duration } },
        rsx! { {versions} },
        rsx! { "{run.partition_key.clone().unwrap_or_default()}" },
        rsx! { DagRunConfCell { conf: run.conf.clone(), expanded_all } },
        rsx! {
            div { class: "runs-row-actions",
                DagRunNoteButton { run: run.clone() }
                ClearDagRunButton { run: run.clone() }
                MarkDagRunButton { run: run.clone() }
                DeleteDagRunButton { run: run.clone() }
                crate::plugins::PluginActions {
                    entity: crate::plugins::PluginActionEntity::DagRun { dag_run: plugin_entity },
                    size: crate::plugins::PluginActionSize::Xs,
                }
            }
        },
    ]
}

/// The `conf` cell: collapsed JSON badges until expanded, then the pretty payload.
#[component]
fn DagRunConfCell(conf: Option<Value>, expanded_all: bool) -> Element {
    let shell = use_shell();
    let mut expanded = use_signal(|| expanded_all);
    use_effect(use_reactive((&expanded_all,), move |(expanded_all,)| {
        expanded.set(expanded_all);
    }));
    let Some(conf) = conf.filter(|conf| conf.as_object().is_some_and(|object| !object.is_empty()))
    else {
        return rsx! {};
    };
    if expanded() {
        return rsx! { {cells::json_editor(&conf)} };
    }
    cells::json_preview(
        &shell,
        &conf,
        380,
        EventHandler::new(move |_| expanded.set(true)),
    )
}

/// `ExpandCollapseButtons` from `components/ExpandCollapseButtons.tsx`.
#[component]
fn ExpandCollapseButtons(
    expanded: bool,
    on_expand: EventHandler<()>,
    on_collapse: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    rsx! {
        div { class: "airflow-button-group",
            button {
                r#type: "button",
                class: if expanded {
                    "airflow-button airflow-button--solid airflow-button--sm airflow-icon-button"
                } else {
                    "airflow-button airflow-button--outline airflow-button--sm airflow-icon-button"
                },
                "data-testid": "expand-all-button",
                style: airflow_ui_kit::Palette::Brand.css_vars(),
                aria_label: shell.t("common", "expandAllExtra"),
                title: shell.t("common", "expandAllExtra"),
                onclick: move |_| on_expand.call(()),
                {icons::expand(16)}
            }
            button {
                r#type: "button",
                class: if expanded {
                    "airflow-button airflow-button--outline airflow-button--sm airflow-icon-button"
                } else {
                    "airflow-button airflow-button--solid airflow-button--sm airflow-icon-button"
                },
                "data-testid": "collapse-all-button",
                style: airflow_ui_kit::Palette::Brand.css_vars(),
                aria_label: shell.t("common", "collapseAllExtra"),
                title: shell.t("common", "collapseAllExtra"),
                onclick: move |_| on_collapse.call(()),
                {icons::compress(16)}
            }
        }
    }
}

/// RT-03.
#[component]
pub(crate) fn DagRunsPage() -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let fallback_page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{} - {instance_name}", shell.t("common", "dagRun_other"));

    let configs = dag_run_configs(&shell);
    let initial_url = use_hook(current_query);
    let initial_state =
        RunsUrlState::read(&initial_url, &configs, DAG_RUNS_PATH, fallback_page_size);
    let mut state = use_signal(|| initial_state.clone());
    let mut url = use_signal(|| initial_url.clone());
    let mut selected = use_signal(Vec::<String>::new);
    let mut expanded_all = use_signal(|| false);

    let (key, query_string) = api_query(&state(), ListKind::DagRuns);
    let auto_refresh = crate::data::config::use_auto_refresh()?;
    let interval = auto_refresh.base().map(|base| {
        RefetchInterval::dynamic(move |data: Option<&DagRunCollection>| {
            let pending = data.is_some_and(|data| {
                data.dag_runs.iter().any(|run| {
                    matches!(
                        run.state.as_deref(),
                        None | Some("queued") | Some("running")
                    )
                })
            });
            pending.then_some(base)
        })
    });
    let runs_query = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                server::dag_runs(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            refetch_interval: interval,
            placeholder_data: true,
            ..QueryOptions::default()
        },
    )?;

    let apply = use_callback(move |(next, push): (RunsUrlState, bool)| {
        let configs = dag_run_configs(&shell);
        let next_url = next.url(&url.peek(), &configs, DAG_RUNS_PATH, fallback_page_size);
        url.set(next_url.clone());
        state.set(next.clone());
        if push {
            push_url(DAG_RUNS_PATH, &next_url);
        } else {
            replace_url(DAG_RUNS_PATH, &next_url);
        }
    });

    let filters_change = use_callback(move |values: FilterValues| {
        let mut next = state();
        next.filters = values;
        next.table.cursor = None;
        next.table.page_index = 0;
        apply.call((next, true));
    });
    let advanced_change = use_callback(move |(key, enabled): (airflow_ui_api::QueryKey, bool)| {
        let mut next = state();
        next.set_advanced(key, enabled);
        apply.call((next, true));
    });
    let match_mode_change = use_callback(
        move |(_, mode): (airflow_ui_api::QueryKey, airflow_ui_kit::MatchMode)| {
            let mut next = state();
            next.tags_match_mode = mode;
            apply.call((next, true));
        },
    );
    let sort_or_page = use_callback(move |table: airflow_ui_api::TableState| {
        let mut next = state();
        if next.table.sorting != table.sorting {
            next.table.cursor = None;
            next.table.page_index = 0;
            next.table.sorting = table.sorting;
        } else {
            next.table = table;
        }
        apply.call((next, false));
    });
    let apply_preset = use_callback(move |preset: airflow_ui_kit::PresetFilter| {
        let next = state_from_preset(
            &preset,
            &dag_run_configs(&shell),
            DAG_RUNS_PATH,
            fallback_page_size,
        );
        apply.call((next, true));
    });

    let data = runs_query
        .data
        .clone()
        .unwrap_or_else(DagRunCollection::empty);
    let error = runs_query
        .error
        .clone()
        .map(|error| airflow_ui_kit::ApiError {
            status: error.status.unwrap_or(0),
            message: error.message.clone(),
            detail: None,
        });
    let rows: Vec<DataTableRow> = data
        .dag_runs
        .iter()
        .map(|run| DataTableRow::new(dag_run_key(run), cells_for(&shell, run, expanded_all())))
        .collect();
    let current = state();
    let total = data.total_entries.unwrap_or(0).max(0) as usize;
    let selected_runs: Vec<DagRunResponse> = data
        .dag_runs
        .iter()
        .filter(|run| selected().contains(&dag_run_key(run)))
        .cloned()
        .collect();
    let model = shell.t("common", "dagRun_other");
    let model_for_count =
        Callback::new(move |count: usize| model_name(&shell, ListKind::DagRuns, count));
    let no_rows = shell.t_args(
        "common",
        "noItemsFound",
        &TranslateArgs::new().var("modelName", &model_name(&shell, ListKind::DagRuns, 0)),
    );
    let deselect = EventHandler::new(move |keys: Vec<String>| {
        let mut current = selected();
        current.retain(|key| !keys.contains(key));
        selected.set(current);
    });
    let advanced_search = configs
        .iter()
        .filter(|config| config.supports_advanced_search)
        .map(|config| (config.key, current.advanced_enabled(config.key)))
        .collect::<Vec<_>>();
    let labels = filter_bar_labels(&shell);
    let preset_url = current.url(&url(), &configs, DAG_RUNS_PATH, fallback_page_size);
    let is_loading = runs_query.is_loading();
    let filter_bar = rsx! {
        FilterBar {
            configs: configs.clone(),
            initial_values: current.filters.clone(),
            advanced_search,
            on_filters_change: move |values| filters_change.call(values),
            on_advanced_search_change: move |change| advanced_change.call(change),
            match_modes: vec![(airflow_ui_api::QueryKey::TagsMatchMode, current.tags_match_mode)],
            on_match_mode_change: move |change| match_mode_change.call(change),
            timezone: shell.timezone(),
            labels: labels.clone(),
            preset_filters: Some(rsx! {
                RunsPresetMenu {
                    path: DAG_RUNS_PATH.to_string(),
                    current: preset_url.clone(),
                    on_apply: move |preset| apply_preset.call(preset),
                }
            }),
        }
    };

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: super::RUNS_CSS }
        style { dangerous_inner_html: crate::plugins::PLUGIN_HOST_CSS }
        DagsLayout {
            div { class: "runs-page", style: "display:contents",
                PageToasterProvider {
                    if let Some(error) = error {
                        airflow_ui_kit::ErrorAlert { error }
                    }
                    DataTable {
                        columns: columns(&shell),
                        rows,
                        model_name: model,
                        storage_model_name: Some("common:dagRun".to_string()),
                        model_name_for_count: Some(model_for_count),
                        state: Some(current.table.clone()),
                        on_state_change: move |table| sort_or_page.call(table),
                        total: (!is_loading).then_some(total),
                        total_entries_limit: data.total_entries_limit.map(|limit| limit.max(0) as usize),
                        next_cursor: data.next_cursor.clone(),
                        previous_cursor: data.previous_cursor.clone(),
                        is_loading,
                        display_mode: TableDisplay::Table,
                        initial_column_visibility: initial_visibility(),
                        no_rows_message: rsx! { "{no_rows}" },
                        labels: TableLabels::default(),
                        filter_actions: filter_bar,
                        presentation_actions: (!data.dag_runs.is_empty()).then(|| rsx! {
                            ExpandCollapseButtons {
                                expanded: expanded_all(),
                                on_expand: move |_| expanded_all.set(true),
                                on_collapse: move |_| expanded_all.set(false),
                            }
                        }),
                        selectable: true,
                        selected_rows: selected(),
                        on_selection_change: move |keys| selected.set(keys),
                    }
                    ActionBar {
                        open: !selected().is_empty(),
                        ActionBarSelectionTrigger {
                            "{cells::selected_label(&shell, selected().len())}"
                        }
                        ActionBarSeparator {}
                        BulkClearDagRunsButton {
                            selected: selected_runs.clone(),
                            on_deselect: deselect,
                        }
                        BulkMarkDagRunsButton {
                            selected: selected_runs.clone(),
                            on_deselect: deselect,
                        }
                        BulkDeleteDagRunsButton {
                            selected: selected_runs,
                            on_deselect: deselect,
                        }
                        ActionBarCloseTrigger {
                            on_close: move |_| selected.set(Vec::new()),
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::dto::runs::{DagRunCollection, DagVersionResponse};

    fn run() -> DagRunResponse {
        DagRunResponse {
            dag_run_id: "manual__2026-01-15T12:00:00+00:00".into(),
            dag_id: "ui_parity_healthy".into(),
            logical_date: Some("2026-01-15T12:00:00Z".into()),
            queued_at: None,
            start_date: Some("2026-01-15T12:00:01Z".into()),
            end_date: Some("2026-01-15T12:00:31Z".into()),
            duration: Some(30.0),
            data_interval_start: None,
            data_interval_end: None,
            run_after: Some("2026-01-15T12:00:00Z".into()),
            last_scheduling_decision: None,
            run_type: "manual".into(),
            state: Some("failed".into()),
            triggered_by: Some("rest_api".into()),
            triggering_user_name: Some("airflow".into()),
            conf: Some(serde_json::json!({"country": "FR"})),
            note: Some("hello".into()),
            dag_versions: vec![DagVersionResponse {
                id: "v".into(),
                version_number: 1,
                dag_id: "ui_parity_healthy".into(),
                bundle_name: Some("dags-folder".into()),
                bundle_version: None,
                created_at: Some("2026-01-15T11:00:00Z".into()),
                dag_display_name: "Healthy".into(),
                bundle_url: None,
            }],
            bundle_version: None,
            dag_display_name: "Healthy".into(),
            partition_key: None,
            partition_date: None,
            team_name: None,
        }
    }

    #[component]
    fn ColumnsProbe() -> Element {
        let shell = use_shell();
        let ids = columns(&shell)
            .iter()
            .map(|column| column.id.clone())
            .collect::<Vec<_>>()
            .join(",");
        rsx! { "{ids}" }
    }

    #[component]
    fn RowProbe(run: DagRunResponse) -> Element {
        let shell = use_shell();
        rsx! {
            table { tbody { tr { {cells_for(&shell, &run, false).into_iter()} } } }
        }
    }

    #[test]
    fn columns_match_the_reference_order_and_defaults() {
        let html = super::super::test_support::render_with_shell(rsx! { ColumnsProbe {} });
        assert_eq!(
            html,
            "dag_display_name,dag_run_id,run_after,logical_date,state,run_type,\
             triggering_user_name,start_date,end_date,duration,dag_versions,partition_key,conf,actions"
        );
        let visibility = initial_visibility();
        assert_eq!(visibility.get("logical_date"), Some(&false));
        assert_eq!(visibility.get("end_date"), Some(&false));
        assert_eq!(visibility.get("partition_key"), Some(&false));
        assert_eq!(visibility.get("conf"), None);
    }

    #[test]
    fn a_row_renders_links_state_and_the_note_action() {
        let html = super::super::test_support::render_with_shell(rsx! {
            RowProbe { run: run() }
        });
        println!("HTML:{html}");
        assert!(html.contains("manual__2026-01-15T12:00:00+00:00"));
        assert!(html.contains("Failed"));
        assert!(html.contains("runs-strong-link"));
        assert!(html.contains("data-testid=\"dag-version\""));
        assert!(html.contains("json-preview-badges"));
        assert!(html.contains("runs-row-actions"));
        assert!(html.contains(">Note<") || html.contains("Note"));
    }

    #[test]
    fn the_collection_placeholder_is_empty() {
        let empty = DagRunCollection::empty();
        assert!(empty.dag_runs.is_empty());
        assert_eq!(empty.total_entries, None);
    }
}
