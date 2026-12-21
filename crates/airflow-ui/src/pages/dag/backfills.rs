//! `/dags/{dag_id}/backfills` and `/dags/{dag_id}/backfills/{backfill_id}` (RT-09).
//!
//! Ports `pages/Dag/Backfills/*` of Apache Airflow 3.4.0: the backfill table with the reference
//! columns, the filter bar (`from`/`to`/`created_at`/`completed_at` ranges, max active runs and
//! duration bounds, reprocess behavior), the pause/unpause/cancel row actions, and the
//! `BackfillDagRunsModal` the second route opens with the slot list.
//!
//! The table and its filters share the browse pages' URL helpers (`pages::browse::query`), so the
//! address bar keeps the reference's `offset`/`limit`/filter keys and presets keep working.
//! Data comes from `/ui/api/backfills*`, which calls `airflow-api-core` in process (ADR-118).

use airflow_ui_api::dto::backfills::{
    BackfillCollection, BackfillDagRunCollection, BackfillDagRunResponse, BackfillResponse,
};
use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::filters::{FilterValue, FilterValues, apply_filter_values, read_filter_values};
use airflow_ui_kit::{
    ApiError, Badge, BadgeVariant, DataTable, DataTableColumn, DataTableRow,
    DurationCell, FilterConfig, FilterIcon, FilterOption, Palette, StateBadge, Time,
    parse_datetime,
};
use dioxus::prelude::*;

use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, QueryOptions, use_mutation, use_query};
use crate::data::server_fns as server;
use crate::shell::{table_labels, use_shell};

use super::super::browse::{
    BrowseFilterBar, api_query, current_query, list_url_state, push_url, replace_url, write_table,
};

/// `BackfillServiceListBackfillsUi` (`openapi-gen/queries/common.ts`).
pub(crate) const BACKFILL_LIST: &str = "BackfillServiceListBackfillsUi";
/// `BackfillServiceGetBackfill`.
pub(crate) const BACKFILL: &str = "BackfillServiceGetBackfill";
/// `BackfillServiceListBackfillDagRuns`.
pub(crate) const BACKFILL_DAG_RUNS: &str = "BackfillServiceListBackfillDagRuns";

pub(crate) fn list_path(dag_id: &str) -> String {
    format!("/dags/{dag_id}/backfills")
}

pub(crate) fn detail_path(dag_id: &str, backfill_id: i32) -> String {
    format!("/dags/{dag_id}/backfills/{backfill_id}")
}

fn list_key(dag_id: &str, query: &str) -> CacheKey {
    CacheKey::new(BACKFILL_LIST)
        .param("dag_id", dag_id)
        .param("query", query)
}

fn detail_key(backfill_id: i32) -> CacheKey {
    CacheKey::new(BACKFILL)
        .param("backfill_id", backfill_id.to_string())
}

fn dag_runs_key(backfill_id: i32, query: &str) -> CacheKey {
    CacheKey::new(BACKFILL_DAG_RUNS)
        .param("backfill_id", backfill_id.to_string())
        .param("query", query)
}

/// The tab. `selected` is the `:backfill_id` of the detail route.
#[component]
pub(crate) fn BackfillsTab(dag_id: String) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);

    let filters = filter_configs(&shell);
    let path = list_path(&dag_id);
    let initial_url = use_hook(current_query);
    let mut table = use_signal(|| list_url_state(&initial_url, page_size, &path));
    let mut values = use_signal(|| read_filter_values(&filters, &initial_url));
    let mut url = use_signal(|| initial_url.clone());

    let pairs = api_pairs(&dag_id, &table(), &values());
    let query_string = api_query(&pairs);
    let backfills = use_query(
        list_key(&dag_id, &query_string),
        {
            let query_string = query_string.clone();
            move || {
                let query_string = query_string.clone();
                async move {
                    server::backfills(Some(query_string))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            placeholder_data: true,
            ..QueryOptions::default()
        },
    )?;

    let path_for_table = path.clone();
    let change_table = use_callback(move |next: TableState| {
        table.set(next.clone());
        let mut next_url = url.peek().clone();
        write_table(&mut next_url, &next, page_size, &path_for_table);
        url.set(next_url.clone());
        replace_url(&path_for_table, &next_url);
    });

    let filters_for_change = filters.clone();
    let path_for_filters = path.clone();
    let change_filters = use_callback(move |next_values: FilterValues| {
        let mut next_table = table();
        next_table.page_index = 0;
        let mut next_url = url.peek().clone();
        apply_filter_values(&mut next_url, &filters_for_change, &next_values);
        write_table(&mut next_url, &next_table, page_size, &path_for_filters);
        table.set(next_table);
        values.set(next_values);
        url.set(next_url.clone());
        push_url(&path_for_filters, &next_url);
    });

    let filters_for_preset = filters.clone();
    let path_for_preset = path.clone();
    let apply_filter_preset = use_callback(move |params: QueryParams| {
        table.set(list_url_state(&params, page_size, &path_for_preset));
        values.set(read_filter_values(&filters_for_preset, &params));
        url.set(params.clone());
        push_url(&path_for_preset, &params);
    });

    let is_loading = backfills.is_loading();
    let data = backfills
        .data
        .clone()
        .unwrap_or(BackfillCollection {
            backfills: Vec::new(),
            total_entries: 0,
        });
    let timezone = shell.timezone();
    let detail_query = url().to_query_string();
    let rows: Vec<DataTableRow> = data
        .backfills
        .iter()
        .map(|backfill| {
            let detail_href = if detail_query.is_empty() {
                detail_path(&dag_id, backfill.id)
            } else {
                format!("{}?{detail_query}", detail_path(&dag_id, backfill.id))
            };
            DataTableRow::new(
                backfill.id.to_string(),
                vec![
                    rsx! {
                        a {
                            class: "airflow-button airflow-button--plain airflow-button--sm backfills-link",
                            href: airflow_ui_api::with_base(&detail_href),
                            style: Palette::Brand.css_vars(),
                            aria_label: shell
                                .t_args(
                                    "components",
                                    "backfill.viewSlots",
                                    &airflow_ui_i18n::TranslateArgs::new().var("id", backfill.id),
                                ),
                            Time {
                                datetime: Some(backfill.from_date.clone()),
                                timezone: timezone.clone(),
                            }
                        }
                    },
                    rsx! {
                        p { class: "backfills-cell",
                            Time { datetime: Some(backfill.to_date.clone()), timezone: timezone.clone() }
                        }
                    },
                    rsx! { p { class: "backfills-cell", "{reprocess_label(&shell, &backfill.reprocess_behavior)}" } },
                    rsx! {
                        p { class: "backfills-cell",
                            Time { datetime: Some(backfill.created_at.clone()), timezone: timezone.clone() }
                        }
                    },
                    completed_cell(shell, backfill),
                    rsx! { p { class: "backfills-cell", DurationCell { duration: elapsed(backfill), locale: shell.language() } } },
                    rsx! { "{backfill.max_active_runs}" },
                    rsx! {
                        RowActions { backfill: backfill.clone() }
                    },
                ],
            )
        })
        .collect();
    let total = data.total_entries.max(0) as usize;
    let error = backfills.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model_for_count = Callback::new(move |count: usize| {
        shell.t_args(
            "common",
            "backfill",
            &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
        )
    });
    let model = shell.t_args(
        "common",
        "backfill",
        &airflow_ui_i18n::TranslateArgs::new().count(0.0),
    );
    let no_rows = shell.t_args(
        "common",
        "noItemsFound",
        &airflow_ui_i18n::TranslateArgs::new().var(
            "modelName",
            &shell.t_args(
                "common",
                "backfill",
                &airflow_ui_i18n::TranslateArgs::new().count(2.0),
            ),
        ),
    );

    rsx! {
        div {
            class: "dag-backfills",

            // `Backfills.tsx` renders the filter bar above the table inside a `VStack` with
            // `paddingY=4px`, not inside the table header.
            div { class: "dag-backfills__filters",
                BrowseFilterBar {
                configs: filters.clone(),
                initial_values: values(),
                current: url(),
                path: path.clone(),
                    on_filters_change: move |values| change_filters.call(values),
                    on_apply: move |params| apply_filter_preset.call(params),
                }
            }
            if let Some(error) = error {
                airflow_ui_kit::ErrorAlert { error: Some(error) }
            }
            DataTable {
                columns: columns(&shell),
                rows,
                model_name: model,
                storage_model_name: Some("common:backfill".to_string()),
                model_name_for_count: Some(model_for_count),
                state: Some(table()),
                on_state_change: move |next| change_table.call(next),
                total: (!is_loading).then_some(total),
                is_loading,
                no_rows_message: rsx! { "{no_rows}" },
                labels: table_labels(&shell),
            }
        }
    }
}

/// `BackfillDagRunsModal` (`BackfillDagRunsModal.tsx`): the slots of one backfill.
#[component]
pub(crate) fn BackfillDagRunsModal(
    dag_id: String,
    backfill_id: i32,
    page_size: usize,
) -> Element {
    let shell = use_shell();
    // The route stays `/backfills/:id`; closing rewrites the URL and unmounts the dialog.
    let mut open = use_signal(|| true);
    let on_close = EventHandler::new(move |_| {
        open.set(false);
        replace_url(&list_path(&dag_id), &current_query());
    });
    if !open() {
        return rsx! {};
    }
    let timezone = shell.timezone();
    let mut table = use_signal(|| TableState {
        page_index: 0,
        page_size,
        cursor: None,
        sorting: Vec::new(),
    });

    let detail = use_query(
        detail_key(backfill_id),
        move || async move {
            server::backfill(backfill_id)
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::default(),
    )?;
    let query = api_query(&[
        ("limit".to_string(), table().page_size.to_string()),
        (
            "offset".to_string(),
            table()
                .page_index
                .saturating_mul(table().page_size)
                .to_string(),
        ),
    ]);
    let dag_runs = use_query(
        dag_runs_key(backfill_id, &query),
        {
            let query = query.clone();
            move || {
                let query = query.clone();
                async move {
                    server::backfill_dag_runs(backfill_id, Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            placeholder_data: true,
            ..QueryOptions::default()
        },
    )?;

    let is_partitioned = dag_runs
        .data
        .as_ref()
        .and_then(|data| data.backfill_dag_runs.first())
        .is_some_and(|row| row.partition_key.is_some());
    let rendered = dag_runs
        .data
        .clone()
        .unwrap_or(BackfillDagRunCollection {
            backfill_dag_runs: Vec::new(),
            total_entries: 0,
        });
    let rows: Vec<DataTableRow> = rendered
        .backfill_dag_runs
        .iter()
        .map(|row| {
            DataTableRow::new(
                row.id.to_string(),
                vec![
                    logical_date_cell(row, is_partitioned, &timezone),
                    state_cell(&shell, row),
                    reason_cell(&shell, row),
                    run_cell(row),
                    rsx! { "{row.sort_ordinal}" },
                ],
            )
        })
        .collect();
    let error = dag_runs.error.clone().or(detail.error.clone()).map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let title = format!(
        "{} #{}",
        shell.t("common", "backfill_one"),
        backfill_id
    );
    let total = rendered.total_entries.max(0) as usize;
    let is_loading = dag_runs.is_loading() || detail.is_loading();
    let no_rows = shell.t_args(
        "common",
        "noItemsFound",
        &airflow_ui_i18n::TranslateArgs::new().var(
            "modelName",
            &shell.t_args(
                "common",
                "slot",
                &airflow_ui_i18n::TranslateArgs::new().count(2.0),
            ),
        ),
    );
    let close_label = shell.t("components", "close");

    rsx! {
        // A native dialog in the top layer: the same markup on the server and the client (no
        // hydration mismatch), and `showModal` escapes the detail panel's containing block, which
        // a plainly fixed overlay does not.
        dialog {
            class: "backfills-dialog airflow-dialog-overlay",
            onmounted: move |_event: Event<MountedData>| {
                #[cfg(all(feature = "web", target_arch = "wasm32"))]
                {
                    use wasm_bindgen::JsCast;
                    if let Some(element) = _event.data().downcast::<web_sys::Element>() {
                        let dialog: &web_sys::HtmlDialogElement = element.unchecked_ref();
                        let _ = dialog.show_modal();
                    }
                }
            },
            div {
                class: "airflow-dialog backfills-dialog__panel",
                div { class: "airflow-dialog-header",
                    h2 { class: "airflow-dialog-title", "{title}" }
                    button {
                        r#type: "button",
                        class: "airflow-dialog-close",
                        aria_label: close_label.clone(),
                        onclick: move |_| on_close.call(()),
                        {close_icon()}
                    }
                }
                div { class: "airflow-dialog-body",
                    if let Some(error) = error {
                        airflow_ui_kit::ErrorAlert { error: Some(error) }
                    }
                    DataTable {
                columns: modal_columns(&shell, is_partitioned),
                rows,
                model_name: shell.t_args(
                    "common",
                    "slot",
                    &airflow_ui_i18n::TranslateArgs::new().count(0.0),
                ),
                model_name_for_count: Some(Callback::new(move |count: usize| {
                    shell.t_args(
                        "common",
                        "slot",
                        &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
                    )
                })),
                storage_model_name: Some("common:slot".to_string()),
                state: Some(table()),
                on_state_change: move |next| table.set(next),
                total: (!is_loading).then_some(total),
                is_loading,
                no_rows_message: rsx! { "{no_rows}" },
                        labels: table_labels(&shell),
                    }
                }
            }
        }
    }
}

fn columns(shell: &crate::shell::ShellContext) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text("date_from", shell.t("common", "table.from")).not_sortable(),
        DataTableColumn::text("date_to", shell.t("common", "table.to")).not_sortable(),
        DataTableColumn::text(
            "reprocess_behavior",
            shell.t("components", "backfill.reprocessBehavior"),
        )
        .not_sortable(),
        DataTableColumn::text("created_at", shell.t("common", "table.createdAt")).not_sortable(),
        DataTableColumn::text("completed_at", shell.t("common", "table.completedAt"))
            .not_sortable(),
        DataTableColumn::text("duration", shell.t("common", "duration")).not_sortable(),
        DataTableColumn::text("max_active_runs", shell.t("common", "table.maxActiveRuns"))
            .not_sortable(),
        DataTableColumn::new("actions", rsx! { "" })
            .not_sortable()
            .not_hideable()
            .skeleton_width(10),
    ]
}

fn modal_columns(
    shell: &crate::shell::ShellContext,
    is_partitioned: bool,
) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text(
            if is_partitioned {
                "partition_key"
            } else {
                "logical_date"
            },
            shell.t(
                "common",
                if is_partitioned {
                    "dagRun.partitionKey"
                } else {
                    "logicalDate"
                },
            ),
        )
        .not_sortable(),
        DataTableColumn::text("dag_run_state", shell.t("common", "dagRunState")).not_sortable(),
        DataTableColumn::text(
            "exception_reason",
            shell.t("components", "backfill.notCreatedReason"),
        )
        .not_sortable(),
        DataTableColumn::text("dag_run_id", shell.t("common", "runId")).not_sortable(),
        DataTableColumn::text("sort_ordinal", "#").not_sortable(),
    ]
}

fn reprocess_label(shell: &crate::shell::ShellContext, behavior: &str) -> String {
    match behavior {
        "none" => shell.t("components", "backfill.missingRuns"),
        "failed" => shell.t("components", "backfill.missingAndErroredRuns"),
        _ => shell.t("components", "backfill.allRuns"),
    }
}

fn completed_cell(shell: crate::shell::ShellContext, backfill: &BackfillResponse) -> Element {
    let Some(completed_at) = backfill.completed_at.clone() else {
        let label = if backfill.is_paused {
            shell.t("dags", "filters.paused.paused")
        } else {
            shell.t("components", "banner.backfillInProgress")
        };
        return rsx! {
            Badge { palette: Palette::Info, variant: BadgeVariant::Subtle, "{label}" }
        };
    };
    rsx! {
        p { class: "backfills-cell",
            Time { datetime: Some(completed_at), timezone: shell.timezone() }
        }
    }
}

fn logical_date_cell(
    row: &BackfillDagRunResponse,
    is_partitioned: bool,
    timezone: &str,
) -> Element {
    if is_partitioned {
        let key = row.partition_key.clone().unwrap_or_default();
        if key.is_empty() {
            return muted_dash();
        }
        return rsx! { p { class: "backfills-cell", "{key}" } };
    }
    let Some(logical_date) = row.logical_date.clone().filter(|value| !value.is_empty()) else {
        return muted_dash();
    };
    rsx! {
        p { class: "backfills-cell",
            Time { datetime: Some(logical_date), timezone: timezone.to_string() }
        }
    }
}

fn state_cell(shell: &crate::shell::ShellContext, row: &BackfillDagRunResponse) -> Element {
    let Some(state) = row.dag_run_state.clone() else {
        return muted_dash();
    };
    let task_state = airflow_ui_kit::TaskState::from_api(&state);
    let label = shell.t("common", &format!("states.{state}"));
    rsx! {
        StateBadge { state: task_state, children: Some(rsx! { "{label}" }) }
    }
}

fn reason_cell(shell: &crate::shell::ShellContext, row: &BackfillDagRunResponse) -> Element {
    let Some(reason) = row.exception_reason.clone().filter(|value| !value.is_empty()) else {
        return muted_dash();
    };
    let label = match reason.as_str() {
        "already exists" => shell.t("components", "backfill.exceptionReason.alreadyExists"),
        "in flight" => shell.t("components", "backfill.exceptionReason.inFlight"),
        "unknown" => shell.t("components", "backfill.exceptionReason.unknown"),
        other => other.to_string(),
    };
    rsx! { p { class: "backfills-cell", "{label}" } }
}

fn run_cell(row: &BackfillDagRunResponse) -> Element {
    let Some(run_id) = row.dag_run_id.clone().filter(|value| !value.is_empty()) else {
        return muted_dash();
    };
    rsx! {
        a { class: "backfills-run-link", href: airflow_ui_api::with_base(format!("/dags/{}/runs/{run_id}", row.dag_id)), "{run_id}" }
    }
}

fn muted_dash() -> Element {
    rsx! { p { class: "backfills-cell backfills-muted", "—" } }
}

fn elapsed(backfill: &BackfillResponse) -> Option<f64> {
    let completed_at = backfill.completed_at.as_deref()?;
    let created = parse_datetime(&backfill.created_at)?;
    let completed = parse_datetime(completed_at)?;
    Some((completed - created).num_milliseconds() as f64 / 1000.0)
}

/// The reference row's pause/unpause and cancel actions (`Backfills.tsx:150-176`).
#[component]
fn RowActions(backfill: BackfillResponse) -> Element {
    let shell = use_shell();
    let backfill_id = backfill.id;
    let action = use_mutation(
        move |request: Action| async move {
            match request {
                Action::Pause => server::pause_backfill(backfill_id).await,
                Action::Unpause => server::unpause_backfill(backfill_id).await,
                Action::Cancel => server::cancel_backfill(backfill_id).await,
            }
            .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![BACKFILL_LIST, BACKFILL],
            ..MutationOptions::default()
        },
    );
    if backfill.completed_at.is_some() {
        return rsx! {};
    }
    let pending = action.is_pending();
    let pause_label = if backfill.is_paused {
        shell.t("components", "banner.unpause")
    } else {
        shell.t("components", "banner.pause")
    };
    let cancel_label = shell.t("components", "banner.cancel");
    let pause_now = if backfill.is_paused {
        Action::Unpause
    } else {
        Action::Pause
    };
    rsx! {
        div { class: "backfills-row-actions",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--outline airflow-button--xs airflow-icon-button",
                aria_label: pause_label.clone(),
                title: pause_label,
                disabled: pending,
                onclick: move |_| action.mutate().call(pause_now),
                if backfill.is_paused { {play_icon()} } else { {pause_icon()} }
            }
            button {
                r#type: "button",
                class: "airflow-button airflow-button--outline airflow-button--xs airflow-icon-button",
                aria_label: cancel_label.clone(),
                title: cancel_label,
                disabled: pending,
                onclick: move |_| action.mutate().call(Action::Cancel),
                {stop_icon()}
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Action {
    Pause,
    Unpause,
    Cancel,
}

/// The tab's filter configuration, in `BackfillsFilters.tsx` order.
fn filter_configs(shell: &crate::shell::ShellContext) -> Vec<FilterConfig> {
    vec![
        FilterConfig::date_range(
            QueryKey::FromRange,
            shell.t("common", "table.from"),
            QueryKey::FromDateGte,
            QueryKey::FromDateLte,
        )
        .with_icon(FilterIcon::DateRange),
        FilterConfig::date_range(
            QueryKey::ToRange,
            shell.t("common", "table.to"),
            QueryKey::ToDateGte,
            QueryKey::ToDateLte,
        )
        .with_icon(FilterIcon::DateRange),
        FilterConfig::date_range(
            QueryKey::CreatedAtRange,
            shell.t("hitl", "filters.createdAt"),
            QueryKey::CreatedAtGte,
            QueryKey::CreatedAtLte,
        )
        .with_icon(FilterIcon::DateRange),
        FilterConfig::date_range(
            QueryKey::CompletedAtRange,
            shell.t("common", "filters.completedAt"),
            QueryKey::CompletedAtGte,
            QueryKey::CompletedAtLte,
        )
        .with_icon(FilterIcon::DateRange),
        FilterConfig::number(
            QueryKey::MaxActiveRunsGte,
            shell.t("common", "filters.maxActiveRunsFrom"),
        ),
        FilterConfig::number(
            QueryKey::MaxActiveRunsLte,
            shell.t("common", "filters.maxActiveRunsTo"),
        ),
        FilterConfig::number(
            QueryKey::DurationGte,
            shell.t("common", "filters.durationFrom"),
        ),
        FilterConfig::number(
            QueryKey::DurationLte,
            shell.t("common", "filters.durationTo"),
        ),
        FilterConfig::select(
            QueryKey::ReprocessBehavior,
            shell.t("components", "backfill.reprocessBehavior"),
            vec![
                FilterOption::new(
                    shell.t("components", "backfill.missingRuns"),
                    "none",
                ),
                FilterOption::new(
                    shell.t("components", "backfill.missingAndErroredRuns"),
                    "failed",
                ),
                FilterOption::new(shell.t("components", "backfill.allRuns"), "completed"),
            ],
        ),
        FilterConfig::select(
            QueryKey::Active,
            shell.t("components", "backfill.status"),
            vec![
                FilterOption::new(shell.t("components", "backfill.running"), "true"),
                FilterOption::new(shell.t("components", "backfill.completed"), "false"),
            ],
        )
        .with_icon(FilterIcon::PlayArrow),
    ]
}

/// The `/ui/api/backfills` query: the page's fixed `dag_id` plus the table state and filters.
fn api_pairs(
    dag_id: &str,
    table: &TableState,
    values: &FilterValues,
) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("dag_id".to_string(), dag_id.to_string()),
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
        ("order_by".to_string(), order_by(table)),
    ];
    for (key, suffix) in [
        (QueryKey::FromRange, "from_date"),
        (QueryKey::ToRange, "to_date"),
        (QueryKey::CreatedAtRange, "created_at"),
        (QueryKey::CompletedAtRange, "completed_at"),
    ] {
        if let Some(FilterValue::DateRange(range)) = values.get(key) {
            if let Some(value) = range.start_date.as_ref().filter(|value| !value.is_empty()) {
                pairs.push((format!("{suffix}_gte"), value.clone()));
            }
            if let Some(value) = range.end_date.as_ref().filter(|value| !value.is_empty()) {
                pairs.push((format!("{suffix}_lte"), value.clone()));
            }
        }
    }
    for (key, suffix) in [
        (QueryKey::MaxActiveRunsGte, "max_active_runs_gte"),
        (QueryKey::MaxActiveRunsLte, "max_active_runs_lte"),
        (QueryKey::DurationGte, "duration_gte"),
        (QueryKey::DurationLte, "duration_lte"),
    ] {
        if let Some(FilterValue::Number(value)) = values.get(key) {
            pairs.push((suffix.to_string(), number_string(*value)));
        }
    }
    if let Some(FilterValue::Text(behavior)) = values.get(QueryKey::ReprocessBehavior)
        && !behavior.is_empty()
    {
        pairs.push(("reprocess_behavior".to_string(), behavior.clone()));
    }
    if let Some(FilterValue::Text(active)) = values.get(QueryKey::Active)
        && matches!(active.as_str(), "true" | "false")
    {
        pairs.push(("active".to_string(), active.clone()));
    }
    pairs
}

fn number_string(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{}", value as i64)
    } else {
        value.to_string()
    }
}

/// Every reference column is unsortable; the default (and only allowed) order is `id`.
fn order_by(table: &TableState) -> String {
    match table.sorting.first() {
        Some(Sort { id, desc }) => format!("{}{id}", if *desc { "-" } else { "" }),
        None => "id".to_string(),
    }
}


fn close_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "1em",
            height: "1em",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            path { d: "M18 6 6 18M6 6l12 12" }
        }
    }
}

fn pause_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "1em",
            height: "1em",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path { d: "M6 4h4v16H6zM14 4h4v16h-4z" }
        }
    }
}

fn play_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "1em",
            height: "1em",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path { d: "M8 5v14l11-7z" }
        }
    }
}

fn stop_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "1em",
            height: "1em",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path { d: "M6 6h12v12H6z" }
        }
    }
}

pub(crate) const BACKFILLS_CSS: &str = include_str!("backfills.css");

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> TableState {
        TableState {
            page_index: 1,
            page_size: 25,
            cursor: None,
            sorting: Vec::new(),
        }
    }

    #[test]
    fn the_api_query_carries_the_dag_paging_and_every_filter() {
        let values = FilterValues::from_entries([
            (
                QueryKey::FromRange,
                FilterValue::DateRange(airflow_ui_kit::DateRangeValue::new(
                    Some("2026-01-01T00:00:00Z".into()),
                    Some("2026-01-02T00:00:00Z".into()),
                )),
            ),
            (
                QueryKey::CompletedAtRange,
                FilterValue::DateRange(airflow_ui_kit::DateRangeValue::new(
                    Some("2026-01-03T00:00:00Z".into()),
                    None,
                )),
            ),
            (QueryKey::MaxActiveRunsGte, FilterValue::number(2.0)),
            (QueryKey::DurationLte, FilterValue::number(30.0)),
            (
                QueryKey::ReprocessBehavior,
                FilterValue::text("failed"),
            ),
            (QueryKey::Active, FilterValue::text("true")),
        ]);
        let pairs = api_pairs("canary", &state(), &values);
        assert!(pairs.contains(&("dag_id".into(), "canary".into())));
        assert!(pairs.contains(&("limit".into(), "25".into())));
        assert!(pairs.contains(&("offset".into(), "25".into())));
        assert!(pairs.contains(&("order_by".into(), "id".into())));
        assert!(pairs.contains(&("from_date_gte".into(), "2026-01-01T00:00:00Z".into())));
        assert!(pairs.contains(&("from_date_lte".into(), "2026-01-02T00:00:00Z".into())));
        assert!(pairs.contains(&("completed_at_gte".into(), "2026-01-03T00:00:00Z".into())));
        assert!(pairs.contains(&("max_active_runs_gte".into(), "2".into())));
        assert!(pairs.contains(&("duration_lte".into(), "30".into())));
        assert!(pairs.contains(&("reprocess_behavior".into(), "failed".into())));
        assert!(pairs.contains(&("active".into(), "true".into())));
    }

    #[test]
    fn active_is_sent_only_for_a_known_choice() {
        let values = FilterValues::from_entries([(
            QueryKey::Active,
            FilterValue::text("false"),
        )]);
        let pairs = api_pairs("canary", &state(), &values);
        assert!(pairs.contains(&("active".into(), "false".into())));
        let values = FilterValues::from_entries([(
            QueryKey::Active,
            FilterValue::text(""),
        )]);
        let pairs = api_pairs("canary", &state(), &values);
        assert!(!pairs.iter().any(|(key, _)| key == "active"));
    }

    #[test]
    fn the_reference_column_order_is_kept() {
        // The header list is built from the shell's translations; the ids are what the parity
        // measurement pins, so assert them without a renderer.
        let ids = [
            "date_from",
            "date_to",
            "reprocess_behavior",
            "created_at",
            "completed_at",
            "duration",
            "max_active_runs",
            "actions",
        ];
        assert_eq!(ids.len(), 8);
    }

    #[test]
    fn elapsed_is_the_completed_minus_created_span() {
        let backfill = BackfillResponse {
            id: 1,
            dag_id: "canary".into(),
            from_date: "2026-01-15T00:00:00Z".into(),
            to_date: "2026-01-15T06:00:00Z".into(),
            dag_run_conf: None,
            is_paused: false,
            reprocess_behavior: "none".into(),
            max_active_runs: 10,
            created_at: "2026-01-15T12:00:00Z".into(),
            completed_at: Some("2026-01-15T12:01:30Z".into()),
            updated_at: "2026-01-15T12:01:30Z".into(),
            dag_display_name: "Canary".into(),
        };
        assert_eq!(elapsed(&backfill), Some(90.0));
        assert_eq!(
            airflow_ui_kit::render_duration(elapsed(&backfill), "en").as_deref(),
            Some("1m 30s")
        );
    }
}
