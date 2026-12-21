//! `/task_instances`: the global Task Instance list (RT-04).
//!
//! Ports `pages/TaskInstances/TaskInstances.tsx` and `TaskInstancesFilter.tsx` of Apache Airflow
//! 3.4.0: the column set/defaults, the cursor-paginated
//! `GET /api/v2/dags/~/dagRuns/~/taskInstances`, the filter bar, row actions (note, clear, mark,
//! delete, plugin actions) and the selection ActionBar with bulk clear/mark/delete.

use std::collections::BTreeMap;

use airflow_ui_api::dto::runs::{TaskInstanceCollection, TaskInstanceResponse};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::filters::{FilterBar, FilterValues};
use airflow_ui_kit::{
    ActionBar, ActionBarCloseTrigger, ActionBarSelectionTrigger, ActionBarSeparator, DataTable,
    DataTableColumn, DataTableRow, DurationCell, RetainedSelection, TableDisplay, Time,
    TruncatedText,
};
use dioxus::document::Title;
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::refresh::RefetchInterval;
use crate::data::runs_server as server;
use crate::data::server_fns::{
    task_instances_scoped, task_instances_scoped_key,
};
use crate::shell::{DagsLayout, ShellContext, filter_bar_labels, table_labels, use_shell};

use super::actions::{
    BulkClearTaskInstancesButton, BulkDeleteTaskInstancesButton, BulkMarkTaskInstancesButton,
    ClearTaskInstanceButton, DeleteTaskInstanceButton, MarkTaskInstanceButton,
    TaskInstanceNoteButton,
};
use super::cells;
use super::filters::{
    ListKind, RunsUrlState, TASK_INSTANCES_PATH, api_query, current_query, model_name,
    push_url, replace_url, state_from_preset, task_instance_configs_for_scope,
    task_instance_key,
};
use super::preset_menu::RunsPresetMenu;

/// The initial column visibility (`TaskInstances.tsx:190-200`).
fn initial_visibility() -> BTreeMap<String, bool> {
    [
        ("dag_run_id", false),
        ("dag_version", false),
        ("end_date", false),
        ("executor", false),
        ("hostname", false),
        ("pool", false),
        ("queue", false),
    ]
    .into_iter()
    .map(|(id, visible)| (id.to_string(), visible))
    .collect()
}

/// The standalone page keeps the `DagsLayout` sub-nav; the run tab mounts the table directly.
#[component]
fn PageChrome(embedded: bool, children: Element) -> Element {
    if embedded {
        rsx! { {children} }
    } else {
        rsx! { DagsLayout { {children} } }
    }
}

/// The route's task filter on the list query (`taskId`/`taskGroupId` upstream, where the table
/// reads the route with `useParams`). The Dag and run travel in the server function's path.
/// The API's `~` sentinel: a Dag-scoped route has no run, so it reads every run of the Dag.
fn scoped_run_id<'a>(dag_id: Option<&'a str>, run_id: Option<&'a str>) -> Option<&'a str> {
    run_id.filter(|run| !run.is_empty()).or(dag_id.map(|_| "~"))
}

fn scope_query(query: String, group_id: Option<&str>, task_id: Option<&str>) -> String {
    if group_id.is_none() && task_id.is_none() {
        return query;
    }
    let mut pairs: Vec<(String, String)> = form_urlencoded::parse(query.as_bytes())
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    for (key, value) in [("task_group_id", group_id), ("task_id", task_id)] {
        if let Some(value) = value {
            pairs.push((key.to_string(), value.to_string()));
        }
    }
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

fn columns(
    shell: &ShellContext,
    has_loop_iteration: bool,
    hide_dag: bool,
    hide_run: bool,
    hide_task: bool,
    multi_team: bool,
) -> Vec<DataTableColumn> {
    // `TaskInstances.tsx:121-170`: a Dag route hides the Dag column, a run route also hides the
    // run columns, and a task route hides the task column instead.
    let mut columns = Vec::new();
    if !hide_dag {
        columns.push(
            DataTableColumn::text("dag_display_name", shell.t("common", "dagId")).not_sortable(),
        );
    }
    if !hide_run {
        columns.push(DataTableColumn::text("run_after", shell.t("common", "dagRun_one")));
        columns.push(
            DataTableColumn::text("dag_run_id", shell.t("common", "dagRunId")).not_sortable(),
        );
    }
    if !hide_task {
        columns.push(
            DataTableColumn::text("task_display_name", shell.t("common", "taskId")).not_sortable(),
        );
    }
    columns.push(DataTableColumn::text("rendered_map_index", shell.t("common", "mapIndex")));
    if has_loop_iteration {
        columns
            .push(DataTableColumn::text("loop", shell.t("common", "filters.loop")).not_sortable());
        columns.push(
            DataTableColumn::text(
                "loop_iteration",
                shell.t("common", "taskInstance.iteration"),
            )
            .not_sortable(),
        );
    }
    columns.push(DataTableColumn::text("state", shell.t("common", "state")));
    if multi_team {
        columns.push(
            DataTableColumn::text("team_name", shell.t("common", "dagDetails.team"))
                .not_sortable(),
        );
    }
    columns.extend([
        DataTableColumn::text("start_date", shell.t("common", "startDate")),
        DataTableColumn::text("end_date", shell.t("common", "endDate")),
        DataTableColumn::text("try_number", shell.t("common", "tryNumber")).not_sortable(),
        DataTableColumn::text("pool", shell.t("common", "taskInstance.pool")).not_sortable(),
        DataTableColumn::text("queue", shell.t("common", "taskInstance.queue")).not_sortable(),
        DataTableColumn::text("executor", shell.t("common", "taskInstance.executor"))
            .not_sortable(),
        DataTableColumn::text("hostname", shell.t("common", "taskInstance.hostname"))
            .not_sortable(),
        DataTableColumn::text("operator_name", shell.t("common", "task.operator")).not_sortable(),
        DataTableColumn::text("duration", shell.t("common", "duration")),
        DataTableColumn::text("dag_version", shell.t("common", "taskInstance.dagVersion"))
            .not_sortable(),
        DataTableColumn::new("actions", rsx! { "" })
            .not_sortable()
            .not_hideable()
            .skeleton_width(10),
    ]);
    columns
}

fn truncated(text: String) -> Element {
    rsx! { TruncatedText { text } }
}

#[allow(clippy::too_many_arguments)]
fn cells_for(
    shell: &ShellContext,
    ti: &TaskInstanceResponse,
    has_loop_iteration: bool,
    hide_dag: bool,
    hide_run: bool,
    hide_task: bool,
    link_start_date: bool,
    multi_team: bool,
    persistent_search: &str,
) -> Vec<Element> {
    let timezone = shell.timezone();
    let with_persistent = |href: String| {
        if persistent_search.is_empty() {
            href
        } else {
            airflow_ui_api::merge_persistent_search_href(&href, persistent_search)
        }
    };
    let dag_href = with_persistent(format!("/dags/{}", ti.dag_id));
    let run_href = with_persistent(format!("/dags/{}/runs/{}", ti.dag_id, ti.dag_run_id));
    let task_href = with_persistent(cells::task_instance_href(ti));
    let mut cells = Vec::new();
    if !hide_dag {
        cells.push(rsx! { a { href: airflow_ui_api::with_base(&dag_href), {truncated(ti.dag_display_name.clone())} } });
    }
    if !hide_run {
        // The run cell links to the task instance on a task route, like `TaskInstances.tsx:143`.
        cells.push(if hide_task {
            rsx! {
                a { class: "runs-strong-link", href: airflow_ui_api::with_base(&task_href),
                    Time { datetime: ti.run_after.clone(), timezone: timezone.clone() }
                }
            }
        } else {
            rsx! { Time { datetime: ti.run_after.clone(), timezone: timezone.clone() } }
        });
        cells.push(rsx! { a { href: airflow_ui_api::with_base(&run_href), {truncated(ti.dag_run_id.clone())} } });
    }
    if !hide_task {
        cells.push(
            rsx! { a { class: "runs-strong-link", href: airflow_ui_api::with_base(&task_href), {truncated(ti.task_display_name.clone())} } },
        );
    }
    cells.push(if ti.map_index >= 0 {
        rsx! {
            a {
                class: "runs-strong-link",
                href: airflow_ui_api::with_base(&task_href),
                "{ti.rendered_map_index.clone().unwrap_or_else(|| ti.map_index.to_string())}"
            }
        }
    } else {
        rsx! { "{ti.rendered_map_index.clone().unwrap_or_default()}" }
    });
    if has_loop_iteration {
        let loop_id = ti
            .loop_iteration
            .as_ref()
            .map(|iteration| iteration.loop_id.clone())
            .unwrap_or_default();
        let iteration = ti
            .loop_iteration
            .as_ref()
            .map(|iteration| iteration.iteration.to_string())
            .unwrap_or_default();
        cells.push(rsx! { "{loop_id}" });
        cells.push(rsx! { "{iteration}" });
    }
    // `TaskInstances.tsx`: on a task route the start date links to the instance, in the same bold
    // link the run-after and task cells use.
    cells.push(rsx! { {cells::state_badge(shell, ti.state.as_deref(), None)} });
    if multi_team {
        cells.push(rsx! {
            crate::pages::teams::TeamName { team_name: ti.team_name.clone() }
        });
    }
    cells.push(if link_start_date {
        rsx! {
            a { class: "runs-strong-link", href: airflow_ui_api::with_base(&task_href),
                Time { datetime: ti.start_date.clone(), timezone: timezone.clone() }
            }
        }
    } else {
        rsx! { Time { datetime: ti.start_date.clone(), timezone: timezone.clone() } }
    });
    cells.extend([
        rsx! { Time { datetime: ti.end_date.clone(), timezone: timezone.clone() } },
        rsx! { "{ti.try_number}" },
        rsx! { "{ti.pool}" },
        rsx! { "{ti.queue.clone().unwrap_or_default()}" },
        rsx! { "{ti.executor.clone().unwrap_or_default()}" },
        rsx! { "{ti.hostname.clone().unwrap_or_default()}" },
        rsx! { "{ti.operator_name.clone().unwrap_or_default()}" },
        rsx! { DurationCell { duration: ti.duration, locale: shell.language() } },
        rsx! { {cells::task_instance_version_cell(shell, ti)} },
        rsx! {
            div { class: "runs-row-actions",
                TaskInstanceNoteButton { ti: ti.clone() }
                ClearTaskInstanceButton { ti: ti.clone() }
                MarkTaskInstanceButton { ti: ti.clone() }
                DeleteTaskInstanceButton { ti: ti.clone() }
                crate::plugins::PluginActions {
                    entity: crate::plugins::PluginActionEntity::TaskInstance {
                        task_instance: serde_json::to_value(ti).unwrap_or(Value::Null),
                    },
                    size: crate::plugins::PluginActionSize::Xs,
                }
            }
        },
    ]);
    cells
}

/// RT-04: the standalone `/task_instances` page.
#[component]
pub(crate) fn TaskInstancesPage() -> Element {
    rsx! { TaskInstancesTable {} }
}

/// The task-instance table, also mounted inside a Dag run's default tab
/// (`pages/TaskInstances/TaskInstances.tsx` reads the route's Dag/run from `useParams`).
#[component]
pub(crate) fn TaskInstancesTable(
    /// The run route's Dag: hides the Dag column and scopes the query.
    #[props(default)] dag_id: Option<String>,
    /// The run route's run: hides the run column and scopes the query.
    #[props(default)] run_id: Option<String>,
    /// A task-group route's group: scopes the query and keeps the task column.
    #[props(default)] group_id: Option<String>,
    /// A task route's task: hides the task column and scopes the query.
    #[props(default)] task_id: Option<String>,
    /// The URL the table's state is written to; defaults to the standalone page.
    #[props(default)] path: Option<String>,
) -> Element {
    let embedded = dag_id.is_some() || run_id.is_some() || group_id.is_some() || task_id.is_some();
    let page_path = path.unwrap_or_else(|| TASK_INSTANCES_PATH.to_string());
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
    let title = format!(
        "{} - {instance_name}",
        shell.t("common", "taskInstance_other")
    );
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let team_options = crate::pages::teams::use_team_options(multi_team)?;

    let mut configs =
        task_instance_configs_for_scope(&shell, dag_id.as_deref(), run_id.as_deref());
    if multi_team {
        configs.push(crate::pages::teams::filter_config(&shell, &team_options));
    }
    let initial_url = use_hook(current_query);
    let initial_state = RunsUrlState::read(
        &initial_url,
        &configs,
        &page_path,
        fallback_page_size,
    );
    let mut state = use_signal(|| initial_state.clone());
    let mut url = use_signal(|| initial_url.clone());
    let mut selection = use_signal(RetainedSelection::<TaskInstanceResponse>::new);

    let current_state = state();
    let (key, query_string) = api_query(&current_state, ListKind::TaskInstances);
    let team_pairs = crate::pages::teams::pairs(&current_state.filters);
    let key = key.params(team_pairs.clone());
    let query_string = crate::pages::teams::append_pairs(query_string, &team_pairs);
    let query_string = scope_query(query_string, group_id.as_deref(), task_id.as_deref());
    let run_scope = scoped_run_id(dag_id.as_deref(), run_id.as_deref());
    let key = match (dag_id.as_deref(), run_scope) {
        (Some(dag_id), Some(run_id)) => {
            task_instances_scoped_key(dag_id, run_id, &query_string)
        }
        _ => {
            let mut key = key;
            for (name, value) in [
                ("dag_id", dag_id.as_deref()),
                ("run_id", run_id.as_deref()),
                ("task_group_id", group_id.as_deref()),
                ("task_id", task_id.as_deref()),
            ] {
                if let Some(value) = value {
                    key = key.param(name, value);
                }
            }
            key
        }
    };
    let auto_refresh = crate::data::config::use_auto_refresh()?;
    let interval = auto_refresh.base().map(|base| {
        RefetchInterval::dynamic(move |data: Option<&TaskInstanceCollection>| {
            let pending = data.is_some_and(|data| {
                data.task_instances.iter().any(|ti| {
                    matches!(
                        ti.state.as_deref(),
                        None | Some("queued")
                            | Some("running")
                            | Some("scheduled")
                            | Some("up_for_retry")
                            | Some("up_for_reschedule")
                            | Some("deferred")
                            | Some("restarting")
                            | Some("awaiting_input")
                    )
                })
            });
            pending.then_some(base)
        })
    });
    let scope_dag = dag_id.clone();
    let scope_run = run_scope.map(str::to_string);
    let query = use_query(
        key,
        move || {
            let query = query_string.clone();
            let dag_id = scope_dag.clone();
            let run_id = scope_run.clone();
            async move {
                match (dag_id, run_id) {
                    // A Dag/run route scopes the list by path, like the reference.
                    (Some(dag_id), Some(run_id)) => {
                        task_instances_scoped(dag_id, run_id, query)
                            .await
                            .map_err(QueryError::from_server_fn)
                    }
                    _ => server::task_instances(Some(query))
                        .await
                        .map_err(QueryError::from_server_fn),
                }
            }
        },
        QueryOptions {
            refetch_interval: interval,
            placeholder_data: true,
            ..QueryOptions::default()
        },
    )?;

    let apply_path = page_path.clone();
    let apply_configs = configs.clone();
    let apply = use_callback(move |(next, push): (RunsUrlState, bool)| {
        let configs = apply_configs.clone();
        let next_url = next.url(&url.peek(), &configs, &apply_path, fallback_page_size);
        url.set(next_url.clone());
        state.set(next.clone());
        if push {
            push_url(&apply_path, &next_url);
        } else {
            replace_url(&apply_path, &next_url);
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
    let preset_path = page_path.clone();
    let preset_configs = configs.clone();
    let apply_preset = use_callback(move |preset: airflow_ui_kit::PresetFilter| {
        let next = state_from_preset(
            &preset,
            &preset_configs,
            &preset_path,
            fallback_page_size,
        );
        apply.call((next, true));
    });

    let data = query
        .data
        .clone()
        .unwrap_or_else(TaskInstanceCollection::empty);
    let error = query.error.clone().map(|error| airflow_ui_kit::ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let has_loop_iteration = data
        .task_instances
        .iter()
        .any(|ti| ti.loop_iteration.is_some());
    let hide_dag = dag_id.is_some();
    let hide_run = run_id.is_some();
    let hide_task = task_id.is_some();
    let link_start_date = hide_run && hide_task;
    let persistent_search = if dag_id.is_some() {
        url().to_query_string()
    } else {
        String::new()
    };
    let rows: Vec<DataTableRow> = data
        .task_instances
        .iter()
        .map(|ti| {
            DataTableRow::new(
                task_instance_key(ti),
                cells_for(
                    &shell,
                    ti,
                    has_loop_iteration,
                    hide_dag,
                    hide_run,
                    hide_task,
                    link_start_date,
                    multi_team,
                    &persistent_search,
                ),
            )
        })
        .collect();
    let current = state();
    let total = data.total_entries.unwrap_or(0).max(0) as usize;
    let selected_rows = selection
        .read()
        .selected_items(&data.task_instances, task_instance_key);
    let selected_keys = selection.read().keys();
    let selected_count = selected_rows.len();
    let selection_rows = data.task_instances.clone();
    let model = shell.t("common", "taskInstance_other");
    let model_for_count =
        Callback::new(move |count: usize| model_name(&shell, ListKind::TaskInstances, count));
    let no_rows = shell.t_args(
        "common",
        "noItemsFound",
        &TranslateArgs::new().var("modelName", &model_name(&shell, ListKind::TaskInstances, 0)),
    );
    let deselect = EventHandler::new(move |keys: Vec<String>| {
        selection.write().deselect(&keys);
    });
    let advanced_search = configs
        .iter()
        .filter(|config| config.supports_advanced_search)
        .map(|config| (config.key, current.advanced_enabled(config.key)))
        .collect::<Vec<_>>();
    let labels = filter_bar_labels(&shell);
    let preset_url = current.url(&url(), &configs, &page_path, fallback_page_size);
    let is_loading = query.is_loading();
    let filter_bar = rsx! {
        FilterBar {
            configs: configs.clone(),
            initial_values: current.filters.clone(),
            advanced_search,
            on_filters_change: move |values| filters_change.call(values),
            on_advanced_search_change: move |change| advanced_change.call(change),
            timezone: shell.timezone(),
            labels: labels.clone(),
            // `TaskInstancesFilter`: the preset menu shows when the route has no run.
            preset_filters: run_id.is_none().then(|| rsx! {
                RunsPresetMenu {
                    path: page_path.clone(),
                    current: preset_url.clone(),
                    on_apply: move |preset| apply_preset.call(preset),
                }
            }),
        }
    };

    rsx! {
        if !embedded {
            Title { "{title}" }
        }
        style { dangerous_inner_html: super::RUNS_CSS }
        style { dangerous_inner_html: crate::plugins::PLUGIN_HOST_CSS }
        PageChrome { embedded,
            div { class: "runs-page", style: "display:contents",
                    if let Some(error) = error {
                        airflow_ui_kit::ErrorAlert { error }
                    }
                    DataTable {
                        columns: columns(&shell, has_loop_iteration, hide_dag, hide_run, hide_task, multi_team),
                        rows,
                        model_name: model,
                        storage_model_name: Some("common:taskInstance".to_string()),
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
                        labels: table_labels(&shell),
                        filter_actions: filter_bar,
                        selectable: true,
                        selected_rows: selected_keys,
                        on_selection_change: move |keys: Vec<String>| {
                            selection
                                .write()
                                .sync(&keys, &selection_rows, task_instance_key);
                        },
                    }
                    ActionBar {
                        open: selected_count > 0,
                        ActionBarSelectionTrigger {
                            "{cells::selected_label(&shell, selected_count)}"
                        }
                        ActionBarSeparator {}
                        BulkClearTaskInstancesButton {
                            selected: selected_rows.clone(),
                            on_deselect: deselect,
                        }
                        BulkMarkTaskInstancesButton {
                            selected: selected_rows.clone(),
                            on_deselect: deselect,
                        }
                        BulkDeleteTaskInstancesButton {
                            selected: selected_rows,
                            on_deselect: deselect,
                        }
                        ActionBarCloseTrigger {
                            on_close: move |_| selection.write().clear(),
                        }
                    }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ti() -> TaskInstanceResponse {
        TaskInstanceResponse {
            id: "00000000-0000-0000-0000-000000000001".into(),
            task_id: "work".into(),
            dag_id: "ui_parity_healthy".into(),
            dag_run_id: "manual__2026-01-15T12:00:00+00:00".into(),
            map_index: -1,
            region_id: None,
            region_index: None,
            in_loop: false,
            loop_iteration: None,
            logical_date: Some("2026-01-15T12:00:00Z".into()),
            run_after: Some("2026-01-15T12:00:00Z".into()),
            start_date: Some("2026-01-15T12:00:01Z".into()),
            end_date: Some("2026-01-15T12:00:11Z".into()),
            duration: Some(10.0),
            state: Some("success".into()),
            try_number: 1,
            max_tries: 2,
            task_display_name: "work".into(),
            dag_display_name: "Healthy".into(),
            hostname: Some("worker".into()),
            unixname: None,
            pool: "default_pool".into(),
            pool_slots: 1,
            queue: Some("default".into()),
            priority_weight: Some(1),
            operator: Some("PythonOperator".into()),
            operator_name: Some("PythonOperator".into()),
            queued_when: None,
            scheduled_when: None,
            pid: None,
            executor: Some("default".into()),
            executor_config: "{}".into(),
            note: None,
            rendered_map_index: None,
            rendered_fields: None,
            trigger: None,
            triggerer_job: None,
            dag_version: None,
            team_name: None,
            state_reason: None,
            retry_at: None,
        }
    }

    #[component]
    fn ColumnsProbe(has_loop: bool, multi_team: bool) -> Element {
        let shell = use_shell();
        let ids = columns(&shell, has_loop, false, false, false, multi_team)
            .iter()
            .map(|column| column.id.clone())
            .collect::<Vec<_>>()
            .join(",");
        rsx! { "{ids}" }
    }

    #[component]
    fn RowProbe(ti: TaskInstanceResponse) -> Element {
        let shell = use_shell();
        rsx! {
            table { tbody { tr { {cells_for(&shell, &ti, false, false, false, false, false, false, "").into_iter()} } } }
        }
    }

    #[component]
    fn LinkedRowProbe(ti: TaskInstanceResponse) -> Element {
        let shell = use_shell();
        rsx! {
            table { tbody { tr { {cells_for(&shell, &ti, false, true, true, false, true, false, "").into_iter()} } } }
        }
    }

    #[component]
    fn LinkedRowWithFiltersProbe(ti: TaskInstanceResponse) -> Element {
        let shell = use_shell();
        rsx! {
            table { tbody { tr { {cells_for(&shell, &ti, false, false, false, false, true, false, "state=failed&log_search=foo").into_iter()} } } }
        }
    }

    #[test]
    fn a_dag_only_scope_reads_every_run_of_the_dag() {
        assert_eq!(scoped_run_id(Some("dag"), None), Some("~"));
        assert_eq!(scoped_run_id(Some("dag"), Some("run")), Some("run"));
        assert_eq!(scoped_run_id(None, None), None);
    }

    #[test]
    fn columns_match_the_reference_order_and_defaults() {
        let html = super::super::test_support::render_with_shell(rsx! {
            ColumnsProbe { has_loop: false, multi_team: false }
        });
        assert_eq!(
            html,
            "dag_display_name,run_after,dag_run_id,task_display_name,rendered_map_index,state,\
             start_date,end_date,try_number,pool,queue,executor,hostname,operator_name,duration,\
             dag_version,actions"
        );
        let with_team = super::super::test_support::render_with_shell(rsx! {
            ColumnsProbe { has_loop: false, multi_team: true }
        });
        assert_eq!(
            with_team,
            "dag_display_name,run_after,dag_run_id,task_display_name,rendered_map_index,state,\
             team_name,start_date,end_date,try_number,pool,queue,executor,hostname,operator_name,\
             duration,dag_version,actions"
        );
        let visibility = initial_visibility();
        for hidden in [
            "dag_run_id",
            "dag_version",
            "end_date",
            "executor",
            "hostname",
            "pool",
            "queue",
        ] {
            assert_eq!(visibility.get(hidden), Some(&false), "{hidden}");
        }
    }

    #[test]
    fn the_start_date_links_only_on_a_task_route() {
        let plain = super::super::test_support::render_with_shell(rsx! {
            RowProbe { ti: ti() }
        });
        let linked = super::super::test_support::render_with_shell(rsx! {
            LinkedRowProbe { ti: ti() }
        });
        // Both probes render the task-name link; only the task route adds the start-date one.
        assert_eq!(plain.matches("runs-strong-link").count(), 1);
        assert_eq!(linked.matches("runs-strong-link").count(), 2);
        assert!(linked.contains("/tasks/work"));
    }

    #[test]
    fn a_mapped_row_links_its_map_index() {
        let mut instance = ti();
        instance.map_index = 2;
        instance.rendered_map_index = Some("eu-west".into());
        let html = super::super::test_support::render_with_shell(rsx! {
            RowProbe { ti: instance }
        });
        assert!(html.contains("eu-west"));
        assert!(html.contains("/mapped/2"));
        assert!(html.contains("Success"));
        assert!(html.contains("runs-strong-link"));
    }

    #[test]
    fn row_links_merge_persistent_filters_when_inside_a_dag() {
        let html = super::super::test_support::render_with_shell(rsx! {
            LinkedRowWithFiltersProbe { ti: ti() }
        });
        assert!(html.contains("/dags/ui_parity_healthy?state=failed&#38;log_search=foo"), "{html}");
        assert!(
            html.contains("/dags/ui_parity_healthy/runs/manual__2026-01-15T12:00:00+00:00?state=failed&#38;log_search=foo"),
            "{html}"
        );
        assert!(
            html.contains("/dags/ui_parity_healthy/runs/manual__2026-01-15T12:00:00+00:00/tasks/work?state=failed&#38;log_search=foo"),
            "{html}"
        );
    }

    #[test]
    fn loop_columns_appear_only_with_loop_data() {
        let without = super::super::test_support::render_with_shell(rsx! {
            ColumnsProbe { has_loop: false, multi_team: false }
        });
        let with = super::super::test_support::render_with_shell(rsx! {
            ColumnsProbe { has_loop: true, multi_team: false }
        });
        assert!(!without.contains("loop,"));
        assert!(with.contains("loop,loop_iteration"));
    }
}
