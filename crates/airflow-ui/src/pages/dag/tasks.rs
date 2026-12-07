//! RT-07: the Dag Tasks tab.
//!
//! Ports `pages/Dag/Tasks/Tasks.tsx` and `TaskFilters/TaskFilters.tsx` (Apache Airflow 3.4.0):
//! every task of the Dag as a card (the reference passes `displayMode="card"`) with the Task ID
//! link, trigger rule, operator, retries and mapped columns, filtered client-side by the search
//! box, the operator / trigger-rule / retries multi-selects and the mapped select.
//!
//! The filters live in the URL under the same keys as `SearchParamsKeys`; the reset button writes
//! an empty query. The task list is one read of `GET /api/v2/dags/{dag_id}/tasks`.

use airflow_ui_api::TableState;
use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, ErrorAlert, SearchBar, TableDisplay,
    TableLabels,
};
use dioxus::prelude::*;

use crate::data::dag::TaskCollection;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::shell::use_shell;

use super::query::{TaskFilters, current_query, push_url};

#[component]
pub(crate) fn TasksTab(dag_id: String) -> Element {
    let shell = use_shell();
    let path = format!("/dags/{dag_id}/tasks");
    let initial = use_hook(current_query);
    let mut filters = use_signal(|| TaskFilters::read(&initial));
    let mut url = use_signal(|| initial.clone());

    let tasks_query = use_query(
        crate::data::dag::tasks_key(&dag_id),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    crate::data::dag::tasks(dag_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let data = tasks_query.data.clone().unwrap_or(TaskCollection {
        tasks: Vec::new(),
        total_entries: 0,
    });
    let error = tasks_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });

    let apply = use_callback({
        let path = path.clone();
        move |next: TaskFilters| {
            let mut params = url.peek().clone();
            next.write(&mut params);
            url.set(params.clone());
            filters.set(next);
            push_url(&path, &params);
        }
    });

    let current = filters();
    let mut search_generation = use_signal(|| 0u64);
    let search = use_callback({
        let apply = apply;
        move |value: String| {
            let next_generation = *search_generation.peek() + 1;
            search_generation.set(next_generation);
            // `SearchBar` debounces 200 ms upstream; a cleared search applies immediately.
            if value.is_empty() {
                let mut next = filters();
                next.name_pattern.clear();
                apply.call(next);
                return;
            }
            spawn(async move {
                debounce().await;
                if *search_generation.peek() != next_generation {
                    return;
                }
                let mut next = filters();
                next.name_pattern = value;
                apply.call(next);
            });
        }
    });
    let filtered = data
        .tasks
        .iter()
        .filter(|task| current.matches(task))
        .cloned()
        .collect::<Vec<_>>();

    let operators = unique(
        data.tasks
            .iter()
            .filter_map(|task| task.operator_name.clone()),
    );
    let trigger_rules = unique(
        data.tasks
            .iter()
            .filter_map(|task| task.trigger_rule.clone()),
    );
    let retries = unique(data.tasks.iter().map(|task| task.retries.to_string()));
    let model_no_count = shell.t("common", "task_other");
    let model_for_count = {
        let shell = shell;
        Callback::new(move |count: usize| {
            shell.t_args(
                "common",
                "task",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };
    let columns = vec![
        DataTableColumn::text("task_display_name", shell.t("common", "taskId")).not_sortable(),
        DataTableColumn::text("trigger_rule", shell.t("common", "task.triggerRule")).not_sortable(),
        DataTableColumn::text("operator_name", shell.t("common", "task.operator")).not_sortable(),
        DataTableColumn::text("retries", shell.t("tasks", "retries")).not_sortable(),
        DataTableColumn::text("is_mapped", shell.t("tasks", "mapped")).not_sortable(),
    ];
    let rows = filtered
        .iter()
        .map(|task| {
            let display = task
                .task_display_name
                .clone()
                .unwrap_or_else(|| task.task_id.clone());
            DataTableRow::new(
                task.task_id.clone(),
                vec![
                    rsx! {
                        a {
                            class: "dag-task-card__title",
                            href: format!("/dags/{dag_id}/tasks/{}", task.task_id),
                            "{display}"
                        }
                    },
                    rsx! { {task.trigger_rule.clone().unwrap_or_default()} },
                    rsx! { {task.operator_name.clone().unwrap_or_default()} },
                    rsx! { {task.retries.to_string()} },
                    rsx! { {task.is_mapped.to_string()} },
                ],
            )
        })
        .collect::<Vec<_>>();
    let total = filtered.len();
    let reset_label = shell.t_args(
        "common",
        "table.filterReset",
        &airflow_ui_i18n::TranslateArgs::new().count(current.count() as f64),
    );
    let empty = shell.t("common", "table.noResultsFound");

    rsx! {
        div { class: "dag-tasks",
            ErrorAlert { error }
            DataTable {
                columns,
                rows,
                model_name: "common:task".to_string(),
                model_name_for_count: Some(model_for_count),
                model_name_no_count: Some(model_no_count),
                display_mode: TableDisplay::Table,
                is_loading: tasks_query.is_loading(),
                state: TableState {
                    page_index: 0,
                    page_size: 50,
                    cursor: None,
                    sorting: Vec::new(),
                },
                total: Some(total),
                no_rows_message: rsx! { "{empty}" },
                labels: TableLabels::default(),
                filter_actions: rsx! {
                    div { class: "dag-tasks__filters",
                        div { class: "dag-tasks__search",
                            SearchBar {
                                default_value: current.name_pattern.clone(),
                                placeholder: shell.t("tasks", "searchTasks"),
                                clear_label: shell.t("dags", "search.clear"),
                                on_change: move |value: String| search.call(value),
                            }
                            if current.count() > 0 {
                                button {
                                    r#type: "button",
                                    class: "dag-tasks__reset",
                                    onclick: move |_| apply.call(TaskFilters::default()),
                                    {x_icon()}
                                    "{reset_label}"
                                }
                            }
                        }
                        div { class: "dag-tasks__selects",
                            AttrSelectMulti {
                                test_id: "operator-filter",
                                placeholder: shell.t("tasks", "selectOperator"),
                                values: operators.clone(),
                                selected: current.operators.clone(),
                                on_change: {
                                    let apply = apply;
                                    move |values: Vec<String>| {
                                        let mut next = filters();
                                        next.operators = values;
                                        apply.call(next);
                                    }
                                },
                            }
                            AttrSelectMulti {
                                test_id: "trigger-rule-filter",
                                placeholder: shell.t("tasks", "selectTriggerRules"),
                                values: trigger_rules.clone(),
                                selected: current.trigger_rules.clone(),
                                on_change: {
                                    let apply = apply;
                                    move |values: Vec<String>| {
                                        let mut next = filters();
                                        next.trigger_rules = values;
                                        apply.call(next);
                                    }
                                },
                            }
                            AttrSelectMulti {
                                test_id: "retries-filter",
                                prefix: shell.t("tasks", "retries"),
                                placeholder: shell.t("tasks", "selectRetryValues"),
                                values: retries.clone(),
                                selected: current.retries.clone(),
                                on_change: {
                                    let apply = apply;
                                    move |values: Vec<String>| {
                                        let mut next = filters();
                                        next.retries = values;
                                        apply.call(next);
                                    }
                                },
                            }
                            AttrSelectSingle {
                                test_id: "select-mapped",
                                placeholder: shell.t("tasks", "selectMapped"),
                                values: vec![
                                    ("true".to_string(), shell.t("tasks", "mapped")),
                                    ("false".to_string(), shell.t("tasks", "notMapped")),
                                ],
                                selected: current.mapped.clone(),
                                on_change: {
                                    let apply = apply;
                                    move |value: Option<String>| {
                                        let mut next = filters();
                                        next.mapped = value;
                                        apply.call(next);
                                    }
                                },
                            }
                        }
                    }
                },
            }
        }
    }
}

/// The multi-select (`AttrSelectFilterMulti`): a closed trigger plus a checkbox list.
#[component]
fn AttrSelectMulti(
    test_id: String,
    #[props(default)] prefix: String,
    placeholder: String,
    values: Vec<String>,
    selected: Vec<String>,
    on_change: EventHandler<Vec<String>>,
) -> Element {
    let mut open = use_signal(|| false);
    let mut display = selected.join(", ");
    if !display.is_empty() && !prefix.is_empty() {
        display = format!("{prefix}: {display}");
    }
    let trigger = if display.is_empty() {
        placeholder
    } else {
        display
    };
    rsx! {
        div { class: "dag-filter-select",
            button {
                r#type: "button",
                class: "dag-filter-select__trigger",
                "data-testid": test_id,
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                "{trigger}"
                {chevron()}
            }
            if open() {
                div { class: "dag-filter-select__menu", role: "listbox", aria_multiselectable: "true",
                    for value in values.clone() {
                        {
                            let checked = selected.contains(&value);
                            let next = {
                                let mut next = selected.clone();
                                if checked {
                                    next.retain(|item| item != &value);
                                } else {
                                    next.push(value.clone());
                                }
                                next
                            };
                            rsx! {
                                button {
                                    r#type: "button",
                                    role: "option",
                                    class: "dag-filter-select__option",
                                    aria_selected: checked,
                                    onclick: move |_| on_change.call(next.clone()),
                                    if checked { "✓ " }
                                    "{value}"
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The single-select (`AttrSelectFilter`) with a clear option.
#[component]
fn AttrSelectSingle(
    test_id: String,
    placeholder: String,
    values: Vec<(String, String)>,
    selected: Option<String>,
    on_change: EventHandler<Option<String>>,
) -> Element {
    let mut open = use_signal(|| false);
    let trigger = selected
        .as_ref()
        .and_then(|selected| {
            values
                .iter()
                .find(|(value, _)| value == selected)
                .map(|(_, label)| label.clone())
        })
        .unwrap_or_else(|| placeholder.clone());
    rsx! {
        div { class: "dag-filter-select",
            button {
                r#type: "button",
                class: "dag-filter-select__trigger",
                "data-testid": test_id,
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                "{trigger}"
                {chevron()}
            }
            if open() {
                div { class: "dag-filter-select__menu", role: "listbox",
                    for (value, label) in values.clone() {
                        {
                            let chosen = selected.as_deref() == Some(value.as_str());
                            let next_value = value.clone();
                            rsx! {
                                button {
                                    r#type: "button",
                                    role: "option",
                                    class: "dag-filter-select__option",
                                    aria_selected: chosen,
                                    onclick: move |_| {
                                        on_change.call(Some(next_value.clone()));
                                        open.set(false);
                                    },
                                    "{label}"
                                }
                            }
                        }
                    }
                    button {
                        r#type: "button",
                        class: "dag-filter-select__option",
                        onclick: move |_| {
                            on_change.call(None);
                            open.set(false);
                        },
                        {placeholder}
                    }
                }
            }
        }
    }
}

fn unique(values: impl Iterator<Item = String>) -> Vec<String> {
    let mut values = values.collect::<Vec<_>>();
    values.sort();
    values.dedup();
    values
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn debounce() {
    gloo_timers::future::TimeoutFuture::new(200).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn debounce() {}

fn chevron() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "m6 9 6 6 6-6" }
        }
    }
}

fn x_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "M18 6 6 18M6 6l12 12" }
        }
    }
}
