//! RT-12: the run Callbacks tab.
//!
//! Ports `pages/Run/Callbacks.tsx` and `CallbackLogs.tsx` (Apache Airflow 3.4.0): one row per
//! deadline callback with the callback path, type, state, alert name, deadline time and how late
//! the run finished, plus the expandable log of each callback.
//!
//! Stand-ins: the log reader returns the callback's file as plain lines instead of the structured
//! log viewer (the fixture stack has no callback log files, so the row shows "No logs found.");
//! pagination/sorting live in component state instead of the URL (FND-19).

use airflow_ui_api::dto::browse::DeadlineCollection;
use airflow_ui_api::TableState;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, StateBadge, TaskState, Time,
    TruncatedText, render_duration,
};
use dioxus::prelude::*;

use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::DEADLINE_LIST;
use crate::data::server_fns::run as run_api;
use crate::shell::{table_labels, use_shell};

/// The callbacks table.
#[component]
pub(crate) fn CallbacksTab(
    dag_id: String,
    run_id: String,
    #[props(default)] run_end_date: Option<String>,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let timezone = shell.timezone();
    let mut table = use_signal(|| TableState {
        page_index: 0,
        page_size,
        cursor: None,
        sorting: Vec::new(),
    });
    let order_by = table()
        .sorting
        .first()
        .map(|sort| format!("{}{}", if sort.desc { "-" } else { "" }, sort.id))
        .unwrap_or_default();
    let mut query = form_urlencoded::Serializer::new(String::new());
    query
        .append_pair("dag_id", &dag_id)
        .append_pair("dag_run_id", &run_id)
        .append_pair("limit", &table().page_size.to_string())
        .append_pair(
            "offset",
            &table()
                .page_index
                .saturating_mul(table().page_size)
                .to_string(),
        );
    if !order_by.is_empty() {
        query.append_pair("order_by", &order_by);
    }
    let query = query.finish();
    let callbacks = use_query(
        CacheKey::new(DEADLINE_LIST)
            .param("dag_id", &dag_id)
            .param("dag_run_id", &run_id)
            .param("query", &query),
        {
            let query = query.clone();
            move || {
                let query = query.clone();
                async move {
                    crate::data::server_fns::deadlines(Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let is_loading = callbacks.is_loading();
    let data = callbacks
        .data
        .clone()
        .filter(|_| !is_loading)
        .unwrap_or(DeadlineCollection {
            deadlines: Vec::new(),
            total_entries: 0,
        });
    let total = data.total_entries.max(0) as usize;
    let rows: Vec<DataTableRow> = data
        .deadlines
        .iter()
        .map(|deadline| {
            let label = deadline
                .callback_path
                .clone()
                .unwrap_or_else(|| deadline.callback_id.clone());
            let state = deadline.callback_state.as_deref();
            let state_label = state
                .map(|state| shell.t("common", &format!("states.{state}")))
                .unwrap_or_else(|| shell.t("common", "states.no_status"));
            let missed_by = missed_by(deadline.missed, run_end_date.as_deref(), &deadline.deadline_time, &shell.language());
            let row_id = deadline.callback_id.clone();
            let log_id = deadline.callback_id.clone();
            let log_dag = dag_id.clone();
            let log_run = run_id.clone();
            DataTableRow::new(
                row_id,
                vec![
                    rsx! { TruncatedText { text: label } },
                    rsx! { "{callback_type(&shell, &deadline.callback_type)}" },
                    rsx! {
                        StateBadge {
                            state: state.and_then(TaskState::from_api),
                            "{state_label}"
                        }
                    },
                    rsx! { "{deadline.alert_name.clone().unwrap_or_default()}" },
                    rsx! { Time { datetime: Some(deadline.deadline_time.clone()), timezone: timezone.clone() } },
                    rsx! { "{missed_by}" },
                ],
            )
            .with_sub_row(rsx! {
                CallbackLogs { dag_id: log_dag, run_id: log_run, callback_id: log_id }
            })
        })
        .collect();
    let error = callbacks.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model_name = shell.t_args(
        "dag",
        "callbacks.callback",
        &TranslateArgs::new().count(0.0),
    );
    let model_no_count = shell.t("dag", "callbacks.callback_other");
    let shell_for_count = shell;
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell_for_count.t_args(
                "dag",
                "callbacks.callback",
                &TranslateArgs::new().count(count as f64),
            )
        })
    };
    let logs_label = shell.t("dag", "tabs.logs");

    rsx! {
        DataTable {
            columns: columns(shell),
            rows,
            model_name,
            model_name_for_count: Some(model_for_count),
            model_name_no_count: Some(model_no_count),
            state: Some(table()),
            on_state_change: move |next| table.set(next),
            total: Some(total),
            is_loading,
            error_message: error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } }),
            expandable: true,
            expander_header: Some(logs_label),
            expander_test_id: Some("table-cell-logs".to_string()),
            labels: table_labels(&shell),
        }
    }
}

fn columns(shell: crate::shell::ShellContext) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text("callback_path", shell.t("dag", "callbacks.columns.callback"))
            .not_sortable(),
        DataTableColumn::text("callback_type", shell.t("dag", "callbacks.columns.type")),
        DataTableColumn::text("callback_state", shell.t("common", "state")),
        DataTableColumn::text("alert_name", shell.t("dag", "callbacks.columns.alertName"))
            .not_sortable(),
        DataTableColumn::text(
            "deadline_time",
            shell.t("dag", "callbacks.columns.deadlineTime"),
        ),
        DataTableColumn::text("missed_by", shell.t("dag", "callbacks.columns.missedBy"))
            .not_sortable(),
    ]
}

/// `translate("callbacks.types." + type, {defaultValue: type})`.
fn callback_type(shell: &crate::shell::ShellContext, callback_type: &str) -> String {
    let key = format!("callbacks.types.{callback_type}");
    let translated = shell.t("dag", &key);
    if translated == key {
        callback_type.to_string()
    } else {
        translated
    }
}

/// `dayjs(runEndDate).diff(deadlineTime)` in seconds, only when the deadline was missed.
fn missed_by(missed: bool, run_end_date: Option<&str>, deadline_time: &str, language: &str) -> String {
    if !missed {
        return "-".to_string();
    }
    let Some(end) = run_end_date.and_then(airflow_ui_kit::parse_datetime) else {
        return "Still running".to_string();
    };
    let Some(deadline) = airflow_ui_kit::parse_datetime(deadline_time) else {
        return "-".to_string();
    };
    let seconds = (end - deadline).num_milliseconds() as f64 / 1_000.0;
    if seconds < 0.0 {
        "-".to_string()
    } else {
        render_duration(Some(seconds), language).unwrap_or_else(|| "-".to_string())
    }
}

/// The expanded callback log; the query runs only while the row is open.
#[component]
fn CallbackLogs(dag_id: String, run_id: String, callback_id: String) -> Element {
    let logs = use_query(
        run_api::callback_logs_key(&dag_id, &run_id, &callback_id),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let callback_id = callback_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let callback_id = callback_id.clone();
                async move {
                    run_api::callback_logs(dag_id, run_id, callback_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let content = logs
        .data
        .as_ref()
        .map(|logs| logs.content.join("\n"))
        .unwrap_or_default();
    rsx! {
        div { class: "run-callback-logs",
            if logs.is_loading() {
                div { class: "airflow-skeleton", "data-testid": "skeleton" }
            } else if let Some(error) = logs.error.clone() {
                airflow_ui_kit::ErrorAlert {
                    error: ApiError {
                        status: error.status.unwrap_or(0),
                        message: error.message,
                        detail: None,
                    }
                }
            } else {
                pre { class: "run-callback-logs__content", "{content}" }
            }
        }
    }
}
