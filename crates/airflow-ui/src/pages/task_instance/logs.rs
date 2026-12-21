//! RT-14: the task-instance Logs tab.
//!
//! Ports `pages/TaskInstance/Logs/Logs.tsx` (Apache Airflow 3.4.0): the try selector, the level
//! and source filters, search, wrap/timestamp/level/source/expand toggles, fullscreen, copy and
//! download, over the FND-13 viewer (`airflow-ui-widgets::logs`). The page owns the reads and the
//! URL state; the widget owns parsing, filters, search, folding, fullscreen and the toolbar.
//!
//! Sources of the reads: `getLog` (via `data::server_fns::task_instance::task_instance_logs`) and
//! `getMappedTaskInstanceTries` for the attempt selector.
//!
//! Named stand-ins:
//! - the display toggles start from the `default_wrap` config and the reference defaults, but are
//!   not persisted in `localStorage` yet (FND-19 owns the write side);
//! - `external_log_name`/`show_external_log_redirect` are not exposed by `UiConfig`, so the
//!   external-log link is not rendered.

use std::str::FromStr;

use dioxus::prelude::*;

use airflow_ui_api::dto::runs::TaskInstanceResponse;
use airflow_ui_api::QueryKey;
use airflow_ui_kit::{ApiError, TaskState};
use airflow_ui_widgets::logs::{
    LOGS_CSS, LogDisplayOptions, LogDownloadIdentity, LogFilters, LogLevel, LogsLabels, LogsView,
    LogTry, is_pending_state, is_pending_try, parse_content,
};

use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::refresh::RefetchInterval;
use crate::data::server_fns::task_instance as server;
use crate::detail::query::{current_query, replace_url};
use crate::shell::use_shell;

/// The task-instance Logs tab. The shell already fetched `task_instance`.
#[component]
pub(crate) fn TaskInstanceLogsTab(
    dag_id: String,
    run_id: String,
    task_id: String,
    path: String,
    task_instance: TaskInstanceResponse,
    #[props(default)] historical: bool,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let timezone = shell.timezone();

    let map_index = i64::from(task_instance.map_index);
    let region = super::instance_region(&task_instance);
    let default_try = u32::try_from(task_instance.try_number).unwrap_or(0);
    let params = current_query();
    let initial_search = params.get(QueryKey::LogSearch).unwrap_or_default().to_string();
    let requested_try = params
        .get(QueryKey::TryNumber)
        .and_then(|value| u32::from_str(value).ok());
    let mut selected_try = use_signal(|| requested_try.unwrap_or(default_try));
    let try_number = selected_try();
    let pending_try = is_pending_try(
        historical,
        Some(try_number),
        Some(default_try),
        task_instance.state.as_deref(),
    );
    let state = task_instance.state.as_deref();
    let pending_state = is_pending_state(state);
    let inspect_history = super::is_exact_try_view(&params);

    let filters = LogFilters {
        levels: params
            .get_all(QueryKey::LogLevel)
            .into_iter()
            .filter_map(LogLevel::from_api)
            .collect(),
        sources: params
            .get_all(QueryKey::LogSource)
            .into_iter()
            .map(str::to_string)
            .collect(),
    };
    let display = LogDisplayOptions {
        show_timestamp: true,
        show_level: true,
        show_source: false,
        wrap: config
            .data
            .as_ref()
            .is_some_and(|config| config.default_wrap),
    };

    let logs_query = use_query(
        server::logs_key(&dag_id, &run_id, &task_id, try_number, map_index, &region),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance_logs(dag_id, run_id, task_id, try_number as i32, map_index, region)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: !pending_try,
            refetch_interval: (!historical)
                .then(|| {
                    config
                        .data
                        .as_ref()
                        .and_then(|config| config.auto_refresh().only_while_pending(pending_state))
                        .map(RefetchInterval::Fixed)
                })
                .flatten(),
            ..QueryOptions::default()
        },
    )?;

    let tries_query = use_query(
        server::tries_key(&dag_id, &run_id, &task_id, map_index, &region),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance_tries(dag_id, run_id, task_id, map_index, region)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: inspect_history || default_try > 1,
            ..QueryOptions::default()
        },
    )?;

    let mut tries: Vec<LogTry> = tries_query
        .data
        .as_ref()
        .map(|collection| {
            collection
                .task_instances
                .iter()
                .filter(|attempt| attempt.try_number > 0)
                .filter_map(|attempt| {
                    Some(LogTry {
                        try_number: u32::try_from(attempt.try_number).ok()?,
                        state: attempt.state.as_deref().and_then(TaskState::from_api),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    if default_try > 0 && !tries.iter().any(|attempt| attempt.try_number == default_try) {
        tries.push(LogTry {
            try_number: default_try,
            state: state.and_then(TaskState::from_api),
        });
        tries.sort_by_key(|attempt| attempt.try_number);
    }

    let records = logs_query
        .data
        .as_deref()
        .map(parse_content)
        .unwrap_or_default();
    let labels = logs_labels(&shell);
    let error = logs_query.error.as_ref().map(log_error);
    let mut line_link = format!("{path}?try_number={try_number}");
    if !region.is_empty() {
        line_link = format!("{line_link}&{region}");
    }
    let download_identity = LogDownloadIdentity {
        dag_id: dag_id.clone(),
        dag_run_id: run_id.clone(),
        task_id: task_id.clone(),
        map_index,
        try_number,
    };

    let on_select_try = EventHandler::new({
        let path = path.clone();
        move |next: u32| {
            selected_try.set(next);
            let mut params = current_query();
            if !historical && next == default_try {
                params.remove(QueryKey::TryNumber);
            } else {
                params.set(QueryKey::TryNumber, next.to_string());
            }
            replace_url(&path, &params);
        }
    });
    let mut pending_search = use_signal(|| initial_search.clone());
    let mut search_generation = use_signal(|| 0u64);
    let write_search = use_callback({
        let path = path.clone();
        move |query: String| {
            let mut params = current_query();
            if query.is_empty() {
                params.remove(QueryKey::LogSearch);
            } else {
                params.set(QueryKey::LogSearch, query);
            }
            replace_url(&path, &params);
        }
    });
    let on_search_change = EventHandler::new({
        move |query: String| {
            pending_search.set(query.clone());
            let next_generation = *search_generation.peek() + 1;
            search_generation.set(next_generation);
            spawn(async move {
                search_debounce().await;
                if *search_generation.peek() != next_generation {
                    return;
                }
                write_search.call(pending_search.peek().clone());
            });
        }
    });
    let on_search_blur = EventHandler::new({
        move |_query: String| {
            let next_generation = *search_generation.peek() + 1;
            search_generation.set(next_generation);
            let latest = pending_search.peek().clone();
            write_search.call(latest);
        }
    });
    let on_filters_change = EventHandler::new({
        let path = path.clone();
        move |next: LogFilters| {
            let mut params = current_query();
            params.remove(QueryKey::LogLevel);
            params.remove(QueryKey::LogSource);
            for level in &next.levels {
                params.append(QueryKey::LogLevel, level.as_str());
            }
            for source in &next.sources {
                params.append(QueryKey::LogSource, source.as_str());
            }
            replace_url(&path, &params);
        }
    });

    rsx! {
        style { dangerous_inner_html: LOGS_CSS }
        LogsView {
            records,
            filters,
            display,
            timezone,
            labels,
            tries,
            selected_try: Some(try_number),
            historical,
            pending_try,
            task_state: state.and_then(TaskState::from_api),
            task_id: task_id.clone(),
            download_identity,
            line_link: Some(line_link),
            loading: logs_query.is_loading(),
            log_error: error,
            incomplete: !historical && pending_state && !pending_try,
            search_query: initial_search,
            on_select_try,
            on_filters_change,
            on_search_change: Some(on_search_change),
            on_search_blur: Some(on_search_blur),
        }
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn search_debounce() {
    gloo_timers::future::TimeoutFuture::new(200).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn search_debounce() {}

fn log_error(error: &QueryError) -> ApiError {
    ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    }
}

fn logs_labels(shell: &crate::shell::ShellContext) -> LogsLabels {
    let t = |namespace: &str, key: &str| shell.t(namespace, key);
    LogsLabels {
        all_levels: t("dag", "logs.allLevels"),
        all_sources: t("dag", "logs.allSources"),
        search_placeholder: t("dag", "logs.search.placeholder"),
        // The widget interpolates the raw placeholders; the locale entry carries i18n plural args.
        search_match_count: t("dag", "logs.search.matchCount").replace(", number", ""),
        search_no_matches: t("dag", "logs.search.noMatches"),
        settings: t("dag", "logs.settings"),
        wrap: t("common", "wrap.wrap"),
        unwrap: t("common", "wrap.unwrap"),
        show_timestamps: t("common", "timestamp.show"),
        hide_timestamps: t("common", "timestamp.hide"),
        show_log_levels: t("common", "logLevel.show"),
        hide_log_levels: t("common", "logLevel.hide"),
        expand: t("common", "expand.expand"),
        collapse: t("common", "expand.collapse"),
        show_source: t("common", "source.show"),
        hide_source: t("common", "source.hide"),
        fullscreen: t("common", "fullscreen.tooltip"),
        download: t("common", "download.tooltip"),
        view_in_external: t("dag", "logs.viewInExternal"),
        task_tries: t("components", "taskTries"),
        task_try: t("components", "taskTryPlaceholder"),
        no_try_number: t("dag", "logs.noTryNumber"),
        try_not_started: t("dag", "logs.tryNotStarted"),
        waiting_to_retry: t("dag", "logs.waitingToRetry"),
        view_failed_try: t("dag", "logs.viewFailedTry"),
        view_previous_try: t("dag", "logs.viewPreviousTry"),
        file: t("components", "logs.file"),
        location: t("components", "logs.location"),
        ..LogsLabels::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::QueryParams;

    #[test]
    fn url_filters_keep_their_order() {
        let mut params = QueryParams::parse("log_level=error&source=root&log_level=info");
        params.remove(QueryKey::LogLevel);
        for level in [LogLevel::Info, LogLevel::Error] {
            params.append(QueryKey::LogLevel, level.as_str());
        }
        assert_eq!(
            params.to_query_string(),
            "source=root&log_level=info&log_level=error"
        );
    }
}
