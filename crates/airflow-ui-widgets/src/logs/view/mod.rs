//! Dioxus components for the task-instance log view.

mod ansi;
mod content;
mod filters;
mod header;

use std::collections::BTreeSet;

use dioxus::prelude::*;

use airflow_ui_kit::{ApiError, Button, ButtonVariant, Dialog, DialogSize, TaskState};

pub use ansi::{AnsiLine, HighlightedText, StructuredRow, TaskIdentityRow};
pub use content::{
    DEFAULT_VIEWPORT_HEIGHT, OVERSCAN, ROW_HEIGHT, SCROLL_BOTTOM_THRESHOLD, TaskLogContent,
    TaskLogContentProps,
};
pub use filters::{
    FilterMenu, IconButton, LogSearchInput, MenuOption, SettingsMenu, level_options,
    level_selection,
};
pub use header::{
    ExternalLog, ExternalLogLink, LogSearchState, LogTry, LogTrySelect, TaskLogHeader,
    TaskLogHeaderProps,
};

use crate::logs::model::{
    LogDisplayOptions, LogFilters, LogGroupKind, LogParseOptions, LogRecord, LogsLabels,
    groups_to_expand, parse_logs, search_matches, visible_logs,
};

/// Props of [`LogsView`].
#[derive(Props, Clone, PartialEq)]
pub struct LogsViewProps {
    /// The `content` items from `GET /taskInstances/{id}/logs/{try}`.
    pub records: Vec<LogRecord>,
    /// Initial level/source filters (the page syncs them to the URL).
    #[props(default)]
    pub filters: LogFilters,
    /// Initial display toggles (from `log_wrap`, `log_show_*` storage).
    #[props(default)]
    pub display: LogDisplayOptions,
    /// IANA timezone selected by the shell.
    #[props(default = "UTC".to_string())]
    pub timezone: String,
    /// Keep only the last N content items (`limit`).
    #[props(default)]
    pub limit: Option<usize>,
    /// Labels.
    #[props(default)]
    pub labels: LogsLabels,
    /// Attempts, ascending.
    #[props(default)]
    pub tries: Vec<LogTry>,
    /// Selected attempt.
    #[props(default)]
    pub selected_try: Option<u32>,
    /// Whether the exact-attempt (historical) view is active.
    #[props(default)]
    pub historical: bool,
    /// Selected attempt has not started, so show the info alert.
    #[props(default)]
    pub pending_try: bool,
    /// The selected task instance state.
    #[props(default)]
    pub task_state: Option<TaskState>,
    /// External-log link, when the deployment config enables it.
    #[props(default)]
    pub external_log: Option<ExternalLog>,
    /// Task id used as the fullscreen heading.
    #[props(default)]
    pub task_id: String,
    /// Download filename identity; when absent the file is `logs_<try>.txt`.
    #[props(default)]
    pub download_identity: Option<crate::logs::model::LogDownloadIdentity>,
    /// Page URL the gutter links point at (`…/logs?try_number=1`).
    #[props(default)]
    pub line_link: Option<String>,
    /// `#line` from the URL.
    #[props(default)]
    pub hash_line: Option<usize>,
    /// A fetch is in flight.
    #[props(default)]
    pub loading: bool,
    /// Task-instance fetch error.
    #[props(default)]
    pub error: Option<ApiError>,
    /// Log fetch error.
    #[props(default)]
    pub log_error: Option<ApiError>,
    /// The log is incomplete and should be polled.
    #[props(default)]
    pub incomplete: bool,
    /// Polling interval in milliseconds (`auto_refresh_interval`).
    #[props(default = 5000)]
    pub poll_interval_ms: u64,
    /// Called on every poll tick while `incomplete` is true.
    #[props(default)]
    pub on_poll: Option<EventHandler<()>>,
    /// Attempt selection.
    #[props(default)]
    pub on_select_try: Option<EventHandler<u32>>,
    /// Filter changes, for URL sync.
    #[props(default)]
    pub on_filters_change: Option<EventHandler<LogFilters>>,
    /// Initial search query (`log_search` from the URL); the page persists edits.
    #[props(default)]
    pub search_query: String,
    /// Search changes, for URL sync.
    #[props(default)]
    pub on_search_change: Option<EventHandler<String>>,
    /// Search input blur/hotkey flush, for URL sync before leaving the tab.
    #[props(default)]
    pub on_search_blur: Option<EventHandler<String>>,
}

/// The task-instance log view.
///
/// Source: `pages/TaskInstance/Logs/Logs.tsx`. The page owns fetching, URL
/// params (try number, `log_level`, `source`), the timezone context and the
/// external-log URL; this component owns parsing, filters, search, folding,
/// fullscreen and the toolbar. `on_poll` is called every `poll_interval_ms`
/// while `incomplete` is true; compute it with
/// [`crate::logs::model::should_poll`] and [`crate::logs::model::is_pending_try`].
#[component]
pub fn LogsView(props: LogsViewProps) -> Element {
    let filters = use_signal(|| props.filters.clone());
    let display = use_signal(|| props.display.clone());
    let search = use_signal(|| props.search_query.clone());
    let active = use_signal(|| 0usize);
    let expanded = use_signal(|| false);
    let mut expanded_groups = use_signal(BTreeSet::new);
    let mut fullscreen = use_signal(|| false);

    use_incomplete_log_poll(props.incomplete, props.poll_interval_ms, props.on_poll);

    let selected_try = props
        .selected_try
        .or_else(|| props.tries.last().map(|attempt| attempt.try_number));
    let parse_options = LogParseOptions {
        filters: filters(),
        display: display(),
        timezone: props.timezone.clone(),
        limit: props.limit,
        labels: props.labels.clone(),
    };
    let parsed = parse_logs(&props.records, &parse_options);
    let matches = search_matches(&parsed.entries, &search());
    let active_index = if matches.is_empty() {
        0
    } else {
        active().min(matches.len() - 1)
    };
    let current_original = matches.get(active_index).copied();
    let visible = visible_logs(&parsed.entries, &expanded_groups());
    let visible_matches: BTreeSet<usize> = matches
        .iter()
        .filter_map(|index| visible.original_to_visible.get(index).copied())
        .collect();
    let current_visible =
        current_original.and_then(|index| visible.original_to_visible.get(&index).copied());
    let hash_visible = props
        .hash_line
        .and_then(|line| visible.line_number_to_visible.get(&line).copied());

    let all_groups: BTreeSet<usize> = parsed
        .entries
        .iter()
        .filter_map(|entry| match entry.group {
            Some(group) if group.kind == LogGroupKind::Header => Some(group.id),
            _ => None,
        })
        .collect();

    let entries_for_expand = parsed.entries.clone();
    use_effect(use_reactive!(|current_original| {
        if let Some(index) = current_original {
            let pending = groups_to_expand(&entries_for_expand, index, &expanded_groups.peek());
            if !pending.is_empty() {
                expanded_groups.write().extend(pending);
            }
        }
    }));

    let labels = props.labels.clone();
    let downloads = props.records.clone();
    let download_options = parse_options.clone();
    let download_name = props
        .download_identity
        .clone()
        .map(|mut identity| {
            if let Some(try_number) = selected_try {
                identity.try_number = try_number;
            }
            identity.filename()
        })
        .unwrap_or_else(|| format!("logs_{}.txt", selected_try.unwrap_or(1)));
    let copy_records = downloads.clone();
    let copy_options = download_options.clone();

    let on_filters_change = {
        let mut filters = filters;
        let mut active = active;
        let callback = props.on_filters_change;
        EventHandler::new(move |next: LogFilters| {
            filters.set(next.clone());
            active.set(0);
            if let Some(callback) = callback {
                callback.call(next);
            }
        })
    };
    let on_search_change = {
        let mut search = search;
        let mut active = active;
        let callback = props.on_search_change;
        EventHandler::new(move |query: String| {
            search.set(query.clone());
            active.set(0);
            if let Some(callback) = callback {
                callback.call(query);
            }
        })
    };
    let search_total = matches.len();
    let on_search_next = EventHandler::new({
        let mut active = active;
        move |_| {
            if search_total > 0 {
                active.set((active() + 1) % search_total);
            }
        }
    });
    let on_search_previous = EventHandler::new({
        let mut active = active;
        move |_| {
            if search_total > 0 {
                active.set((active() + search_total - 1) % search_total);
            }
        }
    });
    let on_copy = EventHandler::new(move |_| {
        let text = crate::logs::model::download_text(&copy_records, &copy_options);
        copy_to_clipboard(&text);
    });
    let on_download = EventHandler::new(move |_| {
        let text = crate::logs::model::download_text(&downloads, &download_options);
        save_text_file(&text, &download_name);
    });
    let toggle_wrap = EventHandler::new({
        let mut display = display;
        move |_| {
            let mut next = display();
            next.wrap = !next.wrap;
            display.set(next);
        }
    });
    let toggle_timestamp = EventHandler::new({
        let mut display = display;
        move |_| {
            let mut next = display();
            next.show_timestamp = !next.show_timestamp;
            display.set(next);
        }
    });
    let toggle_level = EventHandler::new({
        let mut display = display;
        move |_| {
            let mut next = display();
            next.show_level = !next.show_level;
            display.set(next);
        }
    });
    let toggle_source = EventHandler::new({
        let mut display = display;
        move |_| {
            let mut next = display();
            next.show_source = !next.show_source;
            display.set(next);
        }
    });
    let toggle_expanded = EventHandler::new({
        let mut expanded = expanded;
        let mut expanded_groups = expanded_groups;
        let all_groups = all_groups.clone();
        move |_| {
            let next = !expanded();
            expanded.set(next);
            expanded_groups.set(if next {
                all_groups.clone()
            } else {
                BTreeSet::new()
            });
        }
    });
    let on_toggle_group = EventHandler::new(move |group_id: usize| {
        let mut groups = expanded_groups.write();
        if !groups.remove(&group_id) {
            groups.insert(group_id);
        }
    });
    let on_toggle_fullscreen = EventHandler::new({
        let mut fullscreen = fullscreen;
        move |_| fullscreen.set(!fullscreen())
    });

    let search_state = LogSearchState {
        query: search(),
        current: active_index,
        total: search_total,
    };
    let error = props.error.clone().or_else(|| props.log_error.clone());

    if props.pending_try {
        return pending_try_view(&props, selected_try, &labels);
    }

    let header = |is_fullscreen: bool, labels: LogsLabels| -> Element {
        rsx! {
            TaskLogHeader {
                labels,
                filters: filters(),
                sources: parsed.sources.clone(),
                display: display(),
                search: search_state.clone(),
                expanded: expanded(),
                fullscreen: is_fullscreen,
                tries: props.tries.clone(),
                selected_try,
                on_select_try: props.on_select_try,
                on_filters_change,
                on_search_change,
                on_search_blur: props.on_search_blur,
                on_search_next,
                on_search_previous,
                on_toggle_wrap: toggle_wrap,
                on_toggle_timestamp: toggle_timestamp,
                on_toggle_level: toggle_level,
                on_toggle_expanded: toggle_expanded,
                on_toggle_source: toggle_source,
                on_toggle_fullscreen,
                on_copy,
                on_download,
            }
        }
    };
    let content = |labels: LogsLabels| -> Element {
        rsx! {
            TaskLogContent {
                labels,
                entries: parsed.entries.clone(),
                visible: visible.clone(),
                display: display(),
                search_query: if search().is_empty() { None } else { Some(search()) },
                visible_matches: visible_matches.clone(),
                current_match: current_visible,
                hash_visible,
                timezone: props.timezone.clone(),
                line_link: props.line_link.clone(),
                loading: props.loading,
                error: error.clone(),
                expanded_groups: expanded_groups(),
                on_toggle_group,
            }
        }
    };

    rsx! {
        div { class: "airflow-logs",
            {header(false, labels.clone())}
            if let Some(external) = props.external_log.clone() {
                if let Some(try_number) = selected_try {
                    div { class: "airflow-logs__external-row",
                        ExternalLogLink {
                            external: ExternalLog {
                                try_number,
                                ..external
                            },
                            labels: labels.clone(),
                        }
                    }
                } else {
                    p { class: "airflow-logs__no-try", "{labels.no_try_number}" }
                }
            }
            {content(labels.clone())}
            Dialog {
                open: fullscreen(),
                on_open_change: move |open: bool| fullscreen.set(open),
                title: Some(props.task_id.clone()),
                size: DialogSize::Xl,
                "data-logs-fullscreen": "true",
                div { class: "airflow-logs__fullscreen-header",
                    {header(true, labels.clone())}
                }
                {content(labels.clone())}
            }
        }
    }
}

fn pending_try_view(
    props: &LogsViewProps,
    selected_try: Option<u32>,
    labels: &LogsLabels,
) -> Element {
    let latest = props
        .tries
        .last()
        .map(|attempt| attempt.try_number)
        .or(selected_try);
    let is_retry = props.task_state == Some(TaskState::UpForRetry);
    let title = if is_retry {
        match selected_try {
            Some(try_number) => labels.waiting_to_retry(try_number),
            None => labels.try_not_started.clone(),
        }
    } else {
        labels.try_not_started.clone()
    };
    let on_select = props.on_select_try;
    rsx! {
        div { class: "airflow-logs airflow-logs--pending",
            if props.tries.len() > 1 {
                LogTrySelect {
                    labels: labels.clone(),
                    tries: props.tries.clone(),
                    selected_try,
                    on_select_try: props.on_select_try,
                }
            }
            div { class: "airflow-logs__alert", role: "status",
                div { class: "airflow-logs__alert-icon", "i" }
                div { class: "airflow-logs__alert-content",
                    div { class: "airflow-logs__alert-title", "{title}" }
                    if is_retry {
                        p { "{labels.try_not_started}" }
                    }
                    if let Some(latest) = latest.filter(|latest| *latest > 1) {
                        div { class: "airflow-logs__alert-action",
                            Button {
                                variant: ButtonVariant::Outline,
                                onclick: move |_| {
                                    if let Some(handler) = on_select {
                                        handler.call(latest - 1);
                                    }
                                },
                                if is_retry {
                                    "{labels.view_failed_try(latest - 1)}"
                                } else {
                                    "{labels.view_previous_try(latest - 1)}"
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Polls an incomplete log while `enabled` is true.
///
/// Reproduces the `refetchInterval` in `useLogs.tsx`: only the live try keeps
/// refreshing. The HTML page owns the actual fetch; this hook just calls
/// `on_poll` on the interval. It does nothing during SSR or on native.
pub fn use_incomplete_log_poll(enabled: bool, interval_ms: u64, on_poll: Option<EventHandler<()>>) {
    let mut enabled_signal = use_signal(|| enabled);
    use_effect(use_reactive!(|enabled| enabled_signal.set(enabled)));
    use_future(move || async move {
        #[cfg(target_arch = "wasm32")]
        {
            let interval = interval_ms.max(250) as u32;
            loop {
                gloo_timers::future::TimeoutFuture::new(interval).await;
                if enabled_signal()
                    && let Some(handler) = on_poll
                {
                    handler.call(());
                }
            }
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let _ = (interval_ms, on_poll);
        }
    });
}

fn copy_to_clipboard(value: &str) {
    #[cfg(target_arch = "wasm32")]
    {
        let value = serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string());
        let _ = dioxus::document::eval(&format!(
            "if (navigator.clipboard) {{ navigator.clipboard.writeText({value}); }}"
        ));
    }
    #[cfg(not(target_arch = "wasm32"))]
    let _ = value;
}

fn save_text_file(value: &str, filename: &str) {
    #[cfg(target_arch = "wasm32")]
    {
        let value = serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string());
        let filename =
            serde_json::to_string(filename).unwrap_or_else(|_| "\"logs.txt\"".to_string());
        let _ = dioxus::document::eval(&format!(
            "const blob = new Blob([{value}], {{type: 'text/plain'}});\
             const link = document.createElement('a');\
             link.href = URL.createObjectURL(blob);\
             link.download = {filename};\
             document.body.appendChild(link);\
             link.click();\
             link.remove();"
        ));
    }
    #[cfg(not(target_arch = "wasm32"))]
    let _ = (value, filename);
}
