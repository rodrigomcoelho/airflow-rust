//! The log toolbar: try selector, level/source filters, search, settings, fullscreen, copy/download.

use dioxus::prelude::*;

use airflow_ui_kit::{Button, ButtonVariant, StateBadge, TaskState};

use crate::logs::icons;
use crate::logs::model::{LogDisplayOptions, LogFilters, LogsLabels};

use super::filters::{
    FilterMenu, IconButton, LogSearchInput, MenuOption, SettingsMenu, apply_levels, apply_sources,
    level_options, level_selection,
};

/// One attempt shown by the try selector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogTry {
    /// `try_number`.
    pub try_number: u32,
    /// The attempt's task state.
    pub state: Option<TaskState>,
}

/// The external-log link target, resolved by the page from `getExternalLogUrl`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalLog {
    /// `external_log_name` from the deployment config.
    pub name: String,
    /// The signed external URL.
    pub url: String,
    /// The selected attempt.
    pub try_number: u32,
}

/// The search state the toolbar displays.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogSearchState {
    /// The query.
    pub query: String,
    /// Zero-based active match.
    pub current: usize,
    /// Total matches.
    pub total: usize,
}

/// Props of [`TaskLogHeader`].
#[derive(Props, Clone, PartialEq)]
pub struct TaskLogHeaderProps {
    /// Labels.
    pub labels: LogsLabels,
    /// Level/source filters.
    pub filters: LogFilters,
    /// Sources discovered in the log.
    pub sources: Vec<String>,
    /// Display toggles.
    pub display: LogDisplayOptions,
    /// Search query and counters.
    pub search: LogSearchState,
    /// Whether every group is expanded.
    pub expanded: bool,
    /// Fullscreen mode (hides the fullscreen button and raises popovers).
    #[props(default)]
    pub fullscreen: bool,
    /// Attempts, ascending.
    pub tries: Vec<LogTry>,
    /// Selected attempt.
    #[props(default)]
    pub selected_try: Option<u32>,
    /// Select an attempt.
    #[props(default)]
    pub on_select_try: Option<EventHandler<u32>>,
    /// Filter change.
    pub on_filters_change: EventHandler<LogFilters>,
    /// Search change.
    pub on_search_change: EventHandler<String>,
    /// Search input blurred; flush the URL without waiting for the debounce.
    #[props(default)]
    pub on_search_blur: Option<EventHandler<String>>,
    /// Next match.
    pub on_search_next: EventHandler<()>,
    /// Previous match.
    pub on_search_previous: EventHandler<()>,
    /// Wrap toggle.
    pub on_toggle_wrap: EventHandler<()>,
    /// Timestamp toggle.
    pub on_toggle_timestamp: EventHandler<()>,
    /// Level toggle.
    pub on_toggle_level: EventHandler<()>,
    /// Expand/collapse all.
    pub on_toggle_expanded: EventHandler<()>,
    /// Source toggle.
    pub on_toggle_source: EventHandler<()>,
    /// Fullscreen toggle.
    pub on_toggle_fullscreen: EventHandler<()>,
    /// Copy the whole log.
    pub on_copy: EventHandler<()>,
    /// Download the whole log.
    pub on_download: EventHandler<()>,
}

/// The log toolbar.
///
/// Source: `pages/TaskInstance/Logs/TaskLogHeader.tsx`.
#[component]
pub fn TaskLogHeader(props: TaskLogHeaderProps) -> Element {
    let labels = props.labels.clone();
    let filters = props.filters.clone();
    let level_filter = filters.clone();
    let source_filter = filters.clone();
    let sources = props.sources.clone();
    let display = props.display.clone();
    let search = props.search.clone();
    let tries = props.tries.clone();
    let selected_try = props.selected_try;
    let on_try = props.on_select_try;
    let on_filters_change = props.on_filters_change;
    let source_options: Vec<MenuOption> = sources
        .iter()
        .map(|source| MenuOption {
            value: source.clone(),
            label: source.clone(),
            palette: None,
        })
        .collect();
    let cleared_sources = filters.sources.clone();
    rsx! {
        div { class: "airflow-logs__header",
            if tries.len() > 1 {
                LogTrySelect {
                    labels: labels.clone(),
                    tries,
                    selected_try,
                    on_select_try: move |try_number| {
                        if let Some(handler) = on_try {
                            handler.call(try_number);
                        }
                    },
                }
            }
            div { class: "airflow-logs__toolbar",
                FilterMenu {
                    label: labels.all_levels.clone(),
                    all_label: labels.all_levels.clone(),
                    options: level_options(),
                    selected: level_selection(&level_filter),
                    on_change: move |selected| on_filters_change.call(apply_levels(&level_filter, selected)),
                    fullscreen: props.fullscreen,
                }
                if !source_options.is_empty() {
                    FilterMenu {
                        label: labels.all_sources.clone(),
                        all_label: labels.all_sources.clone(),
                        options: source_options,
                        selected: cleared_sources,
                        on_change: move |selected| on_filters_change.call(apply_sources(&source_filter, selected)),
                        fullscreen: props.fullscreen,
                        placeholder: true,
                    }
                }
                LogSearchInput {
                    labels: labels.clone(),
                    query: search.query.clone(),
                    current_match: search.current,
                    total_matches: search.total,
                    on_change: move |query| props.on_search_change.call(query),
                    on_blur: props.on_search_blur,
                    on_next: move |_| props.on_search_next.call(()),
                    on_previous: move |_| props.on_search_previous.call(()),
                }
                div { class: "airflow-logs__actions",
                    SettingsMenu {
                        labels: labels.clone(),
                        display: display.clone(),
                        expanded: props.expanded,
                        on_toggle_wrap: move |_| props.on_toggle_wrap.call(()),
                        on_toggle_timestamp: move |_| props.on_toggle_timestamp.call(()),
                        on_toggle_level: move |_| props.on_toggle_level.call(()),
                        on_toggle_expanded: move |_| props.on_toggle_expanded.call(()),
                        on_toggle_source: move |_| props.on_toggle_source.call(()),
                        fullscreen: props.fullscreen,
                    }
                    if !props.fullscreen {
                        IconButton {
                            label: labels.fullscreen.clone(),
                            onclick: move |_| props.on_toggle_fullscreen.call(()),
                            {icons::expand(16)}
                        }
                    }
                    IconButton {
                        label: labels.copy.clone(),
                        class: "airflow-logs__copy",
                        onclick: move |_| props.on_copy.call(()),
                        {icons::clipboard(20)}
                    }
                    IconButton {
                        label: labels.download.clone(),
                        "data-testid": "download-logs-button",
                        onclick: move |_| props.on_download.call(()),
                        {icons::download(16)}
                    }
                }
            }
        }
    }
}

/// The attempt selector: buttons for up to ten attempts, a dropdown above that.
///
/// Source: `components/TaskTrySelect.tsx`.
#[component]
pub fn LogTrySelect(
    labels: LogsLabels,
    tries: Vec<LogTry>,
    #[props(default)] selected_try: Option<u32>,
    #[props(default)] on_select_try: Option<EventHandler<u32>>,
) -> Element {
    let Some(last) = tries.last() else {
        return rsx! {};
    };
    if last.try_number <= 1 {
        return rsx! {};
    }
    let show_dropdown = last.try_number > 10;
    let selected = selected_try.unwrap_or(last.try_number);
    rsx! {
        div { class: "airflow-logs__tries",
            h3 { class: "airflow-logs__tries-title", "{labels.task_tries}" }
            if show_dropdown {
                select {
                    class: "airflow-logs__tries-select",
                    "data-testid": "select-task-try",
                    value: "{selected}",
                    onchange: move |event| {
                        if let (Ok(try_number), Some(handler)) = (event.value().parse::<u32>(), on_select_try) {
                            handler.call(try_number);
                        }
                    },
                    for attempt in tries {
                        option {
                            key: "{attempt.try_number}",
                            value: "{attempt.try_number}",
                            "{attempt.try_number}: {attempt.state.map(|state| state.to_string()).unwrap_or_default()}"
                        }
                    }
                }
            } else {
                div { class: "airflow-logs__tries-buttons",
                    for attempt in tries {
                        {
                            let try_number = attempt.try_number;
                            let variant = if selected == try_number {
                                ButtonVariant::Surface
                            } else {
                                ButtonVariant::Outline
                            };
                            rsx! {
                                Button {
                                    key: "{try_number}",
                                    variant,
                                    "data-testid": "log-attempt-select-button-{try_number}",
                                    onclick: move |_| {
                                        if let Some(handler) = on_select_try {
                                            handler.call(try_number);
                                        }
                                    },
                                    "{try_number}"
                                    StateBadge { state: attempt.state }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The external-log link.
///
/// Source: `pages/TaskInstance/Logs/ExternalLogLink.tsx`.
#[component]
pub fn ExternalLogLink(external: ExternalLog, labels: LogsLabels) -> Element {
    rsx! {
        a {
            class: "airflow-button airflow-button--outline airflow-button--sm airflow-logs__external",
            href: external.url,
            target: "_blank",
            rel: "noopener noreferrer",
            {icons::external_link(16)}
            " "
            "{labels.view_in_external(&external.name, external.try_number)}"
        }
    }
}
