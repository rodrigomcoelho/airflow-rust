//! Toolbar controls: the multi-select filters, settings menu, search field and icon buttons.

use dioxus::prelude::*;

use airflow_ui_kit::{Badge, Palette};

use crate::logs::icons;
use crate::logs::model::{LogDisplayOptions, LogFilters, LogLevel, LogsLabels};

/// One option of a toolbar multi-select.
#[derive(Clone, Debug, PartialEq)]
pub struct MenuOption {
    /// The URL/filter value.
    pub value: String,
    /// The visible label.
    pub label: String,
    /// Badge palette; `None` renders plain text.
    pub palette: Option<Palette>,
}

/// A Chakra-style icon button.
#[component]
pub fn IconButton(
    label: String,
    #[props(default)] disabled: bool,
    #[props(default)] onclick: Option<EventHandler<MouseEvent>>,
    #[props(default)] class: String,
    children: Element,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    rsx! {
        button {
            r#type: "button",
            class: "airflow-logs__icon-button {class}",
            aria_label: label.clone(),
            title: label.clone(),
            disabled: disabled,
            onclick: move |event| {
                if let Some(handler) = onclick {
                    handler.call(event);
                }
            },
            ..attributes,
            {children}
        }
    }
}

/// A Chakra-style multi-select trigger with badges and a checkbox menu.
#[component]
pub fn FilterMenu(
    label: String,
    all_label: String,
    options: Vec<MenuOption>,
    selected: Vec<String>,
    on_change: EventHandler<Vec<String>>,
    #[props(default)] fullscreen: bool,
    /// Render the "all" label as a muted placeholder (the source select) instead of a value.
    #[props(default)]
    placeholder: bool,
) -> Element {
    let mut open = use_signal(|| false);
    let z_class = if fullscreen {
        "airflow-logs__popover airflow-logs__popover--fullscreen"
    } else {
        "airflow-logs__popover"
    };
    let selected_for_menu = selected.clone();
    let options_for_menu = options.clone();
    rsx! {
        div { class: "airflow-logs__select",
            button {
                r#type: "button",
                class: "airflow-logs__select-trigger",
                "aria-label": label.clone(),
                "aria-haspopup": "listbox",
                "aria-expanded": open(),
                onclick: move |_| open.set(!open()),
                if selected.is_empty() {
                    if placeholder {
                        span { class: "airflow-logs__select-placeholder", "{all_label}" }
                    } else {
                        span { "{all_label}" }
                    }
                } else {
                    for value in selected.clone() {
                        {
                            let option = options.iter().find(|option| option.value == value);
                            match option {
                                Some(option) => rsx! {
                                    Badge {
                                        key: "{value}",
                                        palette: option.palette.unwrap_or(Palette::Gray),
                                        "{option.label}"
                                    }
                                },
                                None => rsx! { span { key: "{value}", "{value}" } },
                            }
                        }
                    }
                }
                span { class: "airflow-logs__select-chevron", {icons::chevron_down(14)} }
            }
            if open() {
                div {
                    class: "airflow-logs__menu-backdrop",
                    onclick: move |_| open.set(false),
                }
                div {
                    class: "airflow-logs__menu {z_class}",
                    role: "listbox",
                    "aria-label": label.clone(),
                    "aria-multiselectable": "true",
                    button {
                        r#type: "button",
                        class: "airflow-logs__menu-item",
                        role: "option",
                        "aria-selected": selected_for_menu.is_empty(),
                        onclick: move |_| {
                            on_change.call(Vec::new());
                            open.set(false);
                        },
                        span { "{all_label}" }
                    }
                    for option in options_for_menu.clone() {
                        {
                            let value = option.value.clone();
                            let checked = selected_for_menu.contains(&value);
                            let selected = selected_for_menu.clone();
                            rsx! {
                                label {
                                    key: "{value}",
                                    class: "airflow-logs__menu-item",
                                    input {
                                        r#type: "checkbox",
                                        checked,
                                        onchange: move |_| {
                                            let mut next = selected.clone();
                                            if let Some(index) = next.iter().position(|item| *item == value) {
                                                next.remove(index);
                                            } else {
                                                next.push(value.clone());
                                            }
                                            on_change.call(next);
                                        },
                                    }
                                    if let Some(palette) = option.palette {
                                        Badge { palette, "{option.label}" }
                                    } else {
                                        span { "{option.label}" }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The log settings menu (wrap, timestamps, levels, expand, source).
#[component]
pub fn SettingsMenu(
    labels: LogsLabels,
    display: LogDisplayOptions,
    expanded: bool,
    on_toggle_wrap: EventHandler<()>,
    on_toggle_timestamp: EventHandler<()>,
    on_toggle_level: EventHandler<()>,
    on_toggle_expanded: EventHandler<()>,
    on_toggle_source: EventHandler<()>,
    #[props(default)] fullscreen: bool,
) -> Element {
    let mut open = use_signal(|| false);
    let z_class = if fullscreen {
        "airflow-logs__popover airflow-logs__popover--fullscreen"
    } else {
        "airflow-logs__popover"
    };
    let item =
        |icon: Element, label: String, hotkey: &'static str, action: EventHandler<()>| -> Element {
            rsx! {
                button {
                    r#type: "button",
                    class: "airflow-logs__menu-item",
                    role: "menuitem",
                    onclick: move |_| {
                        action.call(());
                        open.set(false);
                    },
                    span { class: "airflow-logs__menu-item-icon", {icon} }
                    span { class: "airflow-logs__menu-item-label", "{label}" }
                    span { class: "airflow-logs__menu-item-hotkey", "{hotkey}" }
                }
            }
        };
    rsx! {
        div { class: "airflow-logs__select",
            IconButton {
                label: labels.settings.clone(),
                "data-testid": "log-settings-button",
                class: "airflow-logs__settings-trigger",
                onclick: move |_| open.set(!open()),
                {icons::settings(16)}
            }
            if open() {
                div {
                    class: "airflow-logs__menu-backdrop",
                    onclick: move |_| open.set(false),
                }
                div {
                    class: "airflow-logs__menu {z_class}",
                    role: "menu",
                    "aria-label": labels.settings,
                    {item(
                        icons::wrap(14),
                        if display.wrap { labels.unwrap.clone() } else { labels.wrap.clone() },
                        "w",
                        on_toggle_wrap,
                    )}
                    {item(
                        icons::clock(14),
                        if display.show_timestamp { labels.hide_timestamps.clone() } else { labels.show_timestamps.clone() },
                        "t",
                        on_toggle_timestamp,
                    )}
                    {item(
                        icons::label(14),
                        if display.show_level { labels.hide_log_levels.clone() } else { labels.show_log_levels.clone() },
                        "l",
                        on_toggle_level,
                    )}
                    {item(
                        if expanded { icons::compress(14) } else { icons::expand(14) },
                        if expanded { labels.collapse.clone() } else { labels.expand.clone() },
                        "e",
                        on_toggle_expanded,
                    )}
                    {item(
                        icons::code(14),
                        if display.show_source { labels.hide_source.clone() } else { labels.show_source.clone() },
                        "s",
                        on_toggle_source,
                    )}
                }
            }
        }
    }
}

/// The search field with the match counter, previous/next and clear controls.
#[component]
pub fn LogSearchInput(
    labels: LogsLabels,
    query: String,
    current_match: usize,
    total_matches: usize,
    on_change: EventHandler<String>,
    #[props(default)] on_blur: Option<EventHandler<String>>,
    on_next: EventHandler<()>,
    on_previous: EventHandler<()>,
) -> Element {
    let handle_key = move |event: KeyboardEvent| match event.key() {
        Key::Enter => {
            if event.modifiers().shift() {
                on_previous.call(());
            } else {
                on_next.call(());
            }
        }
        Key::Escape => on_change.call(String::new()),
        _ => {}
    };
    let has_query = !query.is_empty();
    let counter = if total_matches > 0 {
        labels.match_count(current_match + 1, total_matches)
    } else {
        labels.search_no_matches.clone()
    };
    rsx! {
        div { class: "airflow-logs__search",
            span { class: "airflow-logs__search-icon", {icons::search(12)} }
            input {
                r#type: "text",
                class: "airflow-logs__search-input",
                "data-testid": "log-search-input",
                placeholder: labels.search_placeholder,
                value: query.clone(),
                oninput: move |event| on_change.call(event.value()),
                onblur: move |_| {
                    if let Some(handler) = on_blur {
                        handler.call(query.clone());
                    }
                },
                onkeydown: handle_key,
            }
            if has_query {
                span { class: "airflow-logs__search-actions",
                    span { class: "airflow-logs__search-count", "{counter}" }
                    IconButton {
                        label: labels.search_previous,
                        disabled: total_matches == 0,
                        class: "airflow-logs__icon-button--xs",
                        onclick: move |_| on_previous.call(()),
                        {icons::chevron_up(14)}
                    }
                    IconButton {
                        label: labels.search_next,
                        disabled: total_matches == 0,
                        class: "airflow-logs__icon-button--xs",
                        onclick: move |_| on_next.call(()),
                        {icons::chevron_down(14)}
                    }
                    IconButton {
                        label: "Close".to_string(),
                        class: "airflow-logs__icon-button--xs",
                        onclick: move |_| on_change.call(String::new()),
                        {icons::close(14)}
                    }
                }
            }
        }
    }
}

/// The multi-select options for the level filter.
pub fn level_options() -> Vec<MenuOption> {
    LogLevel::ALL
        .into_iter()
        .map(|level| MenuOption {
            value: level.as_str().into(),
            label: level.label().into(),
            palette: Some(level.palette()),
        })
        .collect()
}

/// The current selection as filter values (`all` and the levels).
pub fn level_selection(filters: &LogFilters) -> Vec<String> {
    filters
        .levels
        .iter()
        .map(|level| level.as_str().to_string())
        .collect()
}

/// Applies a level menu selection to the filter set.
pub fn apply_levels(filter: &LogFilters, selected: Vec<String>) -> LogFilters {
    let levels = selected
        .iter()
        .filter(|value| value.as_str() != "all")
        .filter_map(|value| LogLevel::from_api(value))
        .collect();
    LogFilters {
        levels,
        sources: filter.sources.clone(),
    }
}

/// Applies a source menu selection to the filter set.
pub fn apply_sources(filter: &LogFilters, selected: Vec<String>) -> LogFilters {
    LogFilters {
        levels: filter.levels.clone(),
        sources: selected
            .into_iter()
            .filter(|value| value != "all")
            .collect(),
    }
}
