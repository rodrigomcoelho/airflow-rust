//! Multiselect pill editor, shared by owners, teams, tags and timetable types.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/filters/MultiSelectPill.tsx`.
//! The upstream control is `chakra-react-select` with chips, a filter box, an
//! optional create action and an any/all match-mode toggle. This port keeps the
//! same interactions with native checkbox options so the pill works without a
//! portal: picking a value keeps the list open, Escape collapses it, and a
//! creatable pill turns the typed value into an option on Enter.
//!
//! Async option loading is page-owned (FND-04/FND-01): the tags editor receives
//! the current tag list through `config.options`; the pill does not query.

use dioxus::prelude::*;

use crate::filters::advanced::{AdvancedSearchToggle, AdvancedSearchVariant};
use crate::filters::icons;
use crate::filters::pill::FilterPill;
use crate::filters::types::{FilterConfig, FilterOption, FilterValue};
use crate::filters::url::MatchMode;

#[component]
pub fn MultiSelectEditor(
    config: FilterConfig,
    #[props(default)] value: FilterValue,
    on_change: EventHandler<Option<Vec<String>>>,
    on_remove: EventHandler<()>,
    #[props(default)] match_mode: MatchMode,
    #[props(default)] on_match_mode_change: Option<
        EventHandler<(airflow_ui_api::QueryKey, MatchMode)>,
    >,
    #[props(default)] advanced_search: bool,
    #[props(default)] on_toggle_advanced: Option<EventHandler<(airflow_ui_api::QueryKey, bool)>>,
    /// Called when the editor opens or its filter text changes, for async tag options.
    #[props(default)]
    on_option_search: Option<EventHandler<(airflow_ui_api::QueryKey, String)>>,
    #[props(default)] labels: crate::filters::labels::FilterBarLabels,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
) -> Element {
    let values = value.as_list().unwrap_or_default().to_vec();
    let has_value = !values.is_empty();
    let mut editing = use_signal(|| !has_value);
    let mut query = use_signal(String::new);
    let label = config.label.clone();
    let config_key = config.key;
    let key = config.key.as_str().to_string();
    let supports_advanced = config.supports_advanced_search;
    // The reference TagsFilter queries `/dagTags` when its editor mounts, even collapsed.
    use_effect(use_reactive((&config_key,), move |(config_key,)| {
        if let Some(handler) = on_option_search {
            handler.call((config_key, String::new()));
        }
    }));
    let creatable = config.is_creatable;
    let match_mode_key = config.match_mode_key;
    let labels_for_pill = labels.clone();
    let joined = values.join(", ");
    let display = if match_mode == MatchMode::All && values.len() >= 2 {
        format!("(all) {joined}")
    } else {
        joined
    };

    if !editing() {
        return rsx! {
            FilterPill {
                config,
                display_value: display,
                has_value,
                advanced: supports_advanced && advanced_search,
                on_activate: move |_| editing.set(true),
                on_remove: move |_| on_remove.call(()),
                remove_label,
            }
        };
    }

    let emit = move |next: Vec<String>| {
        if next.is_empty() {
            on_change.call(None);
        } else {
            on_change.call(Some(next));
        }
    };
    let close_on_key = {
        let values = values.clone();
        move |event: KeyboardEvent| {
            if event.key() == Key::Escape {
                if values.is_empty() {
                    on_remove.call(());
                } else {
                    editing.set(false);
                }
            }
        }
    };
    let trimmed_query = query().trim().to_lowercase();
    // The tags editor receives server-filtered options (prefix or substring match);
    // static multiselects filter their option list locally.
    let visible_options: Vec<FilterOption> = if config.key == airflow_ui_api::QueryKey::Tags {
        config.options.clone()
    } else {
        config
            .options
            .iter()
            .filter(|option| {
                trimmed_query.is_empty()
                    || option.label.to_lowercase().contains(&trimmed_query)
                    || option.value.to_lowercase().contains(&trimmed_query)
            })
            .cloned()
            .collect()
    };
    let show_match_mode = config.match_mode_key.is_some() && values.len() >= 2;
    let no_options_label = if config.key == airflow_ui_api::QueryKey::Tags {
        labels.no_tags.clone()
    } else {
        labels.no_results.clone()
    };
    let can_create = creatable
        && !trimmed_query.is_empty()
        && !values
            .iter()
            .any(|value| value.to_lowercase() == trimmed_query);
    let values_for_input = values.clone();
    let values_for_create = values.clone();

    rsx! {
        div {
            class: if show_match_mode {
                "airflow-filter-editor airflow-filter-editor--multiselect airflow-filter-editor--multiselect-match"
            } else {
                "airflow-filter-editor airflow-filter-editor--multiselect"
            },
            onkeydown: close_on_key,
            span { class: "airflow-filter-editor-label", "{label}:" }
            div { class: "airflow-filter-multiselect",
                if has_value {
                    div { class: "airflow-filter-chips",
                        for selected_value in values.clone() {
                            {
                                let current = values.clone();
                                let chip_label = config
                                    .options
                                    .iter()
                                    .find(|option| option.value == selected_value)
                                    .map(|option| option.label.clone())
                                    .unwrap_or_else(|| selected_value.clone());
                                let selected_value_for_remove = selected_value.clone();
                                rsx! {
                                    span { class: "airflow-filter-chip",
                                        "{chip_label}"
                                        button {
                                            r#type: "button",
                                            "aria-label": "Remove {chip_label}",
                                            onclick: move |_| {
                                                let next = current
                                                    .iter()
                                                    .filter(|value| **value != selected_value_for_remove)
                                                    .cloned()
                                                    .collect();
                                                emit(next);
                                            },
                                            {icons::close(Some(12))}
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                input {
                    r#type: "text",
                    class: "airflow-filter-multiselect-input",
                    "aria-label": "{label}",
                    placeholder: config.placeholder.clone().unwrap_or_else(|| label.clone()),
                    value: query(),
                    autofocus: true,
                    oninput: move |event| {
                        let value = event.value();
                        query.set(value.clone());
                        if let Some(handler) = on_option_search {
                            handler.call((config_key, value));
                        }
                    },
                    onkeydown: move |event| {
                        if event.key() == Key::Enter && can_create {
                            let mut next = values_for_input.clone();
                            next.push(query().trim().to_string());
                            query.set(String::new());
                            emit(next);
                        }
                    },
                }
                if visible_options.is_empty() && !can_create {
                    div { class: "airflow-filter-no-options", "{no_options_label}" }
                } else {
                    div { class: "airflow-filter-options",
                        for option in visible_options {
                            {
                                let checked = values.contains(&option.value);
                                let current = values.clone();
                                let option_value = option.value.clone();
                                rsx! {
                                    label { class: "airflow-filter-option",
                                        input {
                                            r#type: "checkbox",
                                            checked,
                                            "data-testid": "{key}-filter-{option.value}",
                                            onchange: move |_| {
                                                let mut next = current.clone();
                                                if let Some(index) = next.iter().position(|value| *value == option_value) {
                                                    next.remove(index);
                                                } else {
                                                    next.push(option_value.clone());
                                                }
                                                emit(next);
                                            },
                                        }
                                        span { "{option.label}" }
                                    }
                                }
                            }
                        }
                        if can_create {
                            button {
                                r#type: "button",
                                class: "airflow-filter-menu-item",
                                onclick: move |_| {
                                    let mut next = values_for_create.clone();
                                    next.push(query().trim().to_string());
                                    query.set(String::new());
                                    emit(next);
                                },
                                "Create \"{query()}\""
                            }
                        }
                    }
                }
            }
            if supports_advanced {
                AdvancedSearchToggle {
                    enabled: advanced_search,
                    on_toggle: move |next| {
                        if let Some(handler) = on_toggle_advanced {
                            handler.call((config_key, next));
                        }
                    },
                    variant: AdvancedSearchVariant::Addon,
                }
            }
            if show_match_mode {
                div { class: "airflow-filter-match-mode",
                    "data-testid": "match-mode-toggle",
                    span { "data-active": (match_mode == MatchMode::Any).to_string(), "{labels_for_pill.match_any}" }
                    input {
                        r#type: "checkbox",
                        "aria-label": "Match all",
                        checked: match_mode == MatchMode::All,
                        onchange: move |event| {
                            let next = if event.checked() { MatchMode::All } else { MatchMode::Any };
                            if let (Some(handler), Some(key)) = (on_match_mode_change, match_mode_key) {
                                handler.call((key, next));
                            }
                        },
                    }
                    span { "data-active": (match_mode == MatchMode::All).to_string(), "{labels_for_pill.match_all}" }
                }
            }
        }
    }
}
