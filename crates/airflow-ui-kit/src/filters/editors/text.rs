//! Text search pill editor.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/filters/TextSearchFilter.tsx`.
//! The input is the one stable place the upstream e2e suite locates through
//! `data-testid="filter-pill-input"`; keep it unique while a pill is editing.

use dioxus::prelude::*;

use crate::filters::advanced::{AdvancedSearchToggle, AdvancedSearchVariant};
use crate::filters::pill::FilterPill;
use crate::filters::types::{FilterConfig, FilterValue};

#[component]
pub fn TextEditor(
    config: FilterConfig,
    #[props(default)] value: FilterValue,
    on_change: EventHandler<Option<String>>,
    on_remove: EventHandler<()>,
    #[props(default)] advanced_search: bool,
    #[props(default)] on_toggle_advanced: Option<EventHandler<(airflow_ui_api::QueryKey, bool)>>,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
) -> Element {
    let text = value.as_text().unwrap_or_default().to_string();
    let has_value = !text.trim().is_empty();
    let mut editing = use_signal(|| !has_value);
    let label = config.label.clone();
    let placeholder = config.placeholder.clone().unwrap_or_default();
    let supports_advanced = config.supports_advanced_search;
    let config_key = config.key;
    let display = text.clone();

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

    let emit = move |next: String| {
        if next.is_empty() {
            on_change.call(None);
        } else {
            on_change.call(Some(next));
        }
    };

    let close_on_key = {
        let text = text.clone();
        move |event: KeyboardEvent| {
            if event.key() == Key::Enter || event.key() == Key::Escape {
                if text.trim().is_empty() {
                    on_remove.call(());
                } else {
                    editing.set(false);
                }
            }
        }
    };
    let close_on_blur = {
        let text = text.clone();
        move |_: FocusEvent| {
            if text.trim().is_empty() {
                on_remove.call(());
            } else {
                editing.set(false);
            }
        }
    };

    rsx! {
        div {
            class: "airflow-filter-editor airflow-filter-editor--text",
            onkeydown: close_on_key,
            onfocusout: close_on_blur,
            span { class: "airflow-filter-editor-label", "{label}" }
            input {
                r#type: "text",
                "data-testid": "filter-pill-input",
                "aria-label": "{label}",
                value: "{text}",
                placeholder,
                autofocus: true,
                oninput: move |event| emit(event.value()),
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
        }
    }
}
