//! Number pill editor.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/filters/NumberFilter.tsx`.
//! A lone `-` is kept in the draft so negative numbers can be typed; it never
//! reaches the URL until it parses.

use dioxus::prelude::*;

use crate::filters::pill::FilterPill;
use crate::filters::types::{FilterConfig, FilterValue};

#[component]
pub fn NumberEditor(
    config: FilterConfig,
    #[props(default)] value: FilterValue,
    on_change: EventHandler<Option<f64>>,
    on_remove: EventHandler<()>,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
) -> Element {
    let initial = value
        .as_number()
        .map(crate::filters::url::format_number)
        .unwrap_or_default();
    let min = config.min.map(|min| min.to_string()).unwrap_or_default();
    let max = config.max.map(|max| max.to_string()).unwrap_or_default();
    let placeholder = config.placeholder.clone().unwrap_or_default();
    let label = config.label.clone();
    let has_value = value.as_number().is_some();
    let mut editing = use_signal(|| !has_value);
    let mut draft = use_signal(|| initial.clone());
    let display = initial.clone();

    if !editing() {
        return rsx! {
            FilterPill {
                config,
                display_value: display,
                has_value,
                on_activate: move |_| editing.set(true),
                on_remove: move |_| on_remove.call(()),
                remove_label,
            }
        };
    }

    let emit = move |next: String| {
        if next.is_empty() {
            on_change.call(None);
            return;
        }
        if next == "-" {
            return;
        }
        if let Ok(number) = next.parse::<f64>() {
            on_change.call(Some(number));
        }
    };
    let close_on_key = {
        let draft = draft;
        move |event: KeyboardEvent| {
            if event.key() == Key::Enter || event.key() == Key::Escape {
                if draft().is_empty() {
                    on_remove.call(());
                } else {
                    editing.set(false);
                }
            }
        }
    };
    let close_on_blur = move |_: FocusEvent| {
        if draft().is_empty() {
            on_remove.call(());
        } else {
            editing.set(false);
        }
    };

    rsx! {
        div {
            class: "airflow-filter-editor airflow-filter-editor--number",
            onkeydown: close_on_key,
            onfocusout: close_on_blur,
            span { class: "airflow-filter-editor-label", "{label}" }
            input {
                r#type: "number",
                class: "airflow-filter-number-input",
                "data-testid": "filter-number-input",
                "aria-label": "{label}",
                min,
                max,
                placeholder,
                value: draft(),
                autofocus: true,
                oninput: move |event| {
                    let next = event.value();
                    draft.set(next.clone());
                    emit(next);
                },
            }
        }
    }
}
