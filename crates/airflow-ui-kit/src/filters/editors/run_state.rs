//! Run state pill editor: a state select plus a lookback select.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/filters/RunStateFilter.tsx`.
//! The lookback is held locally until a state exists; selecting a state commits
//! `{state, lookback}` and the config's projection spreads it over
//! `dag_run_state`, `dag_run_state_within_hours` and `last_dag_run_state`.

use dioxus::prelude::*;

use crate::filters::pill::FilterPill;
use crate::filters::run_state::{RunStateLookback, RunStateValue, run_state_parts};
use crate::filters::types::{FilterConfig, FilterValue};

#[component]
pub fn RunStateEditor(
    config: FilterConfig,
    #[props(default)] value: FilterValue,
    on_change: EventHandler<Option<RunStateValue>>,
    on_remove: EventHandler<()>,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
) -> Element {
    let selection = run_state_parts(Some(&value));
    let has_value = selection.is_some();
    let mut editing = use_signal(|| !has_value);
    let mut pending_lookback = use_signal(|| {
        selection
            .as_ref()
            .map(|(_, lookback)| *lookback)
            .unwrap_or_default()
    });
    let label = config.label.clone();
    let key = config.key.as_str().to_string();
    let state_options = config.options.clone();
    let lookbacks = if config.lookbacks.is_empty() {
        RunStateLookback::all_options()
    } else {
        config.lookbacks.clone()
    };
    let selected_state = selection.as_ref().map(|(state, _)| state.clone());
    let selected_lookback = match selection.as_ref() {
        Some((_, lookback)) => *lookback,
        None => pending_lookback(),
    };
    let display = selection.as_ref().map(|(state, lookback)| {
        let state_label = state_options
            .iter()
            .find(|option| option.value == *state)
            .map(|option| option.label.clone())
            .unwrap_or_else(|| state.clone());
        let lookback_label = lookbacks
            .iter()
            .find(|option| option.value == lookback.as_str())
            .map(|option| option.label.clone())
            .unwrap_or_else(|| lookback.label().to_string());
        format!("{state_label} ({lookback_label})")
    });
    let display = display.unwrap_or_default();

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

    let state_for_state_select = selected_state.clone();
    let state_for_lookback = selected_state.clone();
    let selected_state_for_close = selected_state.clone();
    let close_on_key = move |event: KeyboardEvent| {
        if event.key() == Key::Escape {
            if selected_state_for_close.is_none() {
                on_remove.call(());
            } else {
                editing.set(false);
            }
        }
    };

    rsx! {
        div {
            class: "airflow-filter-editor airflow-filter-editor--run-state",
            onkeydown: close_on_key,
            span { class: "airflow-filter-editor-label", "{label}:" }
            select {
                "data-testid": "{key}-filter",
                "aria-label": "{label}",
                value: selected_state.clone().unwrap_or_default(),
                autofocus: true,
                onchange: move |event| {
                    let state = event.value();
                    if state.is_empty() {
                        on_change.call(None);
                        return;
                    }
                    let lookback = pending_lookback();
                    on_change.call(Some(RunStateValue::new(state, lookback)));
                    editing.set(false);
                },
                option { value: "", disabled: true, selected: state_for_state_select.is_none(), "{config.placeholder.clone().unwrap_or_default()}" }
                for option in state_options.clone() {
                    option {
                        value: "{option.value}",
                        selected: Some(option.value.clone()) == state_for_state_select,
                        "data-testid": "{key}-filter-{option.value}",
                        "{option.label}"
                    }
                }
            }
            select {
                "data-testid": "{key}-lookback",
                "aria-label": "Lookback",
                value: selected_lookback.as_str(),
                onchange: move |event| {
                    let Some(lookback) = RunStateLookback::parse(&event.value()) else {
                        return;
                    };
                    pending_lookback.set(lookback);
                    if let Some(state) = state_for_lookback.clone() {
                        on_change.call(Some(RunStateValue::new(state, lookback)));
                        editing.set(false);
                    }
                },
                for option in lookbacks.clone() {
                    option {
                        value: "{option.value}",
                        selected: option.value == selected_lookback.as_str(),
                        "data-testid": "{key}-lookback-{option.value}",
                        "{option.label}"
                    }
                }
            }
        }
    }
}
