//! The pause/drain switch and its two dialogs (`components/TogglePause.tsx`,
//! `PauseOrDrainChoiceModal.tsx`, Airflow 3.4.0).
//!
//! Rules kept:
//! - a draining Dag resumes on click; a paused Dag asks to unpause;
//! - an active Dag with no unfinished run pauses directly (draining and pausing are equivalent);
//! - with unfinished runs, or while that count is unknown, the user chooses drain or pause now;
//! - `require_confirmation_dag_change` adds a confirmation before any state change.

use dioxus::prelude::*;

use airflow_ui_kit::{Button, ButtonVariant, ConfirmationModal, Dialog};

/// The strings of the pause control, already translated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PauseLabels {
    pub pause: String,
    pub unpause: String,
    pub draining_tooltip: String,
    pub drain: String,
    pub pause_now: String,
    pub drain_prompt: String,
    pub confirm: String,
    pub cancel: String,
}

/// The pause/unpause/drain switch.
#[component]
pub fn TogglePause(
    dag_display_name: String,
    scheduling_state: String,
    #[props(default)] has_unfinished_runs: Option<bool>,
    #[props(default)] require_confirmation: bool,
    #[props(default)] is_pending: bool,
    #[props(default)] disabled: bool,
    labels: PauseLabels,
    on_change: EventHandler<String>,
) -> Element {
    let state = if scheduling_state.is_empty() {
        "active".to_string()
    } else {
        scheduling_state
    };
    let [mut choice_open, mut confirm_open] = [use_signal(|| false), use_signal(|| false)];
    let mut pending = use_signal(|| "paused".to_string());
    let label = if state == "draining" {
        labels
            .draining_tooltip
            .replace("{{dagDisplayName}}", &dag_display_name)
    } else if state == "paused" {
        format!("{} {dag_display_name}", labels.unpause)
    } else {
        format!("{} {dag_display_name}", labels.pause)
    };
    let action_label = if pending() == "paused" {
        labels.pause.clone()
    } else {
        labels.unpause.clone()
    };
    let checked = state == "active";
    let draining = state == "draining";
    let state_for_click = state.clone();
    let mut handle_click = move || {
        if is_pending || disabled {
            return;
        }
        if state_for_click == "draining" {
            on_change.call("active".to_string());
            return;
        }
        let next = if state_for_click == "paused" {
            "active"
        } else if has_unfinished_runs == Some(false) {
            "paused"
        } else {
            choice_open.set(true);
            return;
        };
        if require_confirmation {
            pending.set(next.to_string());
            confirm_open.set(true);
        } else {
            on_change.call(next.to_string());
        }
    };
    let choice_title = format!("{} {dag_display_name}?", labels.pause);
    rsx! {
        // The reference renders a Chakra Switch: a label, the hidden input and the track/thumb.
        label {
            class: "detail-switch",
            class: if draining { "detail-switch--draining" },
            title: label.clone(),
            "data-testid": "toggle-pause",
            "data-disabled": disabled || is_pending,
            span { class: "detail-switch__control", aria_hidden: "true",
                span { class: "detail-switch__thumb",
                    if draining { {hourglass()} }
                }
            }
            input {
                r#type: "checkbox",
                class: "airflow-visually-hidden",
                role: "switch",
                "aria-label": label.clone(),
                checked,
                disabled: disabled || is_pending,
                onchange: move |_| handle_click(),
            }
        }
        ConfirmationModal {
            open: confirm_open(),
            header: format!("{action_label} {dag_display_name}?"),
            confirm_label: action_label.clone(),
            cancel_label: labels.cancel.clone(),
            on_open_change: move |open| {
                confirm_open.set(open);
                if !open {
                    pending.set("paused".to_string());
                }
            },
            on_confirm: move |_| on_change.call(pending().clone()),
        }
        Dialog {
            open: choice_open(),
            on_open_change: move |open| choice_open.set(open),
            title: choice_title,
            size: airflow_ui_kit::DialogSize::Lg,
            footer: rsx! {
                Button {
                    "data-testid": "drain-dag",
                    onclick: move |_| {
                        choice_open.set(false);
                        on_change.call("draining".to_string());
                    },
                    "{labels.drain}"
                }
                Button {
                    variant: ButtonVariant::Outline,
                    "data-testid": "pause-dag-now",
                    onclick: move |_| {
                        choice_open.set(false);
                        on_change.call("paused".to_string());
                    },
                    "{labels.pause_now}"
                }
            },
            p { "{labels.drain_prompt}" }
        }
    }
}

fn hourglass() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "10",
            height: "10",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            path { d: "M5 22h14" }
            path { d: "M5 2h14" }
            path { d: "M17 22v-4.172a2 2 0 0 0-.586-1.414L12 12l-4.414 4.414A2 2 0 0 0 7 17.828V22" }
            path { d: "M7 2v4.172a2 2 0 0 0 .586 1.414L12 12l4.414-4.414A2 2 0 0 0 17 6.172V2" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels() -> PauseLabels {
        PauseLabels {
            pause: "Pause".into(),
            unpause: "Unpause".into(),
            draining_tooltip: "Draining {{dagDisplayName}}".into(),
            drain: "Drain then pause".into(),
            pause_now: "Pause now".into(),
            drain_prompt: "Runs are in progress".into(),
            confirm: "Confirm".into(),
            cancel: "Cancel".into(),
        }
    }

    #[component]
    fn Active() -> Element {
        rsx! {
            TogglePause {
                dag_display_name: "Canary".to_string(),
                scheduling_state: "active".to_string(),
                labels: labels(),
                on_change: move |_| {},
            }
        }
    }

    #[component]
    fn Paused() -> Element {
        rsx! {
            TogglePause {
                dag_display_name: "Canary".to_string(),
                scheduling_state: "paused".to_string(),
                labels: labels(),
                on_change: move |_| {},
            }
        }
    }

    #[test]
    fn the_control_renders_the_scheduling_state() {
        let active = dioxus_ssr::render_element(rsx! { Active {} });
        assert!(active.contains(r#"role="switch""#));
        assert!(active.contains("checked"), "{active}");
        assert!(active.contains("Pause Canary"));

        let paused = dioxus_ssr::render_element(rsx! { Paused {} });
        assert!(!paused.contains("checked"), "{paused}");
        assert!(paused.contains("Unpause Canary"));
    }
}
