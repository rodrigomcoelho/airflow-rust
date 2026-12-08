//! `components/HeaderCard.tsx` for the task and task-group headers (RT-20/RT-21).
//!
//! The header card is the same recipe the Dag, run and task-instance headers already repeat:
//! identity row (icon, type, title, optional subtitle and state badge) and the stats row. The
//! selectors stay under the `tp-` prefix so the shared kit and the owned routes keep their styles.

use dioxus::prelude::*;

use airflow_ui_kit::{Dialog, DialogSize, StateBadge, TaskState};
use airflow_ui_widgets::markdown::Markdown;

use crate::shell::{ColorMode, use_shell};

/// One labelled stat cell; the label is uppercased, the value keeps its own markup.
pub(crate) struct Stat {
    pub(crate) label: String,
    pub(crate) value: Element,
}

/// Renders a `HeaderCard` with the given identity, state and stats.
pub(crate) fn card(
    icon: Element,
    type_key: &str,
    title: String,
    subtitle: Option<Element>,
    state: Option<&str>,
    stats: Vec<Stat>,
    actions: Option<Element>,
) -> Element {
    let shell = use_shell();
    let type_label = shell.t("common", &format!("{type_key}_one"));
    let state_value = state.and_then(TaskState::from_api);
    let state_label = state
        .map(|state| shell.t("common", &format!("states.{state}")))
        .unwrap_or_default();
    rsx! {
        section { class: "tp-card", "data-testid": "header-card",
            div { class: "tp-card__top",
                div { class: "tp-card__identity",
                    span { class: "tp-card__icon", aria_hidden: "true", {icon} }
                    div { class: "tp-card__name",
                        div { class: "tp-card__type", "{type_label}" }
                        h2 { class: "tp-card__title", "{title}" }
                    }
                    if let Some(subtitle) = subtitle {
                        div { class: "tp-card__subtitle", {subtitle} }
                    }
                    if state.is_some() {
                        StateBadge { state: state_value, children: Some(rsx! { "{state_label}" }) }
                    }
                }
                if let Some(actions) = actions {
                    div { class: "tp-card__actions", {actions} }
                }
            }
            div { class: "tp-card__stats",
                for stat in stats {
                    div { class: "tp-stat", "data-testid": "stat",
                        div { class: "tp-stat__label", "{stat.label}" }
                        div { class: "tp-stat__value", {stat.value} }
                    }
                }
            }
        }
    }
}

/// `DisplayMarkdownButton`: the icon button that opens the task or group documentation.
#[component]
pub(crate) fn DocButton(label: String, title: String, source: String) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let close_label = shell.t("components", "close");
    rsx! {
        button {
            r#type: "button",
            class: "tp-card__icon-button",
            "data-testid": "markdown-button",
            title: label.clone(),
            aria_label: label,
            onclick: move |_| open.set(true),
            {book_icon()}
        }
        Dialog {
            open: open(),
            title,
            close_label,
            size: DialogSize::Md,
            on_open_change: move |next| open.set(next),
            Markdown {
                source,
                dark: shell.color_mode() == ColorMode::Dark,
                copy_label: shell.t("components", "clipboard.copy"),
            }
        }
    }
}

/// The task icon (`MdOutlineTask`) outside the tile.
pub(crate) fn task_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "20",
            height: "20",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "M3 5h18v4H3z" }
            path { d: "M5 9v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V9" }
            path { d: "M9 4h6" }
        }
    }
}

/// The task-group icon (`AiOutlineGroup`).
pub(crate) fn group_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "20",
            height: "20",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            rect { x: "3", y: "3", width: "7", height: "7", rx: "1" }
            rect { x: "14", y: "3", width: "7", height: "7", rx: "1" }
            rect { x: "3", y: "14", width: "7", height: "7", rx: "1" }
            rect { x: "14", y: "14", width: "7", height: "7", rx: "1" }
        }
    }
}

fn book_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "14",
            height: "14",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "M2 3h6a4 4 0 0 1 4 4v14a3 3 0 0 0-3-3H2z" }
            path { d: "M22 3h-6a4 4 0 0 0-4 4v14a3 3 0 0 1 3-3h7z" }
        }
    }
}
