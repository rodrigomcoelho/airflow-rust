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

/// The task icon (`pages/Task/Header.tsx`, a bespoke commit-node glyph).
pub(crate) fn task_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "20",
            height: "20",
            view_box: "0 0 16 16",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            g {
                path { d: "m7.99967 10.6666c1.47276 0 2.66663-1.19392 2.66663-2.66668s-1.19387-2.66667-2.66663-2.66667c-1.47275 0-2.66666 1.19391-2.66666 2.66667s1.19391 2.66668 2.66666 2.66668z" }
                path { d: "m.700195 8h3.966665" }
                path { d: "m11.3398 8h3.9667" }
            }
        }
    }
}

/// The task-group icon (`pages/TaskGroup/Header.tsx`, viewBox 1024).
pub(crate) fn group_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "20",
            height: "20",
            view_box: "0 0 1024 1024",
            fill: "currentColor",
            stroke: "currentColor",
            stroke_width: "0",
            path {
                d: "M912 820.1V203.9c28-9.9 48-36.6 48-67.9 0-39.8-32.2-72-72-72-31.3 0-58 20-67.9 48H203.9C194 84 167.3 64 136 64c-39.8 0-72 32.2-72 72 0 31.3 20 58 48 67.9v616.2C84 830 64 856.7 64 888c0 39.8 32.2 72 72 72 31.3 0 58-20 67.9-48h616.2c9.9 28 36.6 48 67.9 48 39.8 0 72-32.2 72-72 0-31.3-20-58-48-67.9zM888 112c13.3 0 24 10.7 24 24s-10.7 24-24 24-24-10.7-24-24 10.7-24 24-24zM136 912c-13.3 0-24-10.7-24-24s10.7-24 24-24 24 10.7 24 24-10.7 24-24 24z m0-752c-13.3 0-24-10.7-24-24s10.7-24 24-24 24 10.7 24 24-10.7 24-24 24z m704 680H184V184h656v656z m48 72c-13.3 0-24-10.7-24-24s10.7-24 24-24 24 10.7 24 24-10.7 24-24 24z",
            }
            path {
                d: "M288 474h448c8.8 0 16-7.2 16-16V282c0-8.8-7.2-16-16-16H288c-8.8 0-16 7.2-16 16v176c0 8.8 7.2 16 16 16z m56-136h336v64H344v-64zM288 758h448c8.8 0 16-7.2 16-16V566c0-8.8-7.2-16-16-16H288c-8.8 0-16 7.2-16 16v176c0 8.8 7.2 16 16 16z m56-136h336v64H344v-64z",
            }
        }
    }
}

fn book_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_and_group_icons_use_the_reference_glyphs() {
        let task = dioxus_ssr::render_element(rsx! { {task_icon()} });
        assert!(task.contains("viewBox=\"0 0 16 16\""));
        assert!(task.contains("m7.99967 10.6666"));
        let group = dioxus_ssr::render_element(rsx! { {group_icon()} });
        assert!(group.contains("viewBox=\"0 0 1024 1024\""));
        assert!(group.contains("M912 820.1V203.9"));
    }
}
