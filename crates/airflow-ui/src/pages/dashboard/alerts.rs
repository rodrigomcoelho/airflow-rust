//! Dashboard alerts (`pages/Dashboard/AlertContent.tsx`, `Dashboard.tsx:50-116`).
//!
//! `[api] dashboard_alert` entries (or `DASHBOARD_UIALERTS`) render as status alerts above the
//! welcome heading. The first alert is always visible; the rest collapse behind the same
//! Show-more control, which is ported here as a native button. The 120 px markdown clamp and its
//! resize measurement are client-only; a long alert is clamped by CSS and exposes See more/See
//! less when it overflows.

use dioxus::prelude::*;

use airflow_ui_widgets::markdown::Markdown;

use crate::data::config::UiAlert;

use crate::shell::context::use_shell;

#[component]
pub(crate) fn DashboardAlerts(alerts: Vec<UiAlert>) -> Element {
    let shell = use_shell();
    if alerts.is_empty() {
        return rsx! {};
    }
    let mut collapsed = use_signal(|| false);
    let rest = alerts.len().saturating_sub(1);
    let first = alerts.first().cloned();
    let more = alerts.iter().skip(1).cloned().collect::<Vec<_>>();

    rsx! {
        style { dangerous_inner_html: airflow_ui_widgets::markdown::MARKDOWN_CSS }
        div { class: "dashboard-alerts", "data-testid": "dashboard-alerts",
            if let Some(alert) = first {
                AlertContent { alert }
            }
            if !collapsed() {
                for alert in more {
                    AlertContent { alert }
                }
            }
            if rest > 0 {
                div { class: "dashboard-alerts-controls",
                    if collapsed() {
                        button {
                            r#type: "button",
                            class: "dashboard-alerts-more",
                            onclick: move |_| collapsed.set(false),
                            {shell.t_args(
                                "dashboard",
                                "alerts.showMoreAlerts",
                                &airflow_ui_i18n::TranslateArgs::new().count(rest as f64),
                            )}
                        }
                    }
                    button {
                        r#type: "button",
                        class: "dashboard-alerts-toggle",
                        // `Dashboard.tsx:99-101`: upstream hardcodes these aria labels.
                        aria_label: if collapsed() { "Show more alerts" } else { "Show fewer alerts" },
                        onclick: move |_| collapsed.toggle(),
                        "⌄"
                    }
                }
            }
        }
    }
}

#[component]
fn AlertContent(alert: UiAlert) -> Element {
    let shell = use_shell();
    let mut local_expanded = use_signal(|| false);
    let class = format!("dashboard-alert dashboard-alert--{}", alert.category);
    rsx! {
        div { class: "{class}", role: "alert",
            div {
                class: if local_expanded() {
                    "dashboard-alert-content"
                } else {
                    "dashboard-alert-content dashboard-alert-content--clamped"
                },
                "data-testid": "dashboard-alert-content",
                Markdown { source: alert.text }
            }
            button {
                r#type: "button",
                class: "dashboard-alert-see-more",
                onclick: move |_| local_expanded.toggle(),
                if local_expanded() {
                    "{shell.t(\"dashboard\", \"alerts.seeLessContext\")}"
                } else {
                    "{shell.t(\"dashboard\", \"alerts.seeMoreContext\")}"
                }
            }
        }
    }
}
