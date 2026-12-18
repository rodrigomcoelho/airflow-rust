//! Dashboard Deadlines (`pages/Dashboard/Deadlines/*`).
//!
//! Two bordered columns, pending and recently missed. The whole section disappears when both
//! totals are zero and neither query failed (`DashboardDeadlines.tsx:69-78`) — the fixture stack
//! has no deadlines, so the page keeps only the empty wrapper that preserves the VStack gap.

use dioxus::prelude::*;

use airflow_ui_api::dto::dashboard::{Deadline, DeadlineCollection};
use airflow_ui_kit::components::{Time, TruncatedText};

use crate::shell::context::use_shell;
use crate::shell::icons::fi_clock;

#[component]
pub(crate) fn DashboardDeadlines(
    pending: Option<DeadlineCollection>,
    pending_loading: bool,
    pending_error: bool,
    missed: Option<DeadlineCollection>,
    missed_loading: bool,
    missed_error: bool,
    start_date: String,
    end_date: String,
) -> Element {
    let shell = use_shell();
    let now = use_server_cached(|| {
        shell
            .data
            .read()
            .now()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    });
    let has_no_deadlines = !pending_error
        && !missed_error
        && !pending_loading
        && !missed_loading
        && pending.as_ref().map(|data| data.total_entries).unwrap_or(0) == 0
        && missed.as_ref().map(|data| data.total_entries).unwrap_or(0) == 0;
    if has_no_deadlines {
        return rsx! {};
    }
    let pending_path = deadline_path(&[("deadline_time_gte", now.as_str()), ("missed", "false")]);
    let missed_path = deadline_path(&[
        ("deadline_time_gte", start_date.as_str()),
        ("deadline_time_lte", end_date.as_str()),
        ("missed", "true"),
    ]);
    let pending = pending.unwrap_or_default();
    let missed = missed.unwrap_or_default();

    rsx! {
        div { class: "dashboard-deadlines",
            div { class: "dashboard-section-heading",
                {fi_clock(16)}
                h2 { class: "dashboard-section-title", "{shell.t(\"dashboard\", \"deadlines.title\")}" }
            }
            div { class: "dashboard-deadline-columns",
                DeadlineSection {
                    deadlines: pending.deadlines,
                    empty_label: shell.t("dashboard", "deadlines.pending.empty"),
                    loading: pending_loading,
                    show_more_label: shell.t("dashboard", "deadlines.showMore"),
                    show_more_to: pending_path,
                    title: shell.t("dashboard", "deadlines.pending.title"),
                    total_entries: pending.total_entries,
                }
                DeadlineSection {
                    deadlines: missed.deadlines,
                    empty_label: shell.t("dashboard", "deadlines.recentlyMissed.empty"),
                    loading: missed_loading,
                    show_more_label: shell.t("dashboard", "deadlines.showMore"),
                    show_more_to: missed_path,
                    title: shell.t("dashboard", "deadlines.recentlyMissed.title"),
                    total_entries: missed.total_entries,
                }
            }
        }
    }
}

#[component]
fn DeadlineSection(
    deadlines: Vec<Deadline>,
    empty_label: String,
    loading: bool,
    show_more_label: String,
    show_more_to: String,
    title: String,
    total_entries: i64,
) -> Element {
    let has_more = total_entries > deadlines.len() as i64;
    rsx! {
        div { class: "dashboard-deadline-column",
            div { class: "dashboard-deadline-box",
                div { class: "dashboard-deadline-header",
                    h3 { class: "dashboard-deadline-title", "{title}" }
                }
                hr { class: "dashboard-separator dashboard-separator--flush" }
                if loading {
                    div { class: "dashboard-deadline-skeletons", "data-testid": "deadline-section-skeleton",
                        div { class: "dashboard-deadline-skeleton dashboard-deadline-skeleton--wide" }
                        div { class: "dashboard-deadline-skeleton dashboard-deadline-skeleton--narrow" }
                    }
                } else if deadlines.is_empty() {
                    p { class: "dashboard-deadline-empty", "{empty_label}" }
                } else {
                    div { class: "dashboard-deadline-items",
                        for deadline in deadlines {
                            DeadlineItem { deadline }
                        }
                    }
                }
                if has_more {
                    hr { class: "dashboard-separator dashboard-separator--flush" }
                    div { class: "dashboard-deadline-more",
                        a { href: airflow_ui_api::with_base(&show_more_to), "{show_more_label}" }
                    }
                }
            }
        }
    }
}

#[component]
fn DeadlineItem(deadline: Deadline) -> Element {
    let shell = use_shell();
    rsx! {
        div { class: "dashboard-deadline-item",
            div { class: "dashboard-deadline-links",
                // `DeadlineItem.tsx` wraps both links in `TruncatedText` (`Text` → `p`), which is
                // also what separates them into their own innerText paragraphs.
                a { class: "dashboard-deadline-dag", href: airflow_ui_api::with_base(format!("/dags/{}", deadline.dag_id)),
                    TruncatedText { text: deadline.dag_id.clone() }
                }
                a { class: "dashboard-deadline-run", href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}", deadline.dag_id, deadline.dag_run_id)),
                    TruncatedText { text: deadline.dag_run_id.clone() }
                }
            }
            div { class: "dashboard-deadline-time",
                Time {
                    datetime: Some(deadline.deadline_time),
                    timezone: shell.timezone(),
                }
            }
        }
    }
}

fn deadline_path(pairs: &[(&str, &str)]) -> String {
    let mut serializer = form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        serializer.append_pair(key, value);
    }
    format!("/deadlines?{}", serializer.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_deadline_link_matches_the_reference_query() {
        let path = deadline_path(&[
            ("deadline_time_gte", "2026-01-15T12:00:00.000Z"),
            ("missed", "false"),
        ]);
        assert_eq!(
            path,
            "/deadlines?deadline_time_gte=2026-01-15T12%3A00%3A00.000Z&missed=false"
        );
    }
}
