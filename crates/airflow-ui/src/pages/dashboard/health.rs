//! The dashboard Health badges (`pages/Dashboard/Health/*`).
//!
//! `detailed_status` wins over the legacy `status` for scheduler/triggerer/dag processor, exactly
//! like `Health.tsx:83-125`; `degraded` maps to the yellow retry palette, `healthy` to success and
//! `down`/`unhealthy` to failed (`healthStatus.ts`). The instance popover renders only when the
//! endpoint lists replicas, which it does not for an idle fixture stack.

use dioxus::prelude::*;

use airflow_ui_api::dto::dashboard::HealthResponse;
use airflow_ui_kit::components::{BadgeSize, StateBadge};
use airflow_ui_kit::state::TaskState;

use crate::shell::context::use_shell;

use super::icons::md_health;

pub(crate) fn health_state(status: Option<&str>) -> Option<TaskState> {
    match status {
        Some("degraded") => Some(TaskState::UpForRetry),
        Some("healthy") => Some(TaskState::Success),
        Some("down" | "unhealthy") => Some(TaskState::Failed),
        _ => None,
    }
}

pub(crate) fn health_label_key(status: Option<&str>) -> &'static str {
    match status {
        Some("degraded") => "health.degraded",
        Some("healthy") => "health.healthy",
        Some("down") => "health.down",
        Some("unhealthy") => "health.unhealthy",
        _ => "health.unknownStatus",
    }
}

#[component]
pub(crate) fn HealthSection(data: Option<HealthResponse>, loading: bool) -> Element {
    let shell = use_shell();
    let metadatabase_status = data.as_ref().map(|data| data.metadatabase.status.as_str());
    let scheduler_status = data.as_ref().map(|data| {
        data.scheduler
            .detailed_status
            .as_deref()
            .unwrap_or(data.scheduler.status.as_str())
    });
    let triggerer_status = data.as_ref().map(|data| {
        data.triggerer
            .detailed_status
            .as_deref()
            .unwrap_or(data.triggerer.status.as_str())
    });
    let dag_processor_status = data.as_ref().map(|data| {
        data.dag_processor
            .detailed_status
            .as_deref()
            .unwrap_or(data.dag_processor.status.as_str())
    });

    rsx! {
        div { class: "dashboard-health",
            div { class: "dashboard-health-heading",
                {md_health("1em")}
                h2 { class: "dashboard-section-title", "{shell.t(\"dashboard\", \"health.health\")}" }
            }
            div { class: "dashboard-health-badges",
                {health_badge(loading, metadatabase_status, shell.t("dashboard", "health.metaDatabase"))}
                {health_badge(loading, scheduler_status, shell.t("dashboard", "health.scheduler"))}
                {health_badge(loading, triggerer_status, shell.t("dashboard", "health.triggerer"))}
                {health_badge(loading, dag_processor_status, shell.t("dashboard", "health.dagProcessor"))}
            }
        }
    }
}

/// `HealthBadge` without a replica list: a 28 px state pill; the status text is the native
/// tooltip until the Chakra popover lands.
fn health_badge(loading: bool, status: Option<&str>, title: String) -> Element {
    if loading {
        return rsx! { div { class: "dashboard-health-skeleton" } };
    }
    let shell = use_shell();
    let status_text = shell.t("dashboard", health_label_key(status));
    rsx! {
        StateBadge {
            state: health_state(status),
            size: BadgeSize::Lg,
            show_icon: false,
            title: "{title} — {status_text}",
            "{title}"
        }
    }
}
