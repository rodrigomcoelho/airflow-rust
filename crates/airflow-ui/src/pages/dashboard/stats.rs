//! The dashboard Stats row (`pages/Dashboard/Stats/Stats.tsx`).
//!
//! Cards in upstream order: Required Actions (pending HITL), Failed Dags, Dag import errors,
//! plugin import errors, Queued Dags (only when non-zero), Running Dags and Active Dags. Each
//! count links to the filtered Dags list, except import errors, which open a modal upstream; the
//! native page links that dialog's contents to `/dags?has_import_errors=true` until the modal is
//! ported with the Dags page.

use dioxus::prelude::*;

use airflow_ui_api::dto::dashboard::DashboardDagStats;
use airflow_ui_kit::components::{BadgeSize, StateBadge};
use airflow_ui_kit::state::{Palette, TaskState};
use airflow_ui_kit::table::format_number;

use crate::shell::context::use_shell;

use super::icons::{
    fi_chevron_left, fi_chevron_right, fi_clipboard, fi_zap, lu_file_warning, lu_plug,
    lu_user_round_pen,
};

/// The `<Stats>` section.
#[component]
pub(crate) fn StatsSection(
    stats: Option<DashboardDagStats>,
    stats_loading: bool,
    hitl_count: Option<i64>,
    hitl_loading: bool,
    import_errors: Option<i64>,
    import_errors_loading: bool,
    plugin_import_errors: Option<i64>,
    plugin_import_errors_loading: bool,
) -> Element {
    let shell = use_shell();
    let failed = stats
        .as_ref()
        .map(|stats| stats.failed_dag_count)
        .unwrap_or(0);
    let queued = stats
        .as_ref()
        .map(|stats| stats.queued_dag_count)
        .unwrap_or(0);
    let running = stats
        .as_ref()
        .map(|stats| stats.running_dag_count)
        .unwrap_or(0);
    let active = stats
        .as_ref()
        .map(|stats| stats.active_dag_count)
        .unwrap_or(0);
    let hitl = hitl_count.unwrap_or(0);
    let dag_import_errors = import_errors.unwrap_or(0);
    let plugin_errors = plugin_import_errors.unwrap_or(0);

    rsx! {
        div { class: "dashboard-stats",
            div { class: "dashboard-section-heading",
                {fi_clipboard("1em")}
                h2 { class: "dashboard-section-title", "{shell.t(\"dashboard\", \"stats.stats\")}" }
            }
            div { class: "dashboard-stats-cards",
                if hitl > 0 {
                    div { class: "dashboard-stats-hitl",
                        StatsCard {
                            palette: Palette::AwaitingInput,
                            state: None,
                            count: hitl,
                            label: shell.t("hitl", "requiredAction_other"),
                            href: "/required_actions?response_received=false",
                            icon: rsx! { {lu_user_round_pen("1em")} },
                            loading: hitl_loading,
                            button_style: true,
                        }
                    }
                }
                StatsCard {
                    palette: Palette::Failed,
                    state: Some(TaskState::Failed),
                    count: failed,
                    label: shell.t("dashboard", "stats.failedDags"),
                    href: "/dags?last_dag_run_state=failed",
                    loading: stats_loading,
                }
                if dag_import_errors > 0 {
                    StatsCard {
                        palette: Palette::Failed,
                        state: None,
                        count: dag_import_errors,
                        label: shell.t_args(
                            "dashboard",
                            "importErrors.dagImportError",
                            &airflow_ui_i18n::TranslateArgs::new().count(dag_import_errors as f64),
                        ),
                        href: "/dags?has_import_errors=true",
                        icon: rsx! { {lu_file_warning("1em")} },
                        loading: import_errors_loading,
                    }
                }
                if plugin_errors > 0 {
                    StatsCard {
                        palette: Palette::Failed,
                        state: None,
                        count: plugin_errors,
                        label: shell.t_args(
                            "admin",
                            "plugins.importError",
                            &airflow_ui_i18n::TranslateArgs::new().count(plugin_errors as f64),
                        ),
                        href: "/plugins",
                        icon: rsx! { {lu_plug("1em")} },
                        loading: plugin_import_errors_loading,
                    }
                }
                if queued > 0 {
                    StatsCard {
                        palette: Palette::Queued,
                        state: Some(TaskState::Queued),
                        count: queued,
                        label: shell.t("dashboard", "stats.queuedDags"),
                        href: "/dags?dag_run_state=queued",
                        loading: stats_loading,
                    }
                }
                StatsCard {
                    palette: Palette::Running,
                    state: Some(TaskState::Running),
                    count: running,
                    label: shell.t("dashboard", "stats.runningDags"),
                    href: "/dags?dag_run_state=running",
                    loading: stats_loading,
                }
                StatsCard {
                    palette: Palette::Active,
                    state: None,
                    count: active,
                    label: shell.t("dashboard", "stats.activeDags"),
                    href: "/dags?scheduling_state=active",
                    icon: rsx! { {fi_zap("1em")} },
                    loading: stats_loading,
                }
            }
        }
    }
}

/// One `StatsCard`: the state pill, the bold label and the chevron inside a bordered row.
#[component]
fn StatsCard(
    palette: Palette,
    #[props(default)] state: Option<TaskState>,
    count: i64,
    label: String,
    href: String,
    #[props(default)] icon: Option<Element>,
    #[props(default)] loading: bool,
    /// The HITL card is a `Box as="button"` upstream, so its text aligns centrally.
    #[props(default)]
    button_style: bool,
) -> Element {
    if loading {
        return rsx! { div { class: "dashboard-stats-skeleton" } };
    }
    let shell = use_shell();
    let count = format_number(count.max(0) as usize);
    let class = if button_style {
        "dashboard-stats-link dashboard-stats-link--button"
    } else {
        "dashboard-stats-link"
    };
    rsx! {
        a { class, href: airflow_ui_api::with_base(&href),
            div { class: "dashboard-stats-card", "data-testid": "stats-card",
                StateBadge {
                    state,
                    palette,
                    size: BadgeSize::Sm,
                    show_icon: state.is_some(),
                    children: rsx! {
                        {icon}
                        "{count}"
                    },
                }
                p { class: "dashboard-stats-label", "{label}" }
                span { class: "dashboard-stats-chevron", aria_hidden: "true",
                    if shell.direction() == airflow_ui_i18n::Direction::Rtl {
                        {fi_chevron_left("16")}
                    } else {
                        {fi_chevron_right("16")}
                    }
                }
            }
        }
    }
}
