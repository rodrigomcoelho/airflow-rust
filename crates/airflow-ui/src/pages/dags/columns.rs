//! Table columns for `/dags` (`pages/DagsList/DagsListColumns.tsx`).
//!
//! The table lists the same rows as the cards. Selection is the DataTable's built-in leading
//! checkbox column; the next column is the pause switch, then the sortable name/schedule/run
//! columns and the per-row actions.

use airflow_ui_api::QueryParams;
use airflow_ui_api::dto::dags::{
    DagRecentTaskStateCounts, DagRunStateCounts as DagRunStateCountsDto, UiDag,
};
use airflow_ui_kit::table::{DataTableColumn, DataTableRow};
use dioxus::prelude::*;

use crate::shell::use_shell;

use super::actions::{DeleteButton, FavoriteButton, NeedsReviewBadge, PauseToggle, TriggerButton};
use super::card::{
    DagRunInfo, DagRunStateCounts, DagTags, DrainingBadge, RecentTaskStateCounts, Schedule,
};

/// `createColumns(...)`; `multi_team` and `show_recent_tasks` decide the optional columns.
pub(crate) fn columns(multi_team: bool, show_recent_tasks: bool) -> Vec<DataTableColumn> {
    let shell = use_shell();
    let mut columns = vec![
        DataTableColumn::new("is_paused", rsx! {})
            .not_sortable()
            .not_hideable()
            .skeleton_width(10),
        DataTableColumn::text("dag_display_name", shell.t("common", "dagId")),
        DataTableColumn::text(
            "timetable_description",
            shell.t("common", "dagDetails.schedule"),
        )
        .not_sortable(),
        DataTableColumn::text("next_dagrun", shell.t("common", "dagDetails.nextRun")),
        DataTableColumn::text(
            "last_run_run_after",
            shell.t("common", "dagDetails.latestRun"),
        ),
        DataTableColumn::text("run_state_counts", shell.t("dags", "runStateCounts.label"))
            .not_sortable(),
    ];
    if show_recent_tasks {
        columns.push(
            DataTableColumn::new("recent_task_state_counts", recent_tasks_header()).not_sortable(),
        );
    }
    columns
        .push(DataTableColumn::text("tags", shell.t("common", "dagDetails.tags")).not_sortable());
    if multi_team {
        columns.push(
            DataTableColumn::text("team_name", shell.t("common", "dagDetails.team")).not_sortable(),
        );
    }
    columns.extend([
        DataTableColumn::new("pending_actions", rsx! {})
            .not_sortable()
            .not_hideable(),
        DataTableColumn::new("trigger", rsx! {})
            .not_sortable()
            .not_hideable(),
        DataTableColumn::new("favourite", rsx! {})
            .not_sortable()
            .not_hideable(),
        DataTableColumn::new("delete", rsx! {})
            .not_sortable()
            .not_hideable(),
    ]);
    columns
}

/// The `RecentTaskStateCountsHeader` label with its info icon.
fn recent_tasks_header() -> Element {
    let shell = use_shell();
    rsx! {
        span { class: "dags-column-header",
            "{shell.t(\"dags\", \"recentTaskStateCounts.label\")}"
            span {
                class: "dags-column-info",
                "data-testid": "recent-task-state-counts-info",
                title: shell.t("dags", "recentTaskStateCounts.description"),
                {info_icon(14)}
            }
        }
    }
}

/// One row: the cells align with [`columns`] after the DataTable's selection column.
#[allow(clippy::too_many_arguments)]
pub(crate) fn row(
    dag: UiDag,
    run_state_counts: Option<DagRunStateCountsDto>,
    run_state_counts_loading: bool,
    state_count_limit: Option<i64>,
    recent_tasks: Option<DagRecentTaskStateCounts>,
    recent_tasks_loading: bool,
    show_recent_tasks: bool,
    multi_team: bool,
    confirm_pause: bool,
    current: QueryParams,
) -> DataTableRow {
    let manual_allowed = dag
        .allowed_run_types
        .as_ref()
        .is_none_or(|types| types.iter().any(|kind| kind == "manual"));
    let latest = dag.latest_dag_runs.first().cloned();
    let mut cells = vec![
        rsx! {
            PauseToggle {
                dag_id: dag.dag_id.clone(),
                display_name: dag.dag_display_name.clone(),
                scheduling_state: dag.scheduling_state.clone(),
                has_unfinished_runs: Some(dag.has_unfinished_runs),
                confirm: confirm_pause,
            }
        },
        rsx! {
            a {
                class: "dags-link dags-name-cell",
                href: airflow_ui_api::with_base(format!("/dags/{}", dag.dag_id)),
                "{dag.dag_display_name}"
            }
        },
        rsx! {
            Schedule {
                summary: dag.timetable_summary.clone(),
                description: dag.timetable_description.clone(),
            }
        },
        rsx! {
            if !dag.is_paused {
                if dag.scheduling_state == "draining" {
                    DrainingBadge { dag_id: dag.dag_id.clone() }
                } else if let Some(run_after) = dag.next_dagrun_run_after.clone() {
                    DagRunInfo {
                        run_after,
                        state: None,
                        logical_date: dag.next_dagrun_logical_date.clone(),
                        start_date: None,
                        end_date: None,
                        duration: None,
                    }
                }
            }
        },
        rsx! {
            if let Some(run) = latest {
                a {
                    class: "dags-link",
                    href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}", run.dag_id, run.run_id)),
                    DagRunInfo {
                        run_after: run.run_after,
                        state: Some(run.state),
                        logical_date: run.logical_date,
                        start_date: run.start_date,
                        end_date: run.end_date,
                        duration: run.duration,
                    }
                }
            }
        },
        rsx! {
            DagRunStateCounts {
                counts: run_state_counts,
                dag_id: dag.dag_id.clone(),
                loading: run_state_counts_loading,
                state_count_limit,
                compact: true,
            }
        },
    ];
    if show_recent_tasks {
        cells.push(rsx! {
            RecentTaskStateCounts {
                dag_id: dag.dag_id.clone(),
                entry: recent_tasks,
                loading: recent_tasks_loading,
                compact: true,
            }
        });
    }
    cells.push(rsx! { DagTags { tags: dag.tags.clone(), current: current.clone() } });
    if multi_team {
        cells.push(rsx! {
            if let Some(team) = dag.team_name.clone() {
                a { class: "dags-link", href: airflow_ui_api::with_base(format!("/dags?teams={team}")), "{team}" }
            }
        });
    }
    cells.extend([
        rsx! {
            if !dag.pending_actions.is_empty() {
                NeedsReviewBadge { count: dag.pending_actions.len() }
            }
        },
        rsx! {
            TriggerButton {
                dag_id: dag.dag_id.clone(),
                display_name: dag.dag_display_name.clone(),
                disabled: !manual_allowed,
            }
        },
        rsx! {
            FavoriteButton { dag_id: dag.dag_id.clone(), is_favorite: dag.is_favorite }
        },
        rsx! {
            DeleteButton {
                dag_id: dag.dag_id.clone(),
                display_name: dag.dag_display_name.clone(),
            }
        },
    ]);
    DataTableRow::new(dag.dag_id.clone(), cells)
}

fn info_icon(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            circle { cx: "12", cy: "12", r: "10" }
            line { x1: "12", y1: "16", x2: "12", y2: "12" }
            line { x1: "12", y1: "8", x2: "12.01", y2: "8" }
        }
    }
}
