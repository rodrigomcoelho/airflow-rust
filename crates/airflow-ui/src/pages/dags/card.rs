//! The Dag card and its cells, ported from `pages/DagsList/{DagCard,DagCardActions,...}.tsx`.
//!
//! The card is the default `/dags` display: a name row with tags and the row actions, then a
//! four-column grid with schedule, latest run, next run and the recent-run sparkline, and a second
//! row with the run-state counts and (when enabled) the recent-task counts.

use std::collections::BTreeMap;

use airflow_ui_api::dto::dags::{
    DagRecentTaskStateCounts, DagRunLight, DagRunStateCounts as DagRunStateCountsDto, DagTag, UiDag,
};
use airflow_ui_api::{QueryKey, QueryParams};
use airflow_ui_kit::{BadgeSize, StateBadge, StateIcon, TaskState, Time, Tooltip};
use chrono::{DateTime, Utc};
use dioxus::prelude::*;

use crate::shell::use_shell;

use super::actions::DagActions;
use super::query::PAGE_NAME;

/// `DagCard.tsx`: the border, header, four-column grid and the two count rows.
#[component]
pub(crate) fn DagCard(
    dag: UiDag,
    run_state_counts: Option<DagRunStateCountsDto>,
    run_state_counts_loading: bool,
    state_count_limit: Option<i64>,
    recent_tasks: Option<DagRecentTaskStateCounts>,
    recent_tasks_loading: bool,
    show_recent_tasks: bool,
    current: QueryParams,
    confirm_pause: bool,
    #[props(default)]
    multi_team: bool,
) -> Element {
    let shell = use_shell();
    let latest_run = dag.latest_dag_runs.first().cloned();
    let schedule_label = shell.t("common", "dagDetails.schedule");
    let latest_label = shell.t("common", "dagDetails.latestRun");
    let next_label = shell.t("common", "dagDetails.nextRun");
    let team_label = shell.t("common", "dagDetails.team");
    let info_columns = if multi_team { 4 } else { 3 };

    rsx! {
        div {
            class: "dags-card",
            "data-testid": "dag-card",
            div { class: "dags-card-header",
                div { class: "dags-card-title-row",
                    Tooltip {
                        content: rsx! { "{dag.description.clone().unwrap_or_default()}" },
                        disabled: dag.description.is_none(),
                        a {
                            class: "dags-link dags-card-title",
                            "data-testid": "dag-id",
                            href: airflow_ui_api::with_base(format!("/dags/{}", dag.dag_id)),
                            "{dag.dag_display_name}"
                        }
                    }
                    DagTags { tags: dag.tags.clone(), current: current.clone() }
                }
                div { class: "dags-card-actions", "data-testid": "dag-card-actions",
                    DagActions { dag: dag.clone(), confirm_pause }
                }
            }
            div { class: "dags-card-grid",
                style: multi_team.then_some(format!(
                    "grid-template-columns:repeat({info_columns}, 1fr) auto"
                )),
                Stat { "data-testid": "schedule", style: "grid-column:1;grid-row:1", label: schedule_label.clone(),
                    Schedule {
                        summary: dag.timetable_summary.clone(),
                        description: dag.timetable_description.clone(),
                    }
                }
                Stat { "data-testid": "latest-run", style: "grid-column:2;grid-row:1", label: latest_label,
                    if let Some(run) = latest_run {
                        a {
                            class: "dags-link",
                            href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}", run.dag_id, run.run_id)),
                            DagRunInfo {
                                run_after: run.run_after.clone(),
                                state: Some(run.state.clone()),
                                logical_date: run.logical_date.clone(),
                                start_date: run.start_date.clone(),
                                end_date: run.end_date.clone(),
                                duration: run.duration,
                            }
                        }
                    }
                }
                Stat { "data-testid": "next-run", style: "grid-column:3;grid-row:1", label: next_label,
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
                }
                if multi_team {
                    Stat { "data-testid": "stat", style: "grid-column:4;grid-row:1", label: team_label,
                        crate::pages::teams::TeamName { team_name: dag.team_name.clone() }
                    }
                }
                div {
                    class: "dags-card-runs",
                    style: format!("grid-column:{};grid-row:1 / 3", info_columns + 1),
                    RecentRuns { runs: dag.latest_dag_runs.clone() }
                }
                div { class: "dags-card-state-counts", style: "grid-column:1 / 3;grid-row:2;align-self:start",
                    DagRunStateCounts {
                        counts: run_state_counts,
                        dag_id: dag.dag_id.clone(),
                        loading: run_state_counts_loading,
                        state_count_limit,
                        compact: false,
                    }
                }
                if show_recent_tasks {
                    div { class: "dags-card-recent-tasks", style: format!("grid-column:3 / {};grid-row:2;align-self:start", info_columns + 1),
                        RecentTaskStateCounts {
                            dag_id: dag.dag_id.clone(),
                            entry: recent_tasks,
                            loading: recent_tasks_loading,
                            compact: false,
                        }
                    }
                }
            }
        }
    }
}

/// `Stat.tsx`: a muted xs heading over a centered value.
#[component]
fn Stat(
    label: String,
    children: Element,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    rsx! {
        div { class: "dags-stat", ..attributes,
            h2 { class: "dags-stat-label", "{label}" }
            div { class: "dags-stat-value", {children} }
        }
    }
}

/// `DagTags.tsx`: up to three tag links; clicking toggles the tag in the list filter.
#[component]
pub(crate) fn DagTags(tags: Vec<DagTag>, current: QueryParams) -> Element {
    if tags.is_empty() {
        return rsx! {};
    }
    let selected: Vec<String> = current
        .get_all(QueryKey::Tags)
        .into_iter()
        .map(str::to_string)
        .collect();
    let max = 3usize;
    let visible = tags.iter().take(max).cloned().collect::<Vec<_>>();
    let remaining = tags.len().saturating_sub(max);
    rsx! {
        div { class: "dags-tags", "data-testid": "limited-items-list",
            {tag_icon(16)}
            div { class: "dags-tags-text",
                for (index, tag) in visible.iter().enumerate() {
                    a {
                        class: if selected.contains(&tag.name) { "dags-link dags-tag dags-tag--selected" } else { "dags-link dags-tag" },
                        href: airflow_ui_api::with_base(tag_url(&current, &tag.name)),
                        "{tag.name}"
                    }
                    if index + 1 < visible.len() || remaining > 0 {
                        span { class: "dags-tag-separator", ", " }
                    }
                }
                if remaining > 0 {
                    span { class: "dags-tags-more", "+{remaining}" }
                }
            }
        }
    }
}

/// `DagTags.tsx:26-46` (`buildTagFilterSearch`).
fn tag_url(current: &QueryParams, tag: &str) -> String {
    let mut next = current.clone();
    let selected: Vec<String> = next
        .get_all(QueryKey::Tags)
        .into_iter()
        .map(str::to_string)
        .collect();
    let tags: Vec<String> = if selected.iter().any(|name| name == tag) {
        selected.into_iter().filter(|name| name != tag).collect()
    } else {
        let mut tags = selected;
        tags.push(tag.to_string());
        tags
    };
    next.remove(QueryKey::Tags);
    next.remove(QueryKey::Offset);
    for name in &tags {
        next.append(QueryKey::Tags, name);
    }
    if tags.is_empty() {
        next.remove(QueryKey::TagsMatchMode);
    }
    let query = next.to_query_string();
    if query.is_empty() {
        PAGE_NAME.to_string()
    } else {
        format!("{PAGE_NAME}?{query}")
    }
}

/// `Schedule.tsx`: the summary with a calendar icon and the timetable description tooltip.
#[component]
pub(crate) fn Schedule(summary: Option<String>, description: Option<String>) -> Element {
    let Some(summary) = summary.filter(|summary| !summary.is_empty()) else {
        return rsx! {};
    };
    if summary == "Asset" {
        // Asset schedules render `AssetSchedule` upstream; the fixture and this unit's data have
        // no asset expressions, so the summary is the faithful fallback until RT-22/23 land.
        return rsx! {
            span { class: "dags-schedule", "{summary}" }
        };
    }
    rsx! {
        p {
            class: "dags-schedule-inner",
            title: description.unwrap_or_default(),
            {calendar_icon(14)}
            " {summary}"
        }
    }
}

/// `DagRunInfo.tsx`: the run-after timestamp plus a state badge, with the run detail tooltip.
#[component]
pub(crate) fn DagRunInfo(
    run_after: String,
    #[props(default)] state: Option<String>,
    #[props(default)] logical_date: Option<String>,
    #[props(default)] start_date: Option<String>,
    #[props(default)] end_date: Option<String>,
    #[props(default)] duration: Option<f64>,
) -> Element {
    let shell = use_shell();
    let state_label = state
        .as_ref()
        .map(|state| shell.t("common", &format!("states.{state}")))
        .unwrap_or_default();
    let duration_label = duration
        .and_then(|duration| airflow_ui_kit::render_duration(Some(duration), &shell.language()))
        .unwrap_or_default();
    let tooltip = rsx! {
        div { class: "dags-run-tooltip",
            if state.is_some() {
                div { "{shell.t(\"common\", \"state\")}: {state_label}" }
                if let Some(logical_date) = logical_date.clone() {
                    div { "{shell.t(\"common\", \"logicalDate\")}: " Time { datetime: logical_date } }
                }
                if let Some(start_date) = start_date.clone() {
                    div { "{shell.t(\"common\", \"startDate\")}: " Time { datetime: start_date } }
                }
                if let Some(end_date) = end_date.clone() {
                    div { "{shell.t(\"common\", \"endDate\")}: " Time { datetime: end_date } }
                }
                if !duration_label.is_empty() {
                    div { "{shell.t(\"common\", \"duration\")}: {duration_label}" }
                }
            } else {
                div { "{shell.t(\"common\", \"dagDetails.nextRun\")}: {run_after.clone()}" }
            }
        }
    };
    rsx! {
        Tooltip { content: tooltip,
            span { class: "dags-run-info",
                span { class: "dags-run-time",
                    Time { datetime: run_after, show_tooltip: false }
                }
                if let Some(state) = state {
                    StateBadge {
                        state: TaskState::from_api(&state),
                        size: BadgeSize::Sm,
                        attributes: vec![Attribute::new("aria-label", state.clone(), None, false)],
                    }
                }
            }
        }
    }
}

/// `DrainingBadge.tsx`: the badge that opens the drain/pause actions.
#[component]
pub(crate) fn DrainingBadge(dag_id: String) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let label = shell.t("dags", "draining.label");
    rsx! {
        div { class: "dags-draining",
            button {
                r#type: "button",
                class: "dags-draining-badge",
                "data-testid": "draining-badge",
                aria_expanded: open(),
                title: shell.t("dags", "draining.badgeTooltip"),
                onclick: move |_| open.set(!open()),
                {hourglass_icon(14)}
                "{label}"
            }
            if open() {
                div { class: "dags-draining-popover",
                    p { class: "dags-draining-message", "{shell.t(\"dags\", \"schedulingBanner.message\")} " }
                    span { class: "dags-draining-dag", "{dag_id}" }
                }
            }
        }
    }
}

/// `DagRunStateCounts.tsx`: four clickable badges, zero-filled and capped with `+`.
#[component]
pub(crate) fn DagRunStateCounts(
    counts: Option<DagRunStateCountsDto>,
    dag_id: String,
    loading: bool,
    state_count_limit: Option<i64>,
    compact: bool,
) -> Element {
    let shell = use_shell();
    if loading || counts.is_none() {
        return rsx! {
            div {
                class: "dags-state-counts",
                "data-testid": "run-state-counts-loading-{dag_id}",
                aria_label: shell.t("dags", "runStateCounts.loading"),
                for _ in 0..4 {
                    span { class: "dags-count-skeleton" }
                }
            }
        };
    }
    let counts = counts.unwrap();
    rsx! {
        div { class: "dags-state-counts", "data-testid": "run-state-counts-{dag_id}",
            for (state, count) in [
                ("success", counts.success),
                ("failed", counts.failed),
                ("running", counts.running),
                ("queued", counts.queued),
            ] {
                {
                    let capped = state_count_limit.is_some_and(|limit| count >= limit);
                    let formatted = format!("{}{}", airflow_ui_kit::format_number(count.max(0) as usize), if capped { "+" } else { "" });
                    let label = shell.t_args(
                        "dags",
                        "runStateCounts.tooltip",
                        &airflow_ui_i18n::TranslateArgs::new()
                            .var("formattedCount", &formatted)
                            .var("state", &shell.t("common", &format!("states.{state}"))),
                    );
                    rsx! {
                        a {
                            class: "dags-state-count",
                            href: airflow_ui_api::with_base(format!("/dags/{dag_id}/runs?state={state}")),
                            aria_label: label,
                            "data-testid": "run-state-count-{state}-{dag_id}",
                            StateBadge {
                                state: TaskState::from_api(state),
                                size: if compact { BadgeSize::Xs } else { BadgeSize::Sm },
                                attributes: vec![Attribute::new("data-dags-zero", (count == 0).to_string(), None, false)],
                                "{formatted}"
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `RecentRuns.tsx`: the duration sparkline of the latest runs.
#[component]
fn RecentRuns(runs: Vec<DagRunLight>) -> Element {
    if runs.is_empty() {
        return rsx! {};
    }
    let max = runs
        .iter()
        .filter_map(|run| run.duration)
        .fold(0.0f64, f64::max);
    rsx! {
        div { class: "dags-recent-runs",
            for run in runs {
                {
                    let height = run
                        .duration
                        .map(|duration| if max > 0.0 { (duration / max) * 65.0 } else { 1.0 })
                        .unwrap_or(1.0);
                    let color = format!("var(--chakra-colors-{}-solid)", run.state);
                    rsx! {
                        a {
                            class: "dags-recent-run",
                            "data-testid": "recent-run",
                            href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}/", run.dag_id, run.run_id)),
                            div {
                                class: "dags-recent-run-bar",
                                style: "height:{height}px;background:{color}",
                                StateIcon { state: TaskState::from_api(&run.state) }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `RecentTaskStateCounts.tsx`: one badge per task state present in the counted runs.
#[component]
pub(crate) fn RecentTaskStateCounts(
    dag_id: String,
    entry: Option<DagRecentTaskStateCounts>,
    loading: bool,
    compact: bool,
) -> Element {
    let shell = use_shell();
    if loading {
        return rsx! {
            div {
                class: "dags-recent-task-counts",
                "data-testid": "recent-task-state-counts-loading-{dag_id}",
                aria_label: shell.t("dags", "recentTaskStateCounts.loading"),
                for index in 0..3 {
                    span { key: "{index}", class: "dags-count-skeleton" }
                }
            }
        };
    }
    let Some(entry) = entry else {
        return rsx! {};
    };
    let states = sort_state_entries(&entry.state_counts);
    let run_ids = entry.run_ids.join("|");
    rsx! {
        div { class: "dags-recent-task-counts", "data-testid": "recent-task-state-counts-{dag_id}",
            for (state, count) in states {
                {
                    let filter = if state == "no_status" { "none".to_string() } else { state.clone() };
                    let label = shell.t_args(
                        "dags",
                        "recentTaskStateCounts.tooltip",
                        &airflow_ui_i18n::TranslateArgs::new()
                            .var("formattedCount", &count.to_string())
                            .var("state", &shell.t("common", &format!("states.{state}"))),
                    );
                    rsx! {
                        a {
                            class: "dags-recent-task-count",
                            href: airflow_ui_api::with_base(format!("/task_instances?dag_id_pattern={dag_id}&run_id_pattern={run_ids}&task_state={filter}")),
                            aria_label: label,
                            "data-testid": "recent-task-state-count-{state}-{dag_id}",
                            StateBadge {
                                state: if state == "no_status" { None } else { TaskState::from_api(&state) },
                                size: if compact { BadgeSize::Xs } else { BadgeSize::Sm },
                                "{count}"
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `sortStateEntries` (`utils/stateUtils.ts:33-56`).
pub(crate) fn sort_state_entries(counts: &BTreeMap<String, i64>) -> Vec<(String, i64)> {
    const PRIORITY: [&str; 13] = [
        "failed",
        "upstream_failed",
        "up_for_retry",
        "up_for_reschedule",
        "running",
        "restarting",
        "deferred",
        "awaiting_input",
        "queued",
        "scheduled",
        "success",
        "skipped",
        "removed",
    ];
    let priority = |state: &str| {
        PRIORITY
            .iter()
            .position(|known| *known == state)
            .unwrap_or(PRIORITY.len())
    };
    let mut entries: Vec<(String, i64)> = counts
        .iter()
        .filter(|(_, count)| **count > 0)
        .map(|(state, count)| (state.clone(), *count))
        .collect();
    entries.sort_by_key(|(state, _)| priority(state));
    entries
}

/// `formatElapsed` in a compact form for the tooltip.
#[allow(dead_code)]
fn elapsed(start: Option<&str>, end: Option<&str>) -> Option<f64> {
    let start = DateTime::parse_from_rfc3339(start?).ok()?;
    let end = DateTime::parse_from_rfc3339(end?).ok()?;
    Some((end.with_timezone(&Utc) - start.with_timezone(&Utc)).num_milliseconds() as f64 / 1000.0)
}

fn tag_icon(size: u32) -> Element {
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
            "data-testid": "dag-tag",
            path { d: "M20.59 13.41l-7.17 7.17a2 2 0 0 1-2.83 0L2 12V2h10l8.59 8.59a2 2 0 0 1 0 2.82z" }
            line { x1: "7", y1: "7", x2: "7.01", y2: "7" }
        }
    }
}

fn calendar_icon(size: u32) -> Element {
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
            rect { x: "3", y: "4", width: "18", height: "18", rx: "2", ry: "2" }
            line { x1: "16", y1: "2", x2: "16", y2: "6" }
            line { x1: "8", y1: "2", x2: "8", y2: "6" }
            line { x1: "3", y1: "10", x2: "21", y2: "10" }
        }
    }
}

fn hourglass_icon(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path { d: "M6 2v6h.01L6 8.01 10 12l-4 4 .01.01H6V22h12v-5.99h-.01L18 16l-4-4 4-3.99-.01-.01H18V2zm10 14.5V20H8v-3.5l4-4zm-4-5-4-4V4h8v3.5z" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_entries_follow_the_upstream_priority() {
        let counts = BTreeMap::from([
            ("success".to_string(), 1),
            ("scheduled".to_string(), 4),
            ("running".to_string(), 3),
            ("failed".to_string(), 2),
            ("removed".to_string(), 0),
        ]);
        let entries = sort_state_entries(&counts);
        let states: Vec<&str> = entries.iter().map(|(state, _)| state.as_str()).collect();
        assert_eq!(states, ["failed", "running", "scheduled", "success"]);
    }

    #[test]
    fn tag_links_toggle_the_filter_and_keep_other_params() {
        let current = QueryParams::parse("offset=2&tags=fixture&name_pattern=ui");
        let added = tag_url(&current, "ui-parity");
        assert!(added.contains("name_pattern=ui"), "{added}");
        assert!(added.contains("tags=fixture"), "{added}");
        assert!(added.contains("tags=ui-parity"), "{added}");
        assert!(!added.contains("offset"), "{added}");

        let removed = tag_url(&QueryParams::parse("tags=fixture"), "fixture");
        assert_eq!(removed, "/dags");
    }
}
