//! RT-12: the Dag run Details tab.
//!
//! Ports `pages/Run/Details.tsx` (Apache Airflow 3.4.0): a striped key/value table with the same
//! conditional rows (conf only when non-empty, Team with `core.multi_team` on, partition date only
//! when set, bundle version only when set, expected duration only when the Dag has completed runs)
//! and the `dag-run-state` test id.
//!
//! Stand-ins: the conf and per-version tables render as pretty-printed JSON/code instead of the
//! reference's collapsible JSON tree; the clipboard uses `navigator.clipboard` after hydration.

use dioxus::prelude::*;
use serde_json::Value;

use airflow_ui_api::dto::runs::{DagRunResponse, DagVersionResponse};
use airflow_ui_kit::{RunTypeIcon, StateBadge, TaskState, Time, render_duration};

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::run as run_api;
use crate::shell::use_shell;

/// The details table; the run may still be loading.
#[component]
pub(crate) fn RunDetailsTable(
    dag_id: String,
    run_id: String,
    #[props(default)] run: Option<DagRunResponse>,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let language = shell.language();
    let stats_query = use_query(
        run_api::dag_run_stats_key(&dag_id, &run_id),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                async move {
                    run_api::dag_run_stats(dag_id, run_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let stats = stats_query.data.clone().and_then(|stats| stats.duration);
    let Some(run) = run else {
        return rsx! {};
    };

    let state_label = run
        .state
        .as_deref()
        .map(|state| shell.t("common", &format!("states.{state}")))
        .unwrap_or_else(|| shell.t("common", "states.none"));
    let run_type = shell.t("common", &format!("runTypes.{}", run.run_type));
    let parsed_type = airflow_ui_kit::RunType::from_api(&run.run_type);
    let conf = run
        .conf
        .clone()
        .filter(|conf| conf.as_object().is_some_and(|object| !object.is_empty()));
    let duration = super::header::format_elapsed(&run, shell.data.read().now(), &language);

    let time = |value: Option<String>| -> Element {
        rsx! { Time { datetime: value, timezone: timezone.clone() } }
    };

    rsx! {
        table { class: "run-details-table",
            tbody {
                Row { label: shell.t("common", "dagRun.conf"),
                    if let Some(conf) = conf {
                        JsonField { value: conf }
                    }
                }
                Row {
                    cell_test_id: "dag-run-state",
                    label: shell.t("common", "state"),
                    div { class: "run-details-state",
                        // Details.tsx renders the badge icon-only and the label beside it.
                        StateBadge { state: run.state.as_deref().and_then(TaskState::from_api) }
                        "{state_label}"
                    }
                }
                Row { label: shell.t("common", "runId"),
                    div { class: "run-details-id",
                        "{run.dag_run_id}"
                        CopyButton { value: run.dag_run_id.clone() }
                    }
                }
                Row { label: shell.t("common", "dagRun.runType"),
                    div { class: "run-details-run-type",
                        RunTypeIcon { run_type: parsed_type }
                        p { "{run_type}" }
                    }
                }
                if multi_team && let Some(team) = run.team_name.clone() {
                    Row { label: shell.t("common", "dagDetails.team"),
                        crate::pages::teams::TeamName { team_name: Some(team) }
                    }
                }
                Row { label: shell.t("common", "duration"),
                    "{duration}"
                }
                if let Some(stats) = stats {
                    Row { label: shell.t("common", "dagRun.expectedDuration"),
                        div { class: "run-details-stats",
                            p { "{shell.t(\"common\", \"dagRun.durationStats.mean\")}: {render_duration(Some(stats.mean), &language).unwrap_or_default()}" }
                            if let Some(mode) = stats.mode {
                                p { "{shell.t(\"common\", \"dagRun.durationStats.mode\")}: {render_duration(Some(mode), &language).unwrap_or_default()}" }
                            }
                            p { "P50: {render_duration(Some(stats.p50), &language).unwrap_or_default()}" }
                            p { "P90: {render_duration(Some(stats.p90), &language).unwrap_or_default()}" }
                            p { "P95: {render_duration(Some(stats.p95), &language).unwrap_or_default()}" }
                            p { "P99: {render_duration(Some(stats.p99), &language).unwrap_or_default()}" }
                        }
                    }
                }
                Row { label: shell.t("common", "dagRun.lastSchedulingDecision"),
                    {time(run.last_scheduling_decision.clone())}
                }
                Row { label: shell.t("common", "dagRun.queuedAt"),
                    {time(run.queued_at.clone())}
                }
                Row { label: shell.t("common", "startDate"),
                    {time(run.start_date.clone())}
                }
                Row { label: shell.t("common", "endDate"),
                    {time(run.end_date.clone())}
                }
                Row { label: shell.t("common", "dagRun.dataIntervalStart"),
                    {time(run.data_interval_start.clone())}
                }
                Row { label: shell.t("common", "dagRun.dataIntervalEnd"),
                    {time(run.data_interval_end.clone())}
                }
                if let Some(partition_date) = run.partition_date.clone() {
                    Row { label: shell.t("common", "dagRun.partitionDate"),
                        {time(Some(partition_date))}
                    }
                }
                Row { label: shell.t("common", "dagRun.triggeredBy"),
                    "{run.triggered_by.clone().unwrap_or_default()}"
                }
                Row { label: shell.t("common", "dagRun.triggeringUser"),
                    "{run.triggering_user_name.clone().unwrap_or_default()}"
                }
                if let Some(bundle_version) = run.bundle_version.clone() {
                    Row { label: shell.t("components", "versionDetails.bundleVersion"),
                        "{bundle_version}"
                    }
                }
                Row { label: shell.t("common", "dagRun.dagVersions"),
                    div { class: "run-details-versions",
                        for version in run.dag_versions.clone() {
                            VersionDetails { version }
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn Row(
    label: String,
    #[props(default)] cell_test_id: Option<String>,
    children: Element,
) -> Element {
    rsx! {
        tr {
            td { class: "run-details-label", "{label}" }
            td { "data-testid": cell_test_id, {children} }
        }
    }
}

#[component]
fn VersionDetails(version: DagVersionResponse) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    rsx! {
        table { class: "run-details-version", "data-testid": "dag-version-details",
            tbody {
                Row { label: shell.t("components", "versionDetails.versionId"), "{version.id}" }
                Row { label: shell.t("components", "versionDetails.bundleName"),
                    "{version.bundle_name.clone().unwrap_or_default()}"
                }
                if let Some(bundle_version) = version.bundle_version.clone() {
                    Row { label: shell.t("components", "versionDetails.bundleVersion"), "{bundle_version}" }
                }
                if let Some(bundle_url) = version.bundle_url.clone() {
                    Row { label: shell.t("components", "versionDetails.bundleLink"),
                        a { href: bundle_url.clone(), "{bundle_url}" }
                    }
                }
                Row { label: shell.t("components", "versionDetails.createdAt"),
                    Time { datetime: version.created_at.clone(), timezone: timezone.clone() }
                }
            }
        }
    }
}

#[component]
fn CopyButton(value: String) -> Element {
    let shell = use_shell();
    let label = shell.t("components", "clipboard.copy");
    rsx! {
        div { class: "run-details-copy-root",
            button {
                r#type: "button",
                class: "run-details-copy",
                title: label.clone(),
                aria_label: label.clone(),
                onclick: move |_| copy_to_clipboard(&value),
                {clipboard_icon()}
                span { class: "run-details-copy__label", "{label}" }
            }
        }
    }
}

fn copy_to_clipboard(value: &str) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let value = serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string());
        let _ = dioxus::document::eval(&format!(
            "if (navigator.clipboard) {{ navigator.clipboard.writeText({value}); }}"
        ));
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    {
        let _ = value;
    }
}

/// `RenderedJsonField`'s expanded form: pretty-printed JSON with a copy button.
#[component]
fn JsonField(value: Value) -> Element {
    let shell = use_shell();
    let rendered = serde_json::to_string_pretty(&value).unwrap_or_default();
    let copy_label = shell.t("components", "clipboard.copy");
    rsx! {
        div { class: "run-details-json",
            pre { "{rendered}" }
            button {
                r#type: "button",
                class: "run-details-copy",
                title: copy_label.clone(),
                aria_label: copy_label,
                onclick: {
                    let rendered = rendered.clone();
                    move |_| copy_to_clipboard(&rendered)
                },
                {clipboard_icon()}
            }
        }
    }
}

fn clipboard_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "1em",
            height: "1em",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            rect { width: "8", height: "4", x: "8", y: "2", rx: "1", ry: "1" }
            path { d: "M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(team_name: Option<&str>) -> DagRunResponse {
        DagRunResponse {
            dag_run_id: "run".into(),
            dag_id: "dag".into(),
            logical_date: None,
            queued_at: None,
            start_date: Some("2026-01-15T11:00:00Z".into()),
            end_date: Some("2026-01-15T11:00:30Z".into()),
            duration: Some(30.0),
            data_interval_start: None,
            data_interval_end: None,
            run_after: None,
            last_scheduling_decision: None,
            run_type: "manual".into(),
            state: Some("success".into()),
            triggered_by: None,
            triggering_user_name: None,
            conf: None,
            note: None,
            dag_versions: Vec::new(),
            bundle_version: None,
            dag_display_name: "dag".into(),
            partition_key: None,
            partition_date: None,
            team_name: team_name.map(str::to_string),
        }
    }

    #[test]
    fn the_details_table_shows_the_team_row_only_in_multi_team() {
        let html = crate::pages::runs::test_support::render_with_shell(rsx! {
            RunDetailsTable {
                dag_id: "dag".to_string(),
                run_id: "run".to_string(),
                run: Some(run(Some("team_a"))),
                multi_team: true,
            }
        });
        let run_type = html.find("Run Type").expect("run type row");
        let team = html.find(">Team<").expect("team row");
        let duration = html.find("Duration").expect("duration row");
        assert!(run_type < team && team < duration, "{html}");
        assert!(html.contains("airflow-team-link"), "{html}");
        assert!(html.contains("href=\"/dags?teams=team_a\""), "{html}");
        let off = crate::pages::runs::test_support::render_with_shell(rsx! {
            RunDetailsTable {
                dag_id: "dag".to_string(),
                run_id: "run".to_string(),
                run: Some(run(Some("team_a"))),
                multi_team: false,
            }
        });
        assert!(!off.contains("airflow-team-link"), "{off}");
        assert!(!off.contains(">Team<"), "{off}");
    }
}
