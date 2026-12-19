//! RT-11: the Dag Details tab.
//!
//! Ports `pages/Dag/Details.tsx` (Apache Airflow 3.4.0): a striped key/value table with the same
//! `data-testid` per row and the same conditional rows (team only with multi-team and a team,
//! default args and params only when the API returns them, max-active-runs only when set).
//!
//! Stand-ins:
//! - `RenderedJsonField` is rendered as a collapsible pretty-printed block instead of the
//!   collapse/expand tree (the JSON tree belongs to the flexible-form unit).
//! - The clipboard button copies through `navigator.clipboard` after hydration; SSR renders the
//!   button without the browser call.

use dioxus::prelude::*;
use serde_json::Value;

use airflow_ui_kit::{Time, format_number, render_duration};

use crate::data::detail::DagDetails;
use crate::shell::use_shell;

struct Version {
    id: String,
    bundle_name: Option<String>,
    bundle_version: Option<String>,
    bundle_url: Option<String>,
    created_at: Option<String>,
}

#[component]
pub(crate) fn DagDetailsTable(dag: DagDetails, #[props(default)] multi_team: bool) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let extra = &dag.extra;
    let text = |key: &str| {
        extra
            .get(key)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let number = |key: &str| extra.get(key).and_then(Value::as_i64);
    let boolean = |key: &str| extra.get(key).and_then(Value::as_bool).unwrap_or(false);
    let team = extra
        .get("team_name")
        .and_then(Value::as_str)
        .map(str::to_string);
    let description = text("description");
    let timezone_name = text("timezone");
    let fileloc = text("fileloc");
    let last_parsed = text("last_parsed");
    let last_parse_duration = extra.get("last_parse_duration").and_then(Value::as_f64);
    let start_date = dag.start_date.clone();
    let end_date = dag.end_date.clone();
    let last_expired = text("last_expired");
    let dag_run_timeout = text("dag_run_timeout");
    let max_active_runs = number("max_active_runs");
    let max_active_tasks = number("max_active_tasks");
    let max_consecutive_failed = number("max_consecutive_failed_dag_runs");
    let default_args = extra
        .get("default_args")
        .filter(|value| !value.is_null())
        .cloned();
    let params = (!dag.params.is_null()).then(|| dag.params.clone());
    let version = extra
        .get("latest_dag_version")
        .filter(|value| !value.is_null())
        .and_then(|value| {
            Some(Version {
                id: value.get("id")?.as_str()?.to_string(),
                bundle_name: value
                    .get("bundle_name")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                bundle_version: value
                    .get("bundle_version")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                bundle_url: value
                    .get("bundle_url")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                created_at: value
                    .get("created_at")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            })
        });

    let time = |value: Option<String>| -> Element {
        rsx! {
            Time { datetime: value, timezone: timezone.clone() }
        }
    };

    rsx! {
        div { class: "dag-details-panel",
            table { class: "dag-details-table", "data-testid": "dag-details-table",
                tbody {
                    Row { test_id: "dag-id-row", label: shell.t("common", "dagId"),
                        div { class: "dag-details-id-line",
                            div { class: "dag-details-id", "{dag.dag_id}" }
                            CopyButton { value: dag.dag_id.clone() }
                        }
                    }
                    if multi_team && let Some(team) = team {
                        Row { test_id: "team-row", label: shell.t("common", "dagDetails.team"),
                            crate::pages::teams::TeamName { team_name: Some(team) }
                        }
                    }
                    Row { test_id: "description-row", label: shell.t("common", "dagDetails.description"),
                        {description.unwrap_or_default()}
                    }
                    Row { test_id: "timezone-row", label: shell.t("common", "timezone"),
                        {timezone_name.unwrap_or_default()}
                    }
                    Row { test_id: "file-location-row", label: shell.t("common", "dagDetails.fileLocation"),
                        code { class: "dag-details-code", {fileloc.unwrap_or_default()} }
                    }
                    Row { test_id: "last-parsed-row", label: shell.t("common", "dagDetails.lastParsed"),
                        {time(last_parsed)}
                    }
                    Row { test_id: "last-parse-duration-row", label: shell.t("common", "dagDetails.lastParseDuration"),
                        {render_duration(last_parse_duration, &shell.language()).unwrap_or_default()}
                    }
                    Row { test_id: "latest-dag-version-row", label: shell.t("common", "dagDetails.latestDagVersion"),
                        if let Some(version) = version {
                            table { class: "dag-details-version", "data-testid": "dag-version-details",
                                tbody {
                                    VersionRow { label: shell.t("components", "versionDetails.versionId"), "{version.id}" }
                                    VersionRow { label: shell.t("components", "versionDetails.bundleName"), {version.bundle_name.clone().unwrap_or_default()} }
                                    if let Some(bundle_version) = version.bundle_version {
                                        VersionRow { label: shell.t("components", "versionDetails.bundleVersion"), "{bundle_version}" }
                                    }
                                    if let Some(bundle_url) = version.bundle_url {
                                        VersionRow { label: shell.t("components", "versionDetails.bundleLink"),
                                            a { href: bundle_url.clone(), "{bundle_url}" }
                                        }
                                    }
                                    VersionRow { label: shell.t("components", "versionDetails.createdAt"),
                                        {time(version.created_at)}
                                    }
                                }
                            }
                        }
                    }
                    Row { test_id: "start-date-row", label: shell.t("common", "startDate"),
                        {time(start_date)}
                    }
                    Row { test_id: "end-date-row", label: shell.t("common", "endDate"),
                        {time(end_date)}
                    }
                    Row { test_id: "last-expired-row", label: shell.t("common", "dagDetails.lastExpired"),
                        {time(last_expired)}
                    }
                    Row { test_id: "has-task-concurrency-limits-row", label: shell.t("common", "dagDetails.hasTaskConcurrencyLimits"),
                        {boolean("has_task_concurrency_limits").to_string()}
                    }
                    Row { test_id: "dag-run-timeout-row", label: shell.t("common", "dagDetails.dagRunTimeout"),
                        {dag_run_timeout.unwrap_or_default()}
                    }
                    Row { test_id: "max-active-runs-row", label: shell.t("common", "dagDetails.maxActiveRuns"),
                        {max_active_runs.map(|value| format_number(value.max(0) as usize)).unwrap_or_default()}
                    }
                    Row { test_id: "max-active-tasks-row", label: shell.t("common", "dagDetails.maxActiveTasks"),
                        {format_number(max_active_tasks.unwrap_or_default().max(0) as usize)}
                    }
                    Row { test_id: "max-consecutive-failed-dag-runs-row", label: shell.t("common", "dagDetails.maxConsecutiveFailedDagRuns"),
                        {format_number(max_consecutive_failed.unwrap_or_default().max(0) as usize)}
                    }
                    Row { test_id: "catchup-row", label: shell.t("common", "dagDetails.catchup"),
                        {boolean("catchup").to_string()}
                    }
                    if let Some(default_args) = default_args {
                        Row { test_id: "default-args-row", label: shell.t("common", "dagDetails.defaultArgs"),
                            JsonField { value: default_args }
                        }
                    }
                    if let Some(params) = params {
                        Row { test_id: "params-row", label: shell.t("common", "dagDetails.params"),
                            JsonField { value: params }
                        }
                    }
                }
            }
        }
    }
}

/// `DagVersionDetails` rows have no test id in the reference.
#[component]
fn VersionRow(label: String, children: Element) -> Element {
    rsx! {
        tr {
            td { class: "dag-details-label",
                span { class: "dag-details-label-text", "{label}" }
            }
            td { {children} }
        }
    }
}

#[component]
fn Row(test_id: String, label: String, children: Element) -> Element {
    rsx! {
        tr { "data-testid": test_id,
            td { class: "dag-details-label",
                span { class: "dag-details-label-text", "{label}" }
            }
            td { {children} }
        }
    }
}

#[component]
fn CopyButton(value: String) -> Element {
    let shell = use_shell();
    let mut copied = use_signal(|| false);
    let label = shell.t("components", "clipboard.copy");
    rsx! {
        button {
            r#type: "button",
            class: "dag-details-copy",
            title: label.clone(),
            aria_label: label.clone(),
            onclick: move |_| {
                copy_to_clipboard(&value);
                copied.set(true);
            },
            if copied() { "✓" } else { {clipboard_icon()} }
            // `ClipboardIconButton` renders the label in a visually hidden span.
            span { class: "dag-details-sr-only", "{label}" }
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

/// `RenderedJsonField` replacement: the JSON block with a copy button, like the reference's
/// expanded field.
#[component]
fn JsonField(value: Value) -> Element {
    let shell = use_shell();
    let rendered = serde_json::to_string_pretty(&value).unwrap_or_default();
    let copy_label = shell.t("components", "clipboard.copy");
    // `RenderedJsonField` sizes its Monaco editor from the line count; the harness capture reads
    // it at one 18 px line per row, so match that box while the editor region is masked.
    let height = (rendered.lines().count() * 18).clamp(40, 300);
    rsx! {
        div { class: "dag-details-json",
            pre { class: "dag-details-json-pre", style: "height:{height}px", "{rendered}" }
            button {
                r#type: "button",
                class: "dag-details-copy",
                title: copy_label.clone(),
                aria_label: copy_label,
                onclick: {
                    let rendered = rendered.clone();
                    move |_| copy_to_clipboard(&rendered)
                },
                {clipboard_icon()}
                "{copy_label}"
            }
        }
    }
}

fn clipboard_icon() -> Element {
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
            rect { x: "8", y: "2", width: "8", height: "4", rx: "1" }
            path { d: "M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shell::context::provide_shell_with;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;
    use serde_json::json;

    #[component]
    fn Fixture(children: Element) -> Element {
        let _ = provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    fn dag() -> DagDetails {
        serde_json::from_value(json!({
            "dag_id": "canary",
            "dag_display_name": "Canary",
            "is_paused": false,
            "scheduling_state": "active",
            "is_stale": false,
            "params": {"limit": {"value": 3, "schema": {}, "description": null, "source": null}},
            "start_date": "2026-01-01T00:00:00Z",
            "end_date": null,
            "description": "A canary",
            "timezone": "UTC",
            "fileloc": "/dags/canary.py",
            "last_parsed": "2026-01-02T00:00:00Z",
            "last_parse_duration": 0.25,
            "last_expired": null,
            "has_task_concurrency_limits": true,
            "dag_run_timeout": "PT1H",
            "max_active_runs": 2,
            "max_active_tasks": 16,
            "max_consecutive_failed_dag_runs": 3,
            "catchup": false,
            "default_args": {"owner": "airflow"},
            "latest_dag_version": {
                "id": "5f4c2b7a-0000-0000-0000-000000000001",
                "version_number": 4,
                "dag_id": "canary",
                "bundle_name": "dags-folder",
                "bundle_version": null,
                "created_at": "2026-01-02T00:00:00Z"
            }
        }))
        .expect("fixture DagDetails")
    }

    #[test]
    fn the_table_renders_every_reference_row() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { DagDetailsTable { dag: dag() } }
        });
        for id in [
            "dag-details-table",
            "dag-id-row",
            "description-row",
            "timezone-row",
            "file-location-row",
            "last-parsed-row",
            "last-parse-duration-row",
            "latest-dag-version-row",
            "start-date-row",
            "end-date-row",
            "last-expired-row",
            "has-task-concurrency-limits-row",
            "dag-run-timeout-row",
            "max-active-runs-row",
            "max-active-tasks-row",
            "max-consecutive-failed-dag-runs-row",
            "catchup-row",
            "default-args-row",
            "params-row",
        ] {
            assert!(
                html.contains(&format!("data-testid=\"{id}\"")),
                "missing {id}: {html}"
            );
        }
        assert!(html.contains("canary"), "{html}");
        assert!(html.contains("PT1H"), "{html}");
        assert!(html.contains("2026-01-01 00:00:00"), "{html}");
        assert!(
            html.contains("Copy"),
            "the JSON field has a copy button: {html}"
        );
        assert!(!html.contains("team-row"), "no multi-team row: {html}");
    }

    #[test]
    fn the_team_row_links_the_team_only_in_multi_team() {
        let mut dag = dag();
        dag.extra.insert("team_name".into(), json!("team_a"));
        let on = dioxus_ssr::render_element(rsx! {
            Fixture { DagDetailsTable { dag: dag.clone(), multi_team: true } }
        });
        assert!(on.contains(r#"data-testid="team-row""#), "{on}");
        assert!(on.contains("airflow-team-link"), "{on}");
        assert!(on.contains("href=\"/dags?teams=team_a\""), "{on}");
        assert!(on.contains(">team_a<"), "{on}");
        let off = dioxus_ssr::render_element(rsx! {
            Fixture { DagDetailsTable { dag, multi_team: false } }
        });
        assert!(!off.contains("team-row"), "{off}");
        assert!(!off.contains("airflow-team-link"), "{off}");
    }

    #[test]
    fn a_dag_without_max_active_runs_leaves_the_cell_empty() {
        let mut dag = dag();
        dag.extra.insert("max_active_runs".into(), Value::Null);
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { DagDetailsTable { dag } }
        });
        let row = html
            .find("data-testid=\"max-active-runs-row\"")
            .expect("row");
        let end = html[row..]
            .find("</tr>")
            .map(|offset| row + offset)
            .unwrap_or(html.len());
        assert!(html[row..end].contains("<td></td>"), "{html}");
    }
}
