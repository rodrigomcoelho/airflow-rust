//! RT-13: the task-instance header card.
//!
//! Ports `pages/TaskInstance/Header.tsx` and `components/HeaderCard.tsx` (Apache Airflow 3.4.0):
//! the task-instance type label, display name (with the map index), the state badge, the stat row
//! — state reason, Operator, Map Index (only mapped), Try Number (only after a retry), Start,
//! End, Duration, Team (with `core.multi_team` on), Dag Version — and the Clear / Mark as actions.
//!
//! Named stand-ins, owned by later units:
//! - the note preview and its markdown editor are not ported (the list action still edits notes);
//! - the loop iteration stat is not surfaced yet;
//! - plugin actions stay with the plugin host until a page uses them.

use chrono::{DateTime, Utc};
use dioxus::prelude::*;

use airflow_ui_api::dto::runs::{
    DagVersionResponse, TaskInstancePatchRequest, TaskInstanceResponse,
};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    Button, ButtonSize, ButtonVariant, Dialog, DialogSize, StateBadge, TaskState, Time,
    format_datetime, parse_datetime, render_duration,
};
use airflow_ui_widgets::markdown::{MARKDOWN_CSS, Markdown};

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::data::runs_server as server;
use crate::data::server_fns::TASK_INSTANCE;
use crate::data::server_fns::task_instance::effective_map_index;
use crate::shell::use_shell;

const MAX_REASON_LENGTH: usize = 64;

/// The header card. The page renders the "no task instance found" heading instead when the query
/// comes back empty, like the reference.
#[component]
pub(crate) fn TaskInstanceHeader(
    task_instance: TaskInstanceResponse,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let state = task_instance.state.as_deref().and_then(TaskState::from_api);
    let state_label = task_instance
        .state
        .as_deref()
        .map(|state| shell.t("common", &format!("states.{state}")))
        .unwrap_or_default();
    let map_display = (effective_map_index(&task_instance) > -1).then(|| {
        task_instance
            .rendered_map_index
            .clone()
            .unwrap_or_else(|| task_instance.map_index.to_string())
    });
    let title = match &map_display {
        Some(index) => format!("{} [{index}]", task_instance.task_display_name),
        None => task_instance.task_display_name.clone(),
    };
    let type_label = shell.t("common", "taskInstance_one");

    let state_reason = state_reason_key(task_instance.state.as_deref())
        .filter(|_| task_instance.state_reason.as_deref().is_some_and(|reason| !reason.is_empty()));
    let state_reason_label = state_reason.map(|key| {
        shell.t_args(
            "common",
            &format!("taskInstance.stateReasonSummary.{key}"),
            &TranslateArgs::new()
                .var("tryNumber", task_instance.try_number)
                .var("totalTries", task_instance.max_tries + 1),
        )
    });

    let duration = duration_text(&task_instance, shell.data.read().now(), &shell.language());
    let dag_version = task_instance.dag_version.clone();

    let note = task_instance.note.clone().unwrap_or_default();
    let has_note = !note.trim().is_empty();
    let preview = note_preview(&note);
    let mut note_open = use_signal(|| false);
    let mut draft = use_signal(|| note.clone());
    let mut close_after_save = note_open;
    let note_request = NoteRequest {
        dag_id: task_instance.dag_id.clone(),
        dag_run_id: task_instance.dag_run_id.clone(),
        task_id: task_instance.task_id.clone(),
        map_index: (task_instance.map_index >= 0).then_some(task_instance.map_index),
        region_id: task_instance.region_id.clone(),
        region_index: task_instance.region_index,
    };
    let save_note = use_mutation(
        move |next: String| {
            let request = TaskInstancePatchRequest {
                dag_id: note_request.dag_id.clone(),
                dag_run_id: note_request.dag_run_id.clone(),
                task_id: note_request.task_id.clone(),
                map_index: note_request.map_index,
                region_id: note_request.region_id.clone(),
                region_index: note_request.region_index,
                state: None,
                note: Some(next),
                include_upstream: false,
                include_downstream: false,
            };
            async move {
                server::task_instance_patch(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![TASK_INSTANCE],
            on_success: Some(EventHandler::new(move |_| close_after_save.set(false))),
            ..MutationOptions::default()
        },
    );
    let note_title = shell.t("common", "note.taskInstance");
    let note_placeholder = shell.t("common", "note.placeholder");
    let cancel_label = shell.t("common", "modal.cancel");
    let confirm_label = shell.t("common", "modal.confirm");

    rsx! {
        div { class: "ti-header",
        section { class: "ti-header-card", "data-testid": "header-card",
            div { class: "ti-header-card__top",
                div { class: "ti-header-card__identity",
                    span { class: "ti-header-card__icon", aria_hidden: "true", {task_icon()} }
                    div { class: "ti-header-card__name",
                        div { class: "ti-header-card__type", "{type_label}" }
                        h2 { class: "ti-header-card__title", "{title}" }
                    }
                    StateBadge { state, children: Some(rsx! { "{state_label}" }) }
                }
                div { class: "ti-header-card__actions",
                    super::super::runs::ClearTaskInstanceButton { ti: task_instance.clone() }
                    super::super::runs::MarkTaskInstanceButton { ti: task_instance.clone() }
                }
            }
            div { class: "ti-header-card__stats",
                if let (Some(label), Some(reason)) = (state_reason_label, task_instance.state_reason.clone()) {
                    Stat { label,
                        value: rsx! {
                            span { "data-testid": "state-reason-stat", title: reason.clone(), class: "ti-header-stat__reason",
                                {reason_first_line(&reason)}
                            }
                        }
                    }
                }
                Stat { label: shell.t("common", "task.operator"),
                    value: rsx! { {task_instance.operator_name.clone().unwrap_or_default()} }
                }
                if let Some(index) = map_display {
                    Stat { label: shell.t("common", "mapIndex"), value: rsx! { "{index}" } }
                }
                if task_instance.try_number > 1 {
                    Stat { label: shell.t("common", "tryNumber"), value: rsx! { "{task_instance.try_number}" } }
                }
                Stat { label: shell.t("common", "startDate"),
                    value: rsx! {
                        Time {
                            datetime: task_instance.start_date.clone(),
                            timezone: timezone.clone(),
                        }
                    }
                }
                Stat { label: shell.t("common", "endDate"),
                    value: rsx! {
                        Time {
                            datetime: task_instance.end_date.clone(),
                            timezone: timezone.clone(),
                        }
                    }
                }
                if task_instance.start_date.is_some() {
                    Stat { label: shell.t("common", "duration"),
                        value: rsx! { {duration.unwrap_or_default()} }
                    }
                }
                if multi_team && let Some(team) = task_instance.team_name.clone() {
                    Stat { label: shell.t("common", "dagDetails.team"),
                        value: rsx! {
                            crate::pages::teams::TeamName { team_name: Some(team) }
                        }
                    }
                }
                Stat { label: shell.t("common", "taskInstance.dagVersion"),
                    value: rsx! {
                        if let Some(version) = dag_version {
                            DagVersionCell { version, timezone: timezone.clone() }
                        }
                    }
                }
            }
        }
        if has_note {
            div {
                class: "ti-note",
                onclick: move |_| note_open.set(true),
                span { class: "ti-note__icon", aria_hidden: "true", {note_icon()} }
                div { class: "ti-note__preview", "{preview}" }
                button {
                    r#type: "button",
                    class: "ti-note__edit",
                    title: shell.t("common", "note.edit"),
                    aria_label: shell.t("common", "note.edit"),
                    onclick: move |event| {
                        event.stop_propagation();
                        note_open.set(true);
                    },
                    {edit_icon()}
                }
            }
        } else {
            Button {
                variant: ButtonVariant::Ghost,
                size: ButtonSize::Xs,
                onclick: move |_| note_open.set(true),
                {edit_icon()}
                "{note_placeholder}"
            }
        }
        Dialog {
            open: note_open(),
            title: note_title,
            size: DialogSize::Lg,
            on_open_change: move |open| note_open.set(open),
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| note_open.set(false),
                    "{cancel_label}"
                }
                Button {
                    disabled: save_note.is_pending(),
                    onclick: move |_| save_note.mutate().call(draft()),
                    "{confirm_label}"
                }
            },
            textarea {
                class: "ti-note__input",
                placeholder: note_placeholder,
                value: "{draft}",
                oninput: move |event| draft.set(event.value()),
            }
        }
        }
    }
}

/// The archived-try header: `HistoryHeader` (`Header.tsx:50-76`) shows the selected try's state,
/// try number, start/end dates and note, with no live-only actions or stats.
#[component]
pub(crate) fn TaskInstanceHistoryHeader(task_instance: TaskInstanceResponse) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let state = task_instance.state.as_deref().and_then(TaskState::from_api);
    let state_label = task_instance
        .state
        .as_deref()
        .map(|state| shell.t("common", &format!("states.{state}")))
        .unwrap_or_default();
    let title = if task_instance.map_index >= 0 {
        format!("{} [{}]", task_instance.task_display_name, task_instance.map_index)
    } else {
        task_instance.task_display_name.clone()
    };
    let type_label = shell.t("common", "taskInstance_one");
    let note = task_instance.note.clone().unwrap_or_default();

    rsx! {
        div { class: "ti-header",
            section { class: "ti-header-card", "data-testid": "header-card",
                div { class: "ti-header-card__top",
                    div { class: "ti-header-card__identity",
                        span { class: "ti-header-card__icon", aria_hidden: "true", {task_icon()} }
                        div { class: "ti-header-card__name",
                            div { class: "ti-header-card__type", "{type_label}" }
                            h2 { class: "ti-header-card__title", "{title}" }
                        }
                        StateBadge { state, children: Some(rsx! { "{state_label}" }) }
                    }
                }
                div { class: "ti-header-card__stats",
                    Stat { label: shell.t("common", "tryNumber"), value: rsx! { "{task_instance.try_number}" } }
                    Stat { label: shell.t("common", "startDate"),
                        value: rsx! {
                            Time {
                                datetime: task_instance.start_date.clone(),
                                timezone: timezone.clone(),
                            }
                        }
                    }
                    Stat { label: shell.t("common", "endDate"),
                        value: rsx! {
                            Time {
                                datetime: task_instance.end_date.clone(),
                                timezone: timezone.clone(),
                            }
                        }
                    }
                }
            }
            if !note.is_empty() {
                style { dangerous_inner_html: MARKDOWN_CSS }
                Markdown {
                    source: note,
                    dark: shell.color_mode() == crate::shell::ColorMode::Dark,
                    copy_label: shell.t("components", "clipboard.copy"),
                }
            }
        }
    }
}

/// Fields of the note patch, kept outside the mutation closure so it stays `Clone`.
#[derive(Clone)]
struct NoteRequest {
    dag_id: String,
    dag_run_id: String,
    task_id: String,
    map_index: Option<i32>,
    region_id: Option<String>,
    region_index: Option<i32>,
}

/// `NotePreview`: the first non-empty line, with an ellipsis when more content is hidden.
fn note_preview(note: &str) -> String {
    let lines: Vec<&str> = note
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let first = lines.first().copied().unwrap_or_default();
    if lines.len() > 1 {
        format!("{first} …")
    } else {
        first.to_string()
    }
}

/// The summary key of a state that carries a reason (`stateReason.ts`).
fn state_reason_key(state: Option<&str>) -> Option<&'static str> {
    match state {
        Some("failed") => Some("failed"),
        Some("up_for_retry") => Some("upForRetry"),
        _ => None,
    }
}

/// The stat shows the first line: a reason can run to a whole traceback, which the tooltip keeps.
fn reason_first_line(reason: &str) -> String {
    let first = reason.lines().next().unwrap_or_default();
    if first.chars().count() > MAX_REASON_LENGTH {
        let truncated: String = first.chars().take(MAX_REASON_LENGTH).collect();
        format!("{truncated}…")
    } else {
        first.to_string()
    }
}

/// `Boolean(duration) ? renderDuration(duration) : formatElapsed(start, end)`: an absent end date
/// counts the time still running, against the fixture clock when set.
fn duration_text(instance: &TaskInstanceResponse, now: DateTime<Utc>, language: &str) -> Option<String> {
    if let Some(duration) = instance.duration.filter(|duration| *duration != 0.0) {
        return render_duration(Some(duration), language);
    }
    let start = parse_datetime(instance.start_date.as_deref()?)?;
    let end = instance
        .end_date
        .as_deref()
        .and_then(parse_datetime)
        .unwrap_or(now);
    let seconds = (end - start).num_milliseconds() as f64 / 1000.0;
    render_duration(Some(seconds), language)
}

/// `DagVersion`: `v{version_number}` with the creation time as the tooltip.
#[component]
fn DagVersionCell(version: DagVersionResponse, timezone: String) -> Element {
    let shell = use_shell();
    let title = version
        .created_at
        .as_deref()
        .and_then(|created_at| {
            format_datetime(
                created_at,
                &timezone,
                airflow_ui_kit::DEFAULT_DATETIME_FORMAT,
            )
        })
        .map(|(text, _)| text);
    rsx! {
        span {
            class: "ti-header-stat__version",
            "data-testid": "dag-version",
            title,
            {
                shell.t_args(
                    "components",
                    "versionSelect.versionCode",
                    &TranslateArgs::new().var("versionCode", version.version_number),
                )
            }
        }
    }
}

/// One labelled stat cell (`HeaderCard.tsx:71-85`).
#[component]
fn Stat(label: String, value: Element) -> Element {
    rsx! {
        div { class: "ti-header-stat", "data-testid": "stat",
            div { class: "ti-header-stat__label", "{label}" }
            div { class: "ti-header-stat__value", {value} }
        }
    }
}

fn note_icon() -> Element {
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
            path { d: "M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z" }
            path { d: "M14 2v6h6M16 13H8M16 17H8M10 9H8" }
        }
    }
}

fn edit_icon() -> Element {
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
            path { d: "M17 3a2.85 2.83 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5z" }
        }
    }
}

/// `MdOutlineTask`: a document with a folded corner and a check.
pub(super) fn task_icon() -> Element {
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
            path { d: "M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z" }
            path { d: "M14 2v6h6" }
            path { d: "m9 15 2 2 4-4" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn task_instance(extra: serde_json::Value) -> TaskInstanceResponse {
        let base = r#"{
            "id": "ti-1",
            "task_id": "extract",
            "dag_id": "canary",
            "dag_run_id": "scheduled__1",
            "map_index": -1,
            "region_id": null,
            "region_index": null,
            "in_loop": false,
            "loop_iteration": null,
            "logical_date": null,
            "run_after": "2026-12-07T00:00:00Z",
            "start_date": "2026-12-07T00:00:00Z",
            "end_date": "2026-12-07T00:00:30Z",
            "duration": 30.0,
            "state": "success",
            "try_number": 1,
            "max_tries": 1,
            "task_display_name": "Extract",
            "dag_display_name": "Canary",
            "hostname": "worker-1",
            "unixname": "airflow",
            "pool": "default_pool",
            "pool_slots": 1,
            "queue": "default",
            "priority_weight": 1,
            "operator": "PythonOperator",
            "operator_name": "PythonOperator",
            "queued_when": "2026-12-06T23:59:50Z",
            "scheduled_when": "2026-12-06T23:59:40Z",
            "pid": 42,
            "executor": "CeleryExecutor",
            "executor_config": "{}",
            "note": null,
            "rendered_map_index": null,
            "trigger": null,
            "triggerer_job": null,
            "dag_version": {
                "id": "5f4c2b7a-0000-0000-0000-000000000001",
                "version_number": 4,
                "dag_id": "canary",
                "bundle_name": "dags-folder",
                "bundle_version": null,
                "created_at": "2026-12-06T00:00:00Z",
                "dag_display_name": "Canary",
                "bundle_url": null
            },
            "team_name": null,
            "state_reason": null,
            "retry_at": null
        }"#;
        let mut base: serde_json::Value = serde_json::from_str(base).expect("fixture JSON");
        if let (Some(base), Some(extra)) = (base.as_object_mut(), extra.as_object()) {
            for (key, value) in extra {
                base.insert(key.clone(), value.clone());
            }
        }
        serde_json::from_value(base).expect("fixture TaskInstanceResponse")
    }

    #[test]
    fn the_reason_summary_only_covers_failed_and_up_for_retry() {
        assert_eq!(state_reason_key(Some("failed")), Some("failed"));
        assert_eq!(state_reason_key(Some("up_for_retry")), Some("upForRetry"));
        assert_eq!(state_reason_key(Some("success")), None);
        assert_eq!(state_reason_key(None), None);
    }

    #[test]
    fn the_duration_prefers_the_recorded_value_and_falls_back_to_elapsed_time() {
        let instance = task_instance(json!({}));
        assert_eq!(duration_text(&instance, Utc::now(), "en"), Some("30s".to_string()));
        let running = task_instance(json!({"duration": null, "end_date": null}));
        let now = parse_datetime("2026-12-07T00:01:00Z").unwrap();
        assert_eq!(duration_text(&running, now, "en"), Some("1m".to_string()));
    }

    #[test]
    fn the_reason_preview_keeps_the_first_line() {
        assert_eq!(reason_first_line("boom\nTraceback"), "boom");
        assert_eq!(reason_first_line(&"x".repeat(80)).chars().count(), 65);
    }

    #[test]
    fn the_header_renders_the_reference_stats_and_actions() {
        let html = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskInstanceHeader { task_instance: task_instance(json!({"try_number": 2, "max_tries": 2})) }
        });
        for text in [
            "header-card",
            "Extract",
            "Task Instance",
            "Success",
            "Operator",
            "PythonOperator",
            "Try Number",
            "Start Date",
            "End Date",
            "Duration",
            "Dag Version",
            "v4",
            "Add a note...",
        ] {
            assert!(html.contains(text), "missing {text:?}: {html}");
        }
        assert!(!html.contains("Map Index"), "unmapped: {html}");
    }

    #[test]
    fn a_failed_try_carries_its_reason_stat() {
        let html = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskInstanceHeader {
                task_instance: task_instance(json!({
                    "state": "failed",
                    "state_reason": "auth error, do not retry",
                    "try_number": 3,
                    "max_tries": 2
                }))
            }
        });
        assert!(html.contains("state-reason-stat"), "{html}");
        assert!(html.contains("Stopped on try 3 of 3"), "{html}");
    }

    #[test]
    fn a_mapped_instance_shows_the_rendered_index() {
        let html = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskInstanceHeader {
                task_instance: task_instance(json!({
                    "map_index": 0,
                    "rendered_map_index": "alpha"
                }))
            }
        });
        assert!(html.contains("Extract [alpha]"), "{html}");
        assert!(html.contains("Map Index"), "{html}");
    }

    #[test]
    fn a_loop_pass_in_a_dynamic_region_hides_its_map_index() {
        let html = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskInstanceHeader {
                task_instance: task_instance(json!({
                    "map_index": 1,
                    "region_id": "11111111-1111-4111-8111-111111111111",
                    "region_index": 1,
                    "rendered_map_index": null
                }))
            }
        });
        assert!(html.contains("Extract"), "{html}");
        assert!(!html.contains("Extract [1]"), "{html}");
        assert!(!html.contains("Map Index"), "{html}");
    }

    #[test]
    fn a_dynamic_region_mapped_row_keeps_its_rendered_index() {
        let html = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskInstanceHeader {
                task_instance: task_instance(json!({
                    "map_index": 2,
                    "region_id": "11111111-1111-4111-8111-111111111111",
                    "region_index": 2,
                    "rendered_map_index": "gamma"
                }))
            }
        });
        assert!(html.contains("Extract [gamma]"), "{html}");
        assert!(html.contains("Map Index"), "{html}");
    }

    #[test]
    fn the_team_stat_follows_duration_only_in_multi_team() {
        let ti = task_instance(json!({"team_name": "team_a"}));
        let html = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskInstanceHeader { task_instance: ti.clone(), multi_team: true }
        });
        let duration = html.find("Duration").expect("duration stat");
        let team = html.find(">Team<").expect("team stat");
        let version = html.find("Dag Version").expect("dag version stat");
        assert!(duration < team && team < version, "{html}");
        assert!(html.contains("airflow-team-link"), "{html}");
        assert!(html.contains("href=\"/dags?teams=team_a\""), "{html}");
        let off = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskInstanceHeader { task_instance: ti, multi_team: false }
        });
        assert!(!off.contains("airflow-team-link"), "{off}");
        assert!(!off.contains(">Team<"), "{off}");
    }

    #[test]
    fn the_history_header_shows_the_selected_try_and_note_without_live_actions() {
        let html = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskInstanceHistoryHeader {
                task_instance: task_instance(json!({
                    "id": "retained-id",
                    "map_index": -1,
                    "try_number": 2,
                    "state": "success",
                    "note": "Investigating this pass"
                }))
            }
        });
        assert!(html.contains("Extract"), "{html}");
        assert!(html.contains("Try Number"), "{html}");
        assert!(html.contains("Investigating this pass"), "{html}");
        assert!(!html.contains("Add a note"), "{html}");
    }
}
