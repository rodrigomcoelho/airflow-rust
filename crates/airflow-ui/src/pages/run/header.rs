//! RT-12: the Dag run header card and note preview.
//!
//! Ports `pages/Run/Header.tsx`, `components/HeaderCard.tsx` and `components/NotePreview.tsx`
//! (Apache Airflow 3.4.0): the run type icon and type label, the state badge, the stat row
//! (logical date, partition key, run type, dates, duration, triggering user, Dag versions, conf)
//! and the clear/mark/delete actions, with the run note under the card.
//!
//! Named stand-ins:
//! - The needs-review chip and plugin actions render nothing without HITL rows or plugins; their
//!   data units own the buttons.
//! - The deadline-status stat only appears when the Dag has deadline alerts; the fixture stack has
//!   none, and the deadlines unit owns the alert read.
//! - The note editor is a plain textarea dialog instead of the markdown modal.

use dioxus::prelude::*;
use serde_json::Value;

use airflow_ui_api::dto::runs::{DagRunPatchRequest, DagRunResponse};
use airflow_ui_kit::DialogSize;
use airflow_ui_kit::{Dialog, RunTypeIcon, StateBadge, TaskState, Time, render_duration};

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::data::runs_server as server;
use crate::data::server_fns::run as run_api;
use crate::pages::runs::{
    ClearDagRunButton, DAG_RUN_LIST, DeleteDagRunButton, MarkDagRunButton, TASK_INSTANCE_LIST,
    dag_versions_cell,
};
use crate::shell::use_shell;

/// The header card plus the note preview, rendered above the tab strip.
#[component]
pub(crate) fn RunHeader(run: DagRunResponse) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let state = run.state.as_deref().and_then(TaskState::from_api);
    let state_label = run
        .state
        .as_deref()
        .map(|state| shell.t("common", &format!("states.{state}")))
        .unwrap_or_else(|| shell.t("common", "states.none"));
    let run_type = shell.t("common", &format!("runTypes.{}", run.run_type));
    let parsed_type = airflow_ui_kit::RunType::from_api(&run.run_type);
    let duration = format_elapsed(&run, &shell.language());
    let conf = run.conf.clone().filter(|conf| {
        conf.as_object()
            .is_some_and(|object| !object.is_empty())
    });
    let triggering_user = run.triggering_user_name.clone();
    let dag_versions = run.dag_versions.clone();

    rsx! {
        div { class: "run-header",
            section { class: "run-header-card", "data-testid": "header-card",
            div { class: "run-header-card__top",
                div { class: "run-header-card__identity",
                    span { class: "run-header-card__icon", aria_hidden: "true", {run_icon()} }
                    div { class: "run-header-card__name",
                        div { class: "run-header-card__type", "{shell.t(\"common\", \"dagRun_one\")}" }
                        h2 { class: "run-header-card__title", "{run.dag_run_id}" }
                    }
                    StateBadge { state, "{state_label}" }
                }
                div { class: "run-header-card__actions",
                    ClearDagRunButton { run: run.clone() }
                    MarkDagRunButton { run: run.clone() }
                    DeleteDagRunButton { run: run.clone() }
                }
            }
            div { class: "run-header-card__stats",
                if let Some(logical_date) = run.logical_date.clone() {
                    Stat {
                        label: shell.t("common", "logicalDate"),
                        value: rsx! { Time { datetime: Some(logical_date), timezone: timezone.clone() } },
                    }
                }
                if let Some(partition_key) = run.partition_key.clone() {
                    Stat {
                        label: shell.t("common", "dagRun.partitionKey"),
                        value: rsx! { "{partition_key}" },
                    }
                }
                Stat {
                    label: shell.t("common", "dagRun.runType"),
                    value: rsx! {
                        div { class: "run-header-card__run-type",
                            RunTypeIcon { run_type: parsed_type }
                            p { "{run_type}" }
                        }
                    },
                }
                Stat {
                    label: shell.t("common", "startDate"),
                    value: rsx! { Time { datetime: run.start_date.clone(), timezone: timezone.clone() } },
                }
                Stat {
                    label: shell.t("common", "endDate"),
                    value: rsx! { Time { datetime: run.end_date.clone(), timezone: timezone.clone() } },
                }
                Stat {
                    label: shell.t("common", "duration"),
                    value: rsx! { "{duration}" },
                }
                if let Some(user) = triggering_user {
                    Stat {
                        label: shell.t("common", "dagRun.triggeringUser"),
                        value: rsx! {
                            a {
                                class: "run-header-card__link",
                                href: format!(
                                    "/dag_runs?triggering_user_name_pattern={}",
                                    form_urlencoded::byte_serialize(user.as_bytes()).collect::<String>()
                                ),
                                "{user}"
                            }
                        },
                    }
                }
                Stat {
                    label: shell.t("common", "dagRun.dagVersions"),
                    value: rsx! { {dag_versions_cell(&shell, &dag_versions)} },
                }
                if let Some(conf) = conf {
                    Stat {
                        label: shell.t("common", "dagRun.conf"),
                        value: rsx! { ConfPreview { conf } },
                    }
                }
            }
            }
            NotePreview { run: run.clone() }
        }
    }
}

/// `formatElapsed(start, end)`: the API duration, or live elapsed seconds until now for a running
/// run (`useDurationFormat.ts:51`).
pub(super) fn format_elapsed(run: &DagRunResponse, language: &str) -> String {
    let seconds = run.duration.or_else(|| {
        let start = run.start_date.as_deref().and_then(airflow_ui_kit::parse_datetime)?;
        let end = run
            .end_date
            .as_deref()
            .and_then(airflow_ui_kit::parse_datetime)
            .unwrap_or_else(chrono::Utc::now);
        Some((end - start).num_milliseconds() as f64 / 1_000.0)
    });
    render_duration(seconds, language).unwrap_or_default()
}

#[component]
fn Stat(label: String, value: Element) -> Element {
    rsx! {
        div { class: "run-header-card__stat", "data-testid": "stat",
            div { class: "run-header-card__stat-label", "{label}" }
            div { class: "run-header-card__stat-value", {value} }
        }
    }
}

/// `RenderedJsonField`'s collapsed form: the first values as a compact line.
#[component]
fn ConfPreview(conf: Value) -> Element {
    let rendered = serde_json::to_string(&conf).unwrap_or_default();
    rsx! {
        code { class: "run-header-card__conf", title: rendered.clone(), "{rendered}" }
    }
}

/// `NotePreview`: the first non-empty line when the run has a note, otherwise the add-note button.
#[component]
fn NotePreview(run: DagRunResponse) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let mut draft = use_signal(|| run.note.clone().unwrap_or_default());
    let mut close_on_success = open;
    let note = run.note.clone().unwrap_or_default();
    let has_note = !note.trim().is_empty();
    let blocks: Vec<&str> = note
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let preview = match blocks.as_slice() {
        [first, .., _] => format!("{first} …"),
        [first] => (*first).to_string(),
        [] => String::new(),
    };
    let header = shell.t("common", "note.dagRun");
    let add_label = shell.t("common", "note.placeholder");
    let edit_label = shell.t("common", "note.edit");
    let close_label = shell.t("components", "close");
    let save_label = shell.t("common", "modal.save");

    let dag_id = run.dag_id.clone();
    let run_id = run.dag_run_id.clone();
    let save = use_mutation(
        move |note: String| {
            let request = DagRunPatchRequest {
                dag_id: dag_id.clone(),
                dag_run_id: run_id.clone(),
                state: None,
                note: Some(note),
            };
            async move {
                server::dag_run_patch(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![DAG_RUN_LIST, TASK_INSTANCE_LIST, run_api::DAG_RUN],
            on_success: Some(EventHandler::new(move |_| close_on_success.set(false))),
            on_error: None,
        },
    );

    rsx! {
        div {
            class: if has_note { "run-note run-note--filled" } else { "run-note" },
            onclick: move |_| {
                draft.set(note.clone());
                open.set(true);
            },
            if has_note {
                span { class: "run-note__icon", aria_hidden: "true", {note_icon()} }
                div { class: "run-note__preview",
                    p { "{preview}" }
                }
                button {
                    r#type: "button",
                    class: "run-note__edit",
                    aria_label: edit_label.clone(),
                    title: edit_label.clone(),
                    onclick: move |event| {
                        event.stop_propagation();
                        open.set(true);
                    },
                    {edit_icon()}
                }
            } else {
                button {
                    r#type: "button",
                    class: "run-note__add",
                    onclick: move |_| open.set(true),
                    {edit_icon()}
                    "{add_label}"
                }
            }
        }
        Dialog {
            open: open(),
            title: header.clone(),
            close_label: close_label.clone(),
            size: DialogSize::Md,
            on_open_change: move |next| open.set(next),
            div { class: "run-note__body",
                textarea {
                    class: "run-note__textarea",
                    rows: "6",
                    value: "{draft}",
                    oninput: move |event| draft.set(event.value()),
                }
                if let Some(error) = save.error() {
                    p { class: "run-note__error", "{error.message}" }
                }
                div { class: "run-note__actions",
                    button {
                        r#type: "button",
                        class: "run-header-card__button",
                        onclick: move |_| open.set(false),
                        "{close_label}"
                    }
                    button {
                        r#type: "button",
                        class: "run-header-card__button",
                        disabled: save.is_pending(),
                        onclick: move |_| save.mutate().call(draft()),
                        "{save_label}"
                    }
                }
            }
        }
    }
}

fn run_icon() -> Element {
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
            "aria-hidden": "true",
            line { x1: "6", y1: "20", x2: "6", y2: "16" }
            line { x1: "12", y1: "20", x2: "12", y2: "10" }
            line { x1: "18", y1: "20", x2: "18", y2: "4" }
        }
    }
}

/// Phosphor `PiNoteBold`, the reference's filled note icon.
fn note_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "1em",
            height: "1em",
            view_box: "0 0 256 256",
            fill: "currentColor",
            stroke: "currentColor",
            stroke_width: "0",
            "aria-hidden": "true",
            path { d: "M84,108A12,12,0,0,1,96,96h64a12,12,0,0,1,0,24H96A12,12,0,0,1,84,108Zm32,28H96a12,12,0,0,0,0,24h20a12,12,0,0,0,0-24ZM228,48V156.69a19.86,19.86,0,0,1-5.86,14.14l-51.31,51.31A19.86,19.86,0,0,1,156.69,228H48a20,20,0,0,1-20-20V48A20,20,0,0,1,48,28H208A20,20,0,0,1,228,48ZM52,204h92V156a12,12,0,0,1,12-12h48V52H52Zm139-36H168v23Z" }
        }
    }
}

/// Feather `FiEdit`.
fn edit_icon() -> Element {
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
            path { d: "M11 4H4a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-7" }
            path { d: "M18.5 2.5a2.121 2.121 0 0 1 3 3L12 15l-4 1 1-4 9.5-9.5z" }
        }
    }
}
