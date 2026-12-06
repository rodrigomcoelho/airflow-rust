//! Row and bulk actions for the two global lists.
//!
//! Sources: `pages/DagRuns/{RunNoteButton,DeleteRunButton,BulkClearDagRunsButton,
//! BulkMarkDagRunsAsButton,BulkDeleteDagRunsButton}.tsx`,
//! `pages/TaskInstances/{TaskInstanceNoteButton,DeleteTaskInstanceButton,
//! BulkClearTaskInstancesButton,BulkMarkTaskInstancesAsButton,BulkDeleteTaskInstancesButton}.tsx`,
//! `components/Clear/TaskInstance/ClearTaskInstanceDialog.tsx` and
//! `components/MarkAs/{Run,TaskInstance}/*` (Apache Airflow 3.4.0).
//!
//! The dialogs keep the reference workflow (confirm before writing, note field, per-entity
//! errors); the clear Task Instance dialog is reduced to the options the native clear path
//! implements: only-failed, upstream/downstream and a note. Past/future selection, loop
//! iteration and `run_on_latest_version` await the loop/timetable ports and are documented
//! stand-ins in the PR.

use airflow_ui_api::dto::runs::{
    BulkActionResponse, BulkEntityError, BulkResponse, DagRunClearRequest, DagRunClearResponse,
    DagRunPatchRequest, DagRunRef, DagRunResponse, TaskInstanceBulkRequest,
    TaskInstanceClearRequest, TaskInstanceClearTarget, TaskInstanceEntity,
    TaskInstancePatchRequest, TaskInstanceResponse,
};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    ApiError, Button, ButtonVariant, Dialog, DialogSize, ErrorAlert, Palette, StateBadge,
    TaskState, Time, Toast, ToastKind, Toaster,
};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::data::runs_server as server;
use crate::shell::ShellContext;
use crate::shell::use_shell;

use super::cells;
use super::filters::{DAG_RUN_LIST, TASK_INSTANCE_LIST, dag_run_key, task_instance_key};
use super::icons;

const MAX_NOTE_LENGTH: usize = 1000;

/// The page's toast queue; the shell does not own a global toaster yet (FND-05).
#[derive(Clone, Copy)]
pub(crate) struct PageToaster {
    toasts: Signal<Vec<Toast>>,
    next_id: Signal<u64>,
}

impl PageToaster {
    pub(crate) fn new() -> Self {
        Self {
            toasts: Signal::new(Vec::new()),
            next_id: Signal::new(1),
        }
    }

    pub(crate) fn push(&self, kind: ToastKind, title: String, description: String) {
        let id = *self.next_id.peek();
        let mut next_id = self.next_id;
        next_id.set(id + 1);
        let mut toasts = self.toasts;
        toasts
            .write()
            .push(Toast::new(id, kind, title).description(description));
        spawn(async move {
            dismiss_after().await;
            toasts.write().retain(|toast| toast.id != id);
        });
    }

    fn toasts(&self) -> Vec<Toast> {
        self.toasts.read().clone()
    }

    fn close(&self, id: u64) {
        let mut toasts = self.toasts;
        toasts.write().retain(|toast| toast.id != id);
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn dismiss_after() {
    gloo_timers::future::TimeoutFuture::new(5_000).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn dismiss_after() {
    std::future::pending::<()>().await;
}

#[component]
pub(crate) fn PageToasterProvider(children: Element) -> Element {
    let toaster = use_context_provider(PageToaster::new);
    let toasts = toaster.toasts();
    let close = move |id: u64| toaster.close(id);
    rsx! {
        {children}
        Toaster { toasts, on_close: close }
    }
}

fn use_toaster() -> PageToaster {
    try_consume_context::<PageToaster>().unwrap_or_else(PageToaster::new)
}

fn push_bulk_toast(
    toaster: &PageToaster,
    shell: &ShellContext,
    kind: BulkToast,
    action: &BulkActionResponse,
    resource_name: String,
) {
    if !action.success.is_empty() {
        let (title_key, description_key) = match kind {
            BulkToast::Update => (
                "toaster.bulkUpdate.success.title",
                "toaster.bulkUpdate.success.description",
            ),
            BulkToast::Delete => (
                "toaster.bulkDelete.success.title",
                "toaster.bulkDelete.success.description",
            ),
        };
        let keys = action.success.join(", ");
        toaster.push(
            ToastKind::Success,
            shell.t_args(
                "common",
                title_key,
                &TranslateArgs::new().var("resourceName", &resource_name),
            ),
            shell.t_args(
                "common",
                description_key,
                &TranslateArgs::new()
                    .count(action.success.len() as f64)
                    .var("keys", &keys)
                    .var("resourceName", &resource_name),
            ),
        );
    }
}

#[derive(Clone, Copy)]
enum BulkToast {
    Update,
    Delete,
}

/// The reference `ActionErrors`: the request error and any per-entity bulk failures.
#[component]
pub(crate) fn ActionErrors(
    #[props(default)] error: Option<QueryError>,
    #[props(default)] bulk: Option<BulkActionResponse>,
) -> Element {
    let error = error.map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let failures = bulk
        .map(|bulk| bulk.errors)
        .unwrap_or_default()
        .into_iter()
        .map(|BulkEntityError { entity, error }| {
            rsx! { li { "{entity}: {error}" } }
        })
        .collect::<Vec<_>>();
    rsx! {
        if let Some(error) = error {
            ErrorAlert { error }
        }
        if !failures.is_empty() {
            ul { class: "runs-action-errors", {failures.into_iter()} }
        }
    }
}

fn icon_button(
    label: String,
    palette: Option<Palette>,
    onclick: impl FnMut(MouseEvent) + 'static,
    icon: Element,
) -> Element {
    let style = palette.map(Palette::css_vars).unwrap_or_default();
    rsx! {
        button {
            r#type: "button",
            class: "airflow-button airflow-button--ghost airflow-button--sm airflow-icon-button runs-row-action",
            style,
            aria_label: label.clone(),
            title: label,
            onclick,
            {icon}
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn note_dialog(
    shell: &ShellContext,
    open: bool,
    title: String,
    note: String,
    pending: bool,
    error: Option<QueryError>,
    on_save: EventHandler<String>,
    on_close: EventHandler<()>,
) -> Element {
    let mut draft = use_signal(|| note.clone());
    use_effect(use_reactive((&open, &note), move |(open, note)| {
        if open {
            draft.set(note.clone());
        }
    }));
    let placeholder = shell.t("common", "note.placeholder");
    let confirm = shell.t("common", "modal.confirm");
    let cancel = shell.t("common", "modal.cancel");
    let length = draft().chars().count();
    let over_limit = length > MAX_NOTE_LENGTH;
    rsx! {
        Dialog {
            open,
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            title,
            size: DialogSize::Xl,
            "data-testid": "markdown-modal",
            footer: rsx! {
                div { class: "runs-dialog-footer",
                    span {
                        class: if over_limit { "runs-note-length runs-note-length--error" } else { "runs-note-length" },
                        "{length}/{MAX_NOTE_LENGTH}"
                    }
                    Button {
                        variant: ButtonVariant::Outline,
                        onclick: move |_| on_close.call(()),
                        "{cancel}"
                    }
                    Button {
                        disabled: pending || over_limit,
                        onclick: move |_| on_save.call(draft()),
                        "{confirm}"
                    }
                }
            },
            textarea {
                class: "runs-note-input",
                "data-testid": "markdown-input",
                placeholder,
                maxlength: MAX_NOTE_LENGTH,
                value: "{draft}",
                oninput: move |event| draft.set(event.value()),
            }
            ActionErrors { error }
        }
    }
}

/// `RunNoteButton`.
#[component]
pub(crate) fn DagRunNoteButton(run: DagRunResponse) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let note = run.note.clone().unwrap_or_default();
    let has_note = !note.trim().is_empty();
    let label = if has_note {
        shell.t("common", "note.label")
    } else {
        shell.t("common", "note.add")
    };
    let resource_name = shell.t("common", "dagRun_one");
    let success_title = shell.t_args(
        "common",
        "toaster.update.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.update.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let error_title_key = "toaster.update.error";
    let error_title = shell.t_args(
        "common",
        error_title_key,
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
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
            invalidate: vec![DAG_RUN_LIST, TASK_INSTANCE_LIST],
            on_success: Some(EventHandler::new(move |_| {
                open_for_success.set(false);
                toaster.push(
                    ToastKind::Success,
                    success_title.clone(),
                    success_description.clone(),
                );
            })),
            on_error: Some(EventHandler::new(move |_| {
                toaster.push(ToastKind::Error, error_title.clone(), String::new());
            })),
        },
    );
    let title = shell.t("common", "note.dagRun");
    rsx! {
        {icon_button(label, None, move |_| open.set(true), icons::note(16, has_note))}
        {note_dialog(
            &shell,
            open(),
            title,
            note,
            save.is_pending(),
            save.error(),
            EventHandler::new(move |note| save.mutate().call(note)),
            EventHandler::new(move |_| open.set(false)),
        )}
    }
}

/// `TaskInstanceNoteButton`.
#[component]
pub(crate) fn TaskInstanceNoteButton(ti: TaskInstanceResponse) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let note = ti.note.clone().unwrap_or_default();
    let has_note = !note.trim().is_empty();
    let label = if has_note {
        shell.t("common", "note.label")
    } else {
        shell.t("common", "note.add")
    };
    let resource_name = shell.t("common", "taskInstance_one");
    let success_title = shell.t_args(
        "common",
        "toaster.update.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.update.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.update.error",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let dag_id = ti.dag_id.clone();
    let run_id = ti.dag_run_id.clone();
    let task_id = ti.task_id.clone();
    let map_index = ti.map_index;
    let region_id = ti.region_id.clone();
    let region_index = ti.region_index;
    let save = use_mutation(
        move |note: String| {
            let request = TaskInstancePatchRequest {
                dag_id: dag_id.clone(),
                dag_run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: (map_index >= 0).then_some(map_index),
                region_id: region_id.clone(),
                region_index,
                state: None,
                note: Some(note),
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
            invalidate: vec![TASK_INSTANCE_LIST, DAG_RUN_LIST],
            on_success: Some(EventHandler::new(move |_| {
                open_for_success.set(false);
                toaster.push(
                    ToastKind::Success,
                    success_title.clone(),
                    success_description.clone(),
                );
            })),
            on_error: Some(EventHandler::new(move |_| {
                toaster.push(ToastKind::Error, error_title.clone(), String::new());
            })),
        },
    );
    let title = shell.t("common", "note.taskInstance");
    rsx! {
        {icon_button(label, None, move |_| open.set(true), icons::note(16, has_note))}
        {note_dialog(
            &shell,
            open(),
            title,
            note,
            save.is_pending(),
            save.error(),
            EventHandler::new(move |note| save.mutate().call(note)),
            EventHandler::new(move |_| open.set(false)),
        )}
    }
}

#[allow(clippy::too_many_arguments)]
fn delete_dialog(
    shell: &ShellContext,
    open: bool,
    title: String,
    resource_name: String,
    warning: String,
    pending: bool,
    error: Option<QueryError>,
    on_confirm: EventHandler<()>,
    on_close: EventHandler<()>,
) -> Element {
    let confirmation = shell.t_args(
        "common",
        "modal.delete.confirmation",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let confirm = shell.t("common", "modal.delete.button");
    let cancel = shell.t("common", "modal.cancel");
    rsx! {
        Dialog {
            open,
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            title,
            size: DialogSize::Lg,
            "data-testid": "delete-dialog",
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    "data-testid": "delete-cancel-button",
                    onclick: move |_| on_close.call(()),
                    "{cancel}"
                }
                Button {
                    palette: Palette::Danger,
                    disabled: pending,
                    "data-testid": "delete-confirm-button",
                    onclick: move |_| on_confirm.call(()),
                    {icons::trash(14)}
                    "{confirm}"
                }
            },
            p { "{confirmation}" }
            p { class: "runs-delete-warning", "{warning}" }
            ActionErrors { error }
        }
    }
}

/// `DeleteRunButton`.
#[component]
pub(crate) fn DeleteDagRunButton(run: DagRunResponse) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.delete.button",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_one")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.title",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_one")),
    );
    let warning = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.warning",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_one")),
    );
    let resource_name = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.resourceName",
        &TranslateArgs::new()
            .var("id", &run.dag_run_id)
            .var("type", &shell.t("common", "dagRun_one")),
    );
    let type_name = shell.t("common", "dagRun_one");
    let success_title = shell.t_args(
        "common",
        "toaster.delete.success.title",
        &TranslateArgs::new().var("resourceName", &type_name),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.delete.success.description",
        &TranslateArgs::new().var("resourceName", &type_name),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.delete.error",
        &TranslateArgs::new().var("resourceName", &type_name),
    );
    let dag_id = run.dag_id.clone();
    let run_id = run.dag_run_id.clone();
    let delete = use_mutation(
        move |()| {
            let request = airflow_ui_api::dto::runs::DagRunBulkRequest {
                action: "delete".to_string(),
                entities: vec![airflow_ui_api::dto::runs::DagRunEntity {
                    dag_id: dag_id.clone(),
                    dag_run_id: run_id.clone(),
                    state: None,
                    note: None,
                }],
                update_mask: None,
            };
            async move {
                server::dag_runs_bulk(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![DAG_RUN_LIST, TASK_INSTANCE_LIST],
            on_success: Some(EventHandler::new(move |response: BulkResponse| {
                let failed = response
                    .delete
                    .as_ref()
                    .is_some_and(|action| !action.errors.is_empty());
                if !failed {
                    open_for_success.set(false);
                    toaster.push(
                        ToastKind::Success,
                        success_title.clone(),
                        success_description.clone(),
                    );
                }
            })),
            on_error: Some(EventHandler::new(move |_| {
                toaster.push(ToastKind::Error, error_title.clone(), String::new());
            })),
        },
    );
    let error = delete.error().or_else(|| {
        delete
            .data()
            .and_then(|response| response.delete)
            .and_then(|action| action.errors.first().cloned())
            .map(|error| QueryError::from_status(400, error.error))
    });
    rsx! {
        {icon_button(label, Some(Palette::Danger), move |_| open.set(true), icons::trash(16))}
        {delete_dialog(
            &shell,
            open(),
            title,
            resource_name,
            warning,
            delete.is_pending(),
            error,
            EventHandler::new(move |_| delete.mutate().call(())),
            EventHandler::new(move |_| open.set(false)),
        )}
    }
}

/// `DeleteTaskInstanceButton`.
#[component]
pub(crate) fn DeleteTaskInstanceButton(ti: TaskInstanceResponse) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.delete.button",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_one")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.title",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_one")),
    );
    let warning = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.warning",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_one")),
    );
    let resource_name = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.resourceName",
        &TranslateArgs::new()
            .var("id", &ti.task_id)
            .var("type", &shell.t("common", "taskInstance_one")),
    );
    let type_name = shell.t("common", "taskInstance_one");
    let success_title = shell.t_args(
        "common",
        "toaster.delete.success.title",
        &TranslateArgs::new().var("resourceName", &type_name),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.delete.success.description",
        &TranslateArgs::new().var("resourceName", &type_name),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.delete.error",
        &TranslateArgs::new().var("resourceName", &type_name),
    );
    let entity = TaskInstanceEntity {
        dag_id: ti.dag_id.clone(),
        dag_run_id: ti.dag_run_id.clone(),
        task_id: ti.task_id.clone(),
        id: Some(ti.id.clone()),
        map_index: (ti.map_index >= 0).then_some(ti.map_index),
        region_id: ti.region_id.clone(),
        region_index: ti.region_index,
        new_state: None,
        note: None,
        include_upstream: false,
        include_downstream: false,
        include_future: false,
        include_past: false,
    };
    let delete = use_mutation(
        move |()| {
            let request = TaskInstanceBulkRequest {
                action: "delete".to_string(),
                entities: vec![entity.clone()],
                update_mask: None,
            };
            async move {
                server::task_instances_bulk(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![TASK_INSTANCE_LIST, DAG_RUN_LIST],
            on_success: Some(EventHandler::new(move |response: BulkResponse| {
                let failed = response
                    .delete
                    .as_ref()
                    .is_some_and(|action| !action.errors.is_empty());
                if !failed {
                    open_for_success.set(false);
                    toaster.push(
                        ToastKind::Success,
                        success_title.clone(),
                        success_description.clone(),
                    );
                }
            })),
            on_error: Some(EventHandler::new(move |_| {
                toaster.push(ToastKind::Error, error_title.clone(), String::new());
            })),
        },
    );
    let error = delete.error().or_else(|| {
        delete
            .data()
            .and_then(|response| response.delete)
            .and_then(|action| action.errors.first().cloned())
            .map(|error| QueryError::from_status(400, error.error))
    });
    rsx! {
        {icon_button(label, Some(Palette::Danger), move |_| open.set(true), icons::trash(16))}
        {delete_dialog(
            &shell,
            open(),
            title,
            resource_name,
            warning,
            delete.is_pending(),
            error,
            EventHandler::new(move |_| delete.mutate().call(())),
            EventHandler::new(move |_| open.set(false)),
        )}
    }
}

fn mark_menu_item(
    shell: &ShellContext,
    state: TaskState,
    count: Option<usize>,
    mut onclick: impl FnMut() + 'static,
) -> Element {
    let label = shell.t("common", &format!("states.{}", state.as_str()));
    rsx! {
        button {
            r#type: "button",
            class: "runs-mark-item",
            role: "menuitem",
            onclick: move |_| onclick(),
            StateBadge { state: Some(state), "{label}" }
            if let Some(count) = count {
                span { class: "runs-mark-count", "{count}" }
            }
        }
    }
}

fn mark_menu(label: String, test_id: Option<String>, items: Vec<Element>) -> Element {
    let mut open = use_signal(|| false);
    rsx! {
        div { class: "runs-mark-menu",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--ghost airflow-button--sm airflow-icon-button runs-row-action",
                style: Palette::Brand.css_vars(),
                "data-testid": test_id,
                aria_label: label.clone(),
                title: label,
                aria_haspopup: "menu",
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                span { class: "runs-mark-icon",
                    {icons::check(14)}
                    span { "/" }
                    {icons::x(14)}
                }
            }
            if open() {
                div { class: "runs-mark-popup", role: "menu",
                    for item in items {
                        {item}
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn mark_dialog(
    shell: &ShellContext,
    open: bool,
    title: String,
    state: TaskState,
    note: String,
    pending: bool,
    error: Option<QueryError>,
    on_confirm: EventHandler<String>,
    on_close: EventHandler<()>,
) -> Element {
    let mut draft = use_signal(|| note.clone());
    use_effect(use_reactive((&open,), move |(open,)| {
        if open {
            draft.set(String::new());
        }
    }));
    let placeholder = shell.t("common", "note.placeholder");
    let confirm = shell.t("common", "modal.confirm");
    let cancel = shell.t("common", "modal.cancel");
    let state_label = shell.t("common", &format!("states.{}", state.as_str()));
    rsx! {
        Dialog {
            open,
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            title: format!("{title} {state_label}"),
            size: DialogSize::Lg,
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| on_close.call(()),
                    "{cancel}"
                }
                Button {
                    disabled: pending,
                    onclick: move |_| on_confirm.call(draft()),
                    "{confirm}"
                }
            },
            textarea {
                class: "runs-note-input",
                placeholder,
                maxlength: MAX_NOTE_LENGTH,
                value: "{draft}",
                oninput: move |event| draft.set(event.value()),
            }
            ActionErrors { error }
        }
    }
}

/// `MarkRunAsButton` for a row.
#[component]
pub(crate) fn MarkDagRunButton(run: DagRunResponse) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let state = use_signal(|| TaskState::Success);
    let mut open_for_success = open;
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.button",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_one")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.title",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_one")),
    );
    let resource_name = shell.t("common", "dagRun_one");
    let success_title = shell.t_args(
        "common",
        "toaster.update.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.update.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.update.error",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let dag_id = run.dag_id.clone();
    let run_id = run.dag_run_id.clone();
    let mark = use_mutation(
        move |(state, note): (TaskState, String)| {
            let request = DagRunPatchRequest {
                dag_id: dag_id.clone(),
                dag_run_id: run_id.clone(),
                state: Some(state.as_str().to_string()),
                note: (!note.is_empty()).then_some(note),
            };
            async move {
                server::dag_run_patch(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![DAG_RUN_LIST, TASK_INSTANCE_LIST],
            on_success: Some(EventHandler::new(move |_| {
                open_for_success.set(false);
                toaster.push(
                    ToastKind::Success,
                    success_title.clone(),
                    success_description.clone(),
                );
            })),
            on_error: Some(EventHandler::new(move |_| {
                toaster.push(ToastKind::Error, error_title.clone(), String::new());
            })),
        },
    );
    rsx! {
        {mark_menu(
            label,
            Some("mark-run-as-button".to_string()),
            vec![
                mark_menu_item(&shell, TaskState::Success, None, {
                    let mut state = state;
                    let mut open = open;
                    move || {
                        state.set(TaskState::Success);
                        open.set(true);
                    }
                }),
                mark_menu_item(&shell, TaskState::Failed, None, {
                    let mut state = state;
                    let mut open = open;
                    move || {
                        state.set(TaskState::Failed);
                        open.set(true);
                    }
                }),
            ],
        )}
        {mark_dialog(
            &shell,
            open(),
            title,
            state(),
            String::new(),
            mark.is_pending(),
            mark.error(),
            EventHandler::new(move |note| mark.mutate().call((state(), note))),
            EventHandler::new(move |_| open.set(false)),
        )}
    }
}

/// `MarkTaskInstanceAsButton` for a row.
#[component]
pub(crate) fn MarkTaskInstanceButton(ti: TaskInstanceResponse) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let state = use_signal(|| TaskState::Success);
    let mut open_for_success = open;
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.button",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_one")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.title",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_one")),
    );
    let resource_name = shell.t("common", "taskInstance_one");
    let success_title = shell.t_args(
        "common",
        "toaster.update.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.update.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.update.error",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let entity = TaskInstanceEntity {
        dag_id: ti.dag_id.clone(),
        dag_run_id: ti.dag_run_id.clone(),
        task_id: ti.task_id.clone(),
        id: Some(ti.id.clone()),
        map_index: (ti.map_index >= 0).then_some(ti.map_index),
        region_id: ti.region_id.clone(),
        region_index: ti.region_index,
        new_state: None,
        note: None,
        include_upstream: false,
        include_downstream: false,
        include_future: false,
        include_past: false,
    };
    let mark = use_mutation(
        move |(state, note): (TaskState, String)| {
            let mut entity = entity.clone();
            entity.new_state = Some(state.as_str().to_string());
            entity.note = (!note.is_empty()).then_some(note);
            let request = TaskInstanceBulkRequest {
                action: "update".to_string(),
                entities: vec![entity],
                update_mask: Some(vec!["new_state".to_string()]),
            };
            async move {
                server::task_instances_bulk(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![TASK_INSTANCE_LIST, DAG_RUN_LIST],
            on_success: Some(EventHandler::new(move |response: BulkResponse| {
                let failed = response
                    .update
                    .as_ref()
                    .is_some_and(|action| !action.errors.is_empty());
                if !failed {
                    open_for_success.set(false);
                    toaster.push(
                        ToastKind::Success,
                        success_title.clone(),
                        success_description.clone(),
                    );
                }
            })),
            on_error: Some(EventHandler::new(move |_| {
                toaster.push(ToastKind::Error, error_title.clone(), String::new());
            })),
        },
    );
    let mark_error = mark.error().or_else(|| {
        mark.data()
            .and_then(|response| response.update)
            .and_then(|action| action.errors.first().cloned())
            .map(|error| QueryError::from_status(400, error.error))
    });
    let can_skip = ti
        .state
        .as_deref()
        .is_none_or(|state| matches!(state, "scheduled" | "up_for_reschedule" | "up_for_retry"));
    let mut items = vec![
        mark_menu_item(&shell, TaskState::Success, None, {
            let mut state = state;
            let mut open = open;
            move || {
                state.set(TaskState::Success);
                open.set(true);
            }
        }),
        mark_menu_item(&shell, TaskState::Failed, None, {
            let mut state = state;
            let mut open = open;
            move || {
                state.set(TaskState::Failed);
                open.set(true);
            }
        }),
    ];
    if can_skip {
        items.push(mark_menu_item(&shell, TaskState::Skipped, None, {
            let mut state = state;
            let mut open = open;
            move || {
                state.set(TaskState::Skipped);
                open.set(true);
            }
        }));
    }
    rsx! {
        {mark_menu(label, None, items)}
        {mark_dialog(
            &shell,
            open(),
            title,
            state(),
            String::new(),
            mark.is_pending(),
            mark_error,
            EventHandler::new(move |note| mark.mutate().call((state(), note))),
            EventHandler::new(move |_| open.set(false)),
        )}
    }
}

fn clear_row_dialog(
    shell: &ShellContext,
    open: bool,
    title: String,
    pending: bool,
    error: Option<QueryError>,
    on_confirm: EventHandler<()>,
    on_close: EventHandler<()>,
) -> Element {
    let confirm = shell.t("common", "modal.confirm");
    let cancel = shell.t("common", "modal.cancel");
    let body = shell.t("dags", "runAndTaskActions.clear.button");
    rsx! {
        Dialog {
            open,
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            title,
            size: DialogSize::Lg,
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| on_close.call(()),
                    "{cancel}"
                }
                Button {
                    disabled: pending,
                    onclick: move |_| on_confirm.call(()),
                    {icons::redo(14)}
                    "{confirm}"
                }
            },
            p { "{body}" }
            ActionErrors { error }
        }
    }
}

/// `ClearRunButton`.
#[component]
pub(crate) fn ClearDagRunButton(run: DagRunResponse) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.clear.button",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_one")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.clear.title",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_one")),
    );
    let resource_name = shell.t("common", "dagRun_one");
    let success_title = shell.t_args(
        "common",
        "toaster.bulkClear.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.bulkClear.success.description",
        &TranslateArgs::new()
            .count(1.0)
            .var("keys", &cells::dag_run_href(&run))
            .var("resourceName", &resource_name),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.bulkClear.error",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let request = DagRunClearRequest {
        dag_runs: vec![DagRunRef {
            dag_id: Some(run.dag_id.clone()),
            dag_run_id: run.dag_run_id.clone(),
        }],
        dry_run: false,
        only_failed: false,
        only_new: false,
        note: None,
        run_on_latest_version: None,
    };
    let clear = use_mutation(
        move |()| {
            let request = request.clone();
            async move {
                server::dag_runs_clear(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![DAG_RUN_LIST, TASK_INSTANCE_LIST],
            on_success: Some(EventHandler::new(move |_| {
                open_for_success.set(false);
                toaster.push(
                    ToastKind::Success,
                    success_title.clone(),
                    success_description.clone(),
                );
            })),
            on_error: Some(EventHandler::new(move |_| {
                toaster.push(ToastKind::Error, error_title.clone(), String::new());
            })),
        },
    );
    let mut open_dialog = move || open.set(true);
    rsx! {
        {icon_button(label, None, move |_| open_dialog(), icons::redo(16))}
        {clear_row_dialog(
            &shell,
            open(),
            title,
            clear.is_pending(),
            clear.error(),
            EventHandler::new(move |_| clear.mutate().call(())),
            EventHandler::new(move |_| open.set(false)),
        )}
    }
}

/// `ClearTaskInstanceButton` for a row.
#[component]
pub(crate) fn ClearTaskInstanceButton(ti: TaskInstanceResponse) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.clear.button",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_one")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.clear.title",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_one")),
    );
    let resource_name = shell.t("common", "taskInstance_one");
    let success_title = shell.t_args(
        "common",
        "toaster.bulkClear.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.bulkClear.success.description",
        &TranslateArgs::new()
            .count(1.0)
            .var("keys", &cells::task_instance_href(&ti))
            .var("resourceName", &resource_name),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.bulkClear.error",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let request = TaskInstanceClearRequest {
        task_instances: vec![TaskInstanceClearTarget {
            dag_id: ti.dag_id.clone(),
            dag_run_id: ti.dag_run_id.clone(),
            task_id: ti.task_id.clone(),
            map_index: ti.map_index,
            region_id: ti.region_id.clone(),
            region_index: ti.region_index,
        }],
        dry_run: false,
        only_failed: false,
        include_upstream: false,
        include_downstream: false,
        include_future: false,
        include_past: false,
        prevent_running_task: false,
        note: None,
    };
    let clear = use_mutation(
        move |()| {
            let request = request.clone();
            async move {
                server::task_instances_clear(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![TASK_INSTANCE_LIST, DAG_RUN_LIST],
            on_success: Some(EventHandler::new(move |_| {
                open_for_success.set(false);
                toaster.push(
                    ToastKind::Success,
                    success_title.clone(),
                    success_description.clone(),
                );
            })),
            on_error: Some(EventHandler::new(move |_| {
                toaster.push(ToastKind::Error, error_title.clone(), String::new());
            })),
        },
    );
    let mut open_dialog = move || open.set(true);
    rsx! {
        {icon_button(label, None, move |_| open_dialog(), icons::redo(16))}
        {clear_row_dialog(
            &shell,
            open(),
            title,
            clear.is_pending(),
            clear.error(),
            EventHandler::new(move |_| clear.mutate().call(())),
            EventHandler::new(move |_| open.set(false)),
        )}
    }
}

/// The three options of `BulkClearDagRunsButton` (`SegmentedControl`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DagRunClearMode {
    ExistingTasks,
    OnlyFailed,
    NewTasks,
}

impl DagRunClearMode {
    fn label(self, shell: &ShellContext) -> String {
        shell.t(
            "dags",
            match self {
                Self::ExistingTasks => "runAndTaskActions.options.existingTasks",
                Self::OnlyFailed => "runAndTaskActions.options.onlyFailed",
                Self::NewTasks => "runAndTaskActions.options.queueNew",
            },
        )
    }
}

fn segmented(
    current: DagRunClearMode,
    option: DagRunClearMode,
    shell: &ShellContext,
    on_select: EventHandler<DagRunClearMode>,
    disabled: bool,
) -> Element {
    let active = current == option;
    rsx! {
        button {
            r#type: "button",
            class: if active { "runs-segment runs-segment--active" } else { "runs-segment" },
            aria_pressed: if active { "true" } else { "false" },
            disabled,
            onclick: move |_| on_select.call(option),
            "{option.label(shell)}"
        }
    }
}

fn affected_tasks_table(shell: &ShellContext, tasks: &[TaskInstanceResponse]) -> Element {
    if tasks.is_empty() {
        return rsx! { p { class: "runs-affected-empty", {shell.t("dags", "runAndTaskActions.affectedTasks.noItemsFound")} } };
    }
    let heading = shell.t_args(
        "dags",
        "runAndTaskActions.affectedTasks.title",
        &TranslateArgs::new().count(tasks.len() as f64),
    );
    let dag_run_id = shell.t("common", "dagRunId");
    let task_id = shell.t("common", "taskId");
    let state_label = shell.t("common", "state");
    let none = shell.t("common", "states.none");
    rsx! {
        div { class: "runs-affected",
            div { class: "runs-affected-heading", "{heading}" }
            table { class: "airflow-table airflow-table--sm runs-affected-table",
                thead {
                    tr {
                        th { "{dag_run_id}" }
                        th { "{task_id}" }
                        th { "{state_label}" }
                    }
                }
                tbody {
                    for task in tasks {
                        tr { key: "{task.id}",
                            td { "{task.dag_run_id}" }
                            td { "{task.task_id}" }
                            td { {cells::state_badge(shell, task.state.as_deref(), Some(&none))} }
                        }
                    }
                }
            }
        }
    }
}

fn load_clear_preview(
    runs: Vec<DagRunRef>,
    mode: DagRunClearMode,
    mut preview: Signal<Option<DagRunClearResponse>>,
    mut fetching: Signal<bool>,
) {
    if mode == DagRunClearMode::NewTasks {
        preview.set(Some(DagRunClearResponse {
            dag_runs: Vec::new(),
            task_instances: Vec::new(),
            total_entries: 0,
        }));
        return;
    }
    let request = DagRunClearRequest {
        dag_runs: runs,
        dry_run: true,
        only_failed: mode == DagRunClearMode::OnlyFailed,
        only_new: false,
        note: None,
        run_on_latest_version: None,
    };
    fetching.set(true);
    spawn(async move {
        let result = server::dag_runs_clear(request).await;
        preview.set(result.ok());
        fetching.set(false);
    });
}

/// `BulkClearDagRunsButton`.
#[component]
pub(crate) fn BulkClearDagRunsButton(
    selected: Vec<DagRunResponse>,
    on_deselect: EventHandler<Vec<String>>,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut mode = use_signal(|| DagRunClearMode::ExistingTasks);
    let preview = use_signal(|| None::<DagRunClearResponse>);
    let fetching = use_signal(|| false);
    let mut note = use_signal(String::new);
    let resource_name = shell.t("common", "dagRun_other");
    let success_title = shell.t_args(
        "common",
        "toaster.bulkClear.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.bulkClear.error",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let keys: Vec<String> = selected.iter().map(dag_run_key).collect();
    let keys_text = keys.join(", ");
    let success_description = shell.t_args(
        "common",
        "toaster.bulkClear.success.description",
        &TranslateArgs::new()
            .count(selected.len() as f64)
            .var("keys", &keys_text)
            .var("resourceName", &resource_name),
    );
    let runs: Vec<DagRunRef> = selected
        .iter()
        .map(|run| DagRunRef {
            dag_id: Some(run.dag_id.clone()),
            dag_run_id: run.dag_run_id.clone(),
        })
        .collect();
    let confirm_keys = keys.clone();

    let preview_runs = runs.clone();

    let clear = use_mutation(
        {
            let runs = runs.clone();
            move |note: String| {
                let request = DagRunClearRequest {
                    dag_runs: runs.clone(),
                    dry_run: false,
                    only_failed: false,
                    only_new: false,
                    note: (!note.is_empty()).then_some(note),
                    run_on_latest_version: None,
                };
                async move {
                    server::dag_runs_clear(request)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        MutationOptions {
            invalidate: vec![DAG_RUN_LIST, TASK_INSTANCE_LIST],
            on_success: Some(EventHandler::new({
                let success_title = success_title.clone();
                let success_description = success_description.clone();
                let confirm_keys = confirm_keys.clone();
                move |_| {
                    open.set(false);
                    toaster.push(
                        ToastKind::Success,
                        success_title.clone(),
                        success_description.clone(),
                    );
                    on_deselect.call(confirm_keys.clone());
                }
            })),
            on_error: Some(EventHandler::new({
                let error_title = error_title.clone();
                move |_| toaster.push(ToastKind::Error, error_title.clone(), String::new())
            })),
        },
    );

    let affected = preview()
        .map(|preview| preview.task_instances)
        .unwrap_or_default();
    let total = preview().map(|preview| preview.total_entries).unwrap_or(0);
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.clear.button",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_other")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.clear.title",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_other")),
    );
    let confirm = shell.t("common", "modal.confirm");
    let cancel = shell.t("common", "modal.cancel");
    let placeholder = shell.t("common", "note.placeholder");
    rsx! {
        Button {
            variant: ButtonVariant::Outline,
            onclick: move |_| {
                open.set(true);
                load_clear_preview(preview_runs.clone(), mode(), preview, fetching);
            },
            {icons::redo(14)}
            "{label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next: bool| {
                if !next {
                    open.set(false);
                }
            },
            title,
            size: DialogSize::Xl,
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
                Button {
                    disabled: fetching() || total == 0,
                    onclick: move |_| clear.mutate().call(note()),
                    {icons::redo(14)}
                    "{confirm}"
                }
            },
            div { class: "runs-segments", role: "group",
                {segmented(mode(), DagRunClearMode::ExistingTasks, &shell, EventHandler::new({
                    let runs = runs.clone();
                    move |next| {
                        mode.set(next);
                        load_clear_preview(runs.clone(), next, preview, fetching);
                    }
                }), false)}
                {segmented(mode(), DagRunClearMode::OnlyFailed, &shell, EventHandler::new({
                    let runs = runs.clone();
                    move |next| {
                        mode.set(next);
                        load_clear_preview(runs.clone(), next, preview, fetching);
                    }
                }), false)}
                {segmented(mode(), DagRunClearMode::NewTasks, &shell, EventHandler::new({
                    let runs = runs.clone();
                    move |next| {
                        mode.set(next);
                        load_clear_preview(runs.clone(), next, preview, fetching);
                    }
                }), true)}
            }
            if fetching() {
                p { class: "runs-affected-empty", {shell.t("common", "loading")} }
            } else {
                {affected_tasks_table(&shell, &affected)}
            }
            textarea {
                class: "runs-note-input",
                placeholder,
                maxlength: MAX_NOTE_LENGTH,
                value: "{note}",
                oninput: move |event| note.set(event.value()),
            }
            ActionErrors { error: clear.error() }
        }
    }
}

fn bulk_mark_menu(
    shell: &ShellContext,
    label: String,
    counts: Vec<(TaskState, usize)>,
    on_pick: EventHandler<TaskState>,
) -> Element {
    let mut open = use_signal(|| false);
    rsx! {
        div { class: "runs-mark-menu",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--outline airflow-button--sm",
                aria_haspopup: "menu",
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                {icons::check(14)}
                span { "/" }
                {icons::x(14)}
                "{label}"
            }
            if open() {
                div { class: "runs-mark-popup", role: "menu",
                    for (state, count) in counts.clone() {
                        {
                            let label = shell.t("common", &format!("states.{}", state.as_str()));
                            rsx! {
                                button {
                                    r#type: "button",
                                    class: "runs-mark-item",
                                    role: "menuitem",
                                    disabled: count == 0,
                                    onclick: move |_| {
                                        open.set(false);
                                        on_pick.call(state);
                                    },
                                    StateBadge { state: Some(state), "{label}" }
                                    span { class: "runs-mark-count", "{count}" }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `BulkMarkDagRunsAsButton`.
#[component]
pub(crate) fn BulkMarkDagRunsButton(
    selected: Vec<DagRunResponse>,
    on_deselect: EventHandler<Vec<String>>,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut state = use_signal(|| TaskState::Success);
    let mut note = use_signal(String::new);
    let resource_name = shell.t("common", "dagRun_other");
    let error_title = shell.t_args(
        "common",
        "toaster.bulkUpdate.error",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let entities: Vec<airflow_ui_api::dto::runs::DagRunEntity> = selected
        .iter()
        .map(|run| airflow_ui_api::dto::runs::DagRunEntity {
            dag_id: run.dag_id.clone(),
            dag_run_id: run.dag_run_id.clone(),
            state: None,
            note: None,
        })
        .collect();
    let bulk = use_mutation(
        {
            let entities = entities.clone();
            move |(state, note): (TaskState, String)| {
                let mut entities = entities.clone();
                for entity in &mut entities {
                    entity.state = Some(state.as_str().to_string());
                    entity.note = (!note.is_empty()).then_some(note.clone());
                }
                let request = airflow_ui_api::dto::runs::DagRunBulkRequest {
                    action: "update".to_string(),
                    entities,
                    update_mask: None,
                };
                async move {
                    server::dag_runs_bulk(request)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        MutationOptions {
            invalidate: vec![DAG_RUN_LIST, TASK_INSTANCE_LIST],
            on_success: Some(EventHandler::new(move |response: BulkResponse| {
                let action = response.update.unwrap_or(BulkActionResponse {
                    success: Vec::new(),
                    errors: Vec::new(),
                });
                push_bulk_toast(
                    &toaster,
                    &shell,
                    BulkToast::Update,
                    &action,
                    resource_name.clone(),
                );
                on_deselect.call(action.success.clone());
                if action.errors.is_empty() {
                    open.set(false);
                }
            })),
            on_error: Some(EventHandler::new({
                let error_title = error_title.clone();
                move |_| toaster.push(ToastKind::Error, error_title.clone(), String::new())
            })),
        },
    );
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.button",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_other")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.title",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_other")),
    );
    let placeholder = shell.t("common", "note.placeholder");
    let confirm = shell.t("common", "modal.confirm");
    let cancel = shell.t("common", "modal.cancel");
    let response_errors = bulk
        .data()
        .and_then(|response| response.update)
        .filter(|action| !action.errors.is_empty());
    rsx! {
        {bulk_mark_menu(
            &shell,
            label,
            vec![(TaskState::Success, selected.len()), (TaskState::Failed, selected.len())],
            EventHandler::new(move |next| {
                state.set(next);
                open.set(true);
            }),
        )}
        Dialog {
            open: open(),
            on_open_change: move |next: bool| {
                if !next {
                    open.set(false);
                }
            },
            title: format!("{title} {}", shell.t("common", &format!("states.{}", state().as_str()))),
            size: DialogSize::Lg,
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
                Button {
                    disabled: bulk.is_pending(),
                    onclick: move |_| bulk.mutate().call((state(), note())),
                    "{confirm}"
                }
            },
            textarea {
                class: "runs-note-input",
                placeholder,
                maxlength: MAX_NOTE_LENGTH,
                value: "{note}",
                oninput: move |event| note.set(event.value()),
            }
            ActionErrors { error: bulk.error(), bulk: response_errors }
        }
    }
}

/// `BulkDeleteDagRunsButton`.
#[component]
pub(crate) fn BulkDeleteDagRunsButton(
    selected: Vec<DagRunResponse>,
    on_deselect: EventHandler<Vec<String>>,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let resource_name = shell.t("common", "dagRun_other");
    let toast_resource = resource_name.clone();
    let entities: Vec<airflow_ui_api::dto::runs::DagRunEntity> = selected
        .iter()
        .map(|run| airflow_ui_api::dto::runs::DagRunEntity {
            dag_id: run.dag_id.clone(),
            dag_run_id: run.dag_run_id.clone(),
            state: None,
            note: None,
        })
        .collect();
    let bulk = use_mutation(
        move |()| {
            let request = airflow_ui_api::dto::runs::DagRunBulkRequest {
                action: "delete".to_string(),
                entities: entities.clone(),
                update_mask: None,
            };
            async move {
                server::dag_runs_bulk(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![DAG_RUN_LIST, TASK_INSTANCE_LIST],
            on_success: Some(EventHandler::new(move |response: BulkResponse| {
                let action = response.delete.unwrap_or(BulkActionResponse {
                    success: Vec::new(),
                    errors: Vec::new(),
                });
                push_bulk_toast(
                    &toaster,
                    &shell,
                    BulkToast::Delete,
                    &action,
                    toast_resource.clone(),
                );
                on_deselect.call(action.success.clone());
                if action.errors.is_empty() {
                    open.set(false);
                }
            })),
            on_error: Some(EventHandler::new({
                let error_title = shell.t_args(
                    "common",
                    "toaster.bulkDelete.error",
                    &TranslateArgs::new().var("resourceName", &resource_name),
                );
                move |_| toaster.push(ToastKind::Error, error_title.clone(), String::new())
            })),
        },
    );
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.delete.button",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_other")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.title",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_other")),
    );
    let warning = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.warning",
        &TranslateArgs::new().var("type", &shell.t("common", "dagRun_other")),
    );
    let confirm = shell.t("common", "modal.delete.button");
    let cancel = shell.t("common", "modal.cancel");
    let dag_run_id = shell.t("common", "dagRunId");
    let state_label = shell.t("common", "state");
    let run_after = shell.t("common", "dagRun.runAfter");
    let response_errors = bulk
        .data()
        .and_then(|response| response.delete)
        .filter(|action| !action.errors.is_empty());
    rsx! {
        Button {
            palette: Palette::Danger,
            variant: ButtonVariant::Outline,
            onclick: move |_| open.set(true),
            {icons::trash(14)}
            "{label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next: bool| {
                if !next {
                    open.set(false);
                }
            },
            title,
            size: DialogSize::Xl,
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
                Button {
                    palette: Palette::Danger,
                    disabled: bulk.is_pending(),
                    onclick: move |_| bulk.mutate().call(()),
                    {icons::trash(14)}
                    "{confirm}"
                }
            },
            p { class: "runs-delete-warning", "{warning}" }
            div { class: "runs-affected",
                div { class: "runs-affected-heading", "{selected.len()} {resource_name}" }
                table { class: "airflow-table airflow-table--sm runs-affected-table",
                    thead {
                        tr {
                            th { "{dag_run_id}" }
                            th { "{state_label}" }
                            th { "{run_after}" }
                        }
                    }
                    tbody {
                        for run in selected.clone() {
                            tr { key: "{dag_run_key(&run)}",
                                td { "{run.dag_run_id}" }
                                td { {cells::state_badge(&shell, run.state.as_deref(), None)} }
                                td { Time { datetime: run.run_after.clone(), timezone: shell.timezone() } }
                            }
                        }
                    }
                }
            }
            ActionErrors { error: bulk.error(), bulk: response_errors }
        }
    }
}

fn checkbox_row(label: String, checked: bool, on_toggle: EventHandler<bool>) -> Element {
    rsx! {
        label { class: "runs-checkbox",
            input {
                r#type: "checkbox",
                checked,
                onchange: move |event: FormEvent| on_toggle.call(event.checked()),
            }
            span { "{label}" }
        }
    }
}

/// `BulkClearTaskInstancesButton`: the reduced clear dialog (only-failed, directions, note).
#[component]
pub(crate) fn BulkClearTaskInstancesButton(
    selected: Vec<TaskInstanceResponse>,
    on_deselect: EventHandler<Vec<String>>,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut only_failed = use_signal(|| false);
    let mut upstream = use_signal(|| false);
    let mut downstream = use_signal(|| false);
    let mut prevent_running = use_signal(|| false);
    let mut note = use_signal(String::new);
    let resource_name = shell.t("common", "taskInstance_other");
    let keys: Vec<String> = selected.iter().map(task_instance_key).collect();
    let targets: Vec<TaskInstanceClearTarget> = selected
        .iter()
        .map(|ti| TaskInstanceClearTarget {
            dag_id: ti.dag_id.clone(),
            dag_run_id: ti.dag_run_id.clone(),
            task_id: ti.task_id.clone(),
            map_index: ti.map_index,
            region_id: ti.region_id.clone(),
            region_index: ti.region_index,
        })
        .collect();
    let success_description = shell.t_args(
        "common",
        "toaster.bulkClear.success.description",
        &TranslateArgs::new()
            .count(selected.len() as f64)
            .var("keys", &keys.join(", "))
            .var("resourceName", &resource_name),
    );
    let clear = use_mutation(
        {
            let targets = targets.clone();
            move |()| {
                let request = TaskInstanceClearRequest {
                    task_instances: targets.clone(),
                    dry_run: false,
                    only_failed: only_failed(),
                    include_upstream: upstream(),
                    include_downstream: downstream(),
                    include_future: false,
                    include_past: false,
                    prevent_running_task: prevent_running(),
                    note: (!note().is_empty()).then_some(note()),
                };
                async move {
                    server::task_instances_clear(request)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        MutationOptions {
            invalidate: vec![TASK_INSTANCE_LIST, DAG_RUN_LIST],
            on_success: Some(EventHandler::new({
                let keys = keys.clone();
                let success_title = shell.t_args(
                    "common",
                    "toaster.bulkClear.success.title",
                    &TranslateArgs::new().var("resourceName", &resource_name),
                );
                move |_| {
                    open.set(false);
                    toaster.push(
                        ToastKind::Success,
                        success_title.clone(),
                        success_description.clone(),
                    );
                    on_deselect.call(keys.clone());
                }
            })),
            on_error: Some(EventHandler::new({
                let error_title = shell.t_args(
                    "common",
                    "toaster.bulkClear.error",
                    &TranslateArgs::new().var("resourceName", &resource_name),
                );
                move |_| toaster.push(ToastKind::Error, error_title.clone(), String::new())
            })),
        },
    );
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.clear.button",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_other")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.clear.title",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_other")),
    );
    let placeholder = shell.t("common", "note.placeholder");
    let confirm = shell.t("common", "modal.confirm");
    let cancel = shell.t("common", "modal.cancel");
    rsx! {
        Button {
            variant: ButtonVariant::Outline,
            onclick: move |_| open.set(true),
            {icons::redo(14)}
            "{label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next: bool| {
                if !next {
                    open.set(false);
                }
            },
            title,
            size: DialogSize::Xl,
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
                Button {
                    disabled: clear.is_pending(),
                    onclick: move |_| clear.mutate().call(()),
                    {icons::redo(14)}
                    "{confirm}"
                }
            },
            div { class: "runs-options",
                {checkbox_row(shell.t("dags", "runAndTaskActions.options.onlyFailed"), only_failed(), EventHandler::new(move |next| only_failed.set(next)))}
                {checkbox_row(shell.t("dags", "runAndTaskActions.options.upstream"), upstream(), EventHandler::new(move |next| upstream.set(next)))}
                {checkbox_row(shell.t("dags", "runAndTaskActions.options.downstream"), downstream(), EventHandler::new(move |next| downstream.set(next)))}
                {checkbox_row(shell.t("dags", "runAndTaskActions.options.preventRunningTasks"), prevent_running(), EventHandler::new(move |next| prevent_running.set(next)))}
            }
            p { class: "runs-options-note", "{selected.len()} {resource_name}" }
            textarea {
                class: "runs-note-input",
                placeholder,
                maxlength: MAX_NOTE_LENGTH,
                value: "{note}",
                oninput: move |event| note.set(event.value()),
            }
            ActionErrors { error: clear.error() }
        }
    }
}

/// `BulkMarkTaskInstancesAsButton`.
#[component]
pub(crate) fn BulkMarkTaskInstancesButton(
    selected: Vec<TaskInstanceResponse>,
    on_deselect: EventHandler<Vec<String>>,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut state = use_signal(|| TaskState::Success);
    let mut upstream = use_signal(|| false);
    let mut downstream = use_signal(|| false);
    let mut note = use_signal(String::new);
    let resource_name = shell.t("common", "taskInstance_other");
    let toast_resource = resource_name.clone();
    let directly_affected: Vec<TaskInstanceResponse> = selected
        .iter()
        .filter(|ti| ti.state.as_deref() != Some(state().as_str()))
        .cloned()
        .collect();
    let bulk = use_mutation(
        {
            let selected = selected.clone();
            move |(state, note, upstream, downstream): (TaskState, String, bool, bool)| {
                let entities: Vec<TaskInstanceEntity> = selected
                    .iter()
                    .filter(|ti| ti.state.as_deref() != Some(state.as_str()))
                    .map(|ti| TaskInstanceEntity {
                        dag_id: ti.dag_id.clone(),
                        dag_run_id: ti.dag_run_id.clone(),
                        task_id: ti.task_id.clone(),
                        id: Some(ti.id.clone()),
                        map_index: (ti.map_index >= 0).then_some(ti.map_index),
                        region_id: ti.region_id.clone(),
                        region_index: ti.region_index,
                        new_state: Some(state.as_str().to_string()),
                        note: (!note.is_empty()).then_some(note.clone()),
                        include_upstream: upstream,
                        include_downstream: downstream,
                        include_future: false,
                        include_past: false,
                    })
                    .collect();
                let request = TaskInstanceBulkRequest {
                    action: "update".to_string(),
                    entities,
                    update_mask: None,
                };
                async move {
                    server::task_instances_bulk(request)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        MutationOptions {
            invalidate: vec![TASK_INSTANCE_LIST, DAG_RUN_LIST],
            on_success: Some(EventHandler::new(move |response: BulkResponse| {
                let action = response.update.unwrap_or(BulkActionResponse {
                    success: Vec::new(),
                    errors: Vec::new(),
                });
                push_bulk_toast(
                    &toaster,
                    &shell,
                    BulkToast::Update,
                    &action,
                    toast_resource.clone(),
                );
                on_deselect.call(action.success.clone());
                if action.errors.is_empty() {
                    open.set(false);
                }
            })),
            on_error: Some(EventHandler::new({
                let error_title = shell.t_args(
                    "common",
                    "toaster.bulkUpdate.error",
                    &TranslateArgs::new().var("resourceName", &resource_name),
                );
                move |_| toaster.push(ToastKind::Error, error_title.clone(), String::new())
            })),
        },
    );
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.button",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_other")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.title",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_other")),
    );
    let placeholder = shell.t("common", "note.placeholder");
    let confirm = shell.t("common", "modal.confirm");
    let cancel = shell.t("common", "modal.cancel");
    let response_errors = bulk
        .data()
        .and_then(|response| response.update)
        .filter(|action| !action.errors.is_empty());
    rsx! {
        {bulk_mark_menu(
            &shell,
            label,
            [TaskState::Success, TaskState::Failed]
                .into_iter()
                .map(|target| {
                    let count = selected
                        .iter()
                        .filter(|ti| ti.state.as_deref() != Some(target.as_str()))
                        .count();
                    (target, count)
                })
                .collect(),
            EventHandler::new(move |next| {
                state.set(next);
                open.set(true);
            }),
        )}
        Dialog {
            open: open(),
            on_open_change: move |next: bool| {
                if !next {
                    open.set(false);
                }
            },
            title: format!("{title} {}", shell.t("common", &format!("states.{}", state().as_str()))),
            size: DialogSize::Xl,
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
                Button {
                    disabled: bulk.is_pending() || directly_affected.is_empty(),
                    onclick: move |_| bulk.mutate().call((state(), note(), upstream(), downstream())),
                    "{confirm}"
                }
            },
            div { class: "runs-options",
                {checkbox_row(shell.t("dags", "runAndTaskActions.options.upstream"), upstream(), EventHandler::new(move |next| upstream.set(next)))}
                {checkbox_row(shell.t("dags", "runAndTaskActions.options.downstream"), downstream(), EventHandler::new(move |next| downstream.set(next)))}
            }
            {affected_tasks_table(&shell, &directly_affected)}
            textarea {
                class: "runs-note-input",
                placeholder,
                maxlength: MAX_NOTE_LENGTH,
                value: "{note}",
                oninput: move |event| note.set(event.value()),
            }
            ActionErrors { error: bulk.error(), bulk: response_errors }
        }
    }
}

/// `BulkDeleteTaskInstancesButton`.
#[component]
pub(crate) fn BulkDeleteTaskInstancesButton(
    selected: Vec<TaskInstanceResponse>,
    on_deselect: EventHandler<Vec<String>>,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let resource_name = shell.t("common", "taskInstance_other");
    let toast_resource = resource_name.clone();
    let entities: Vec<TaskInstanceEntity> = selected
        .iter()
        .map(|ti| TaskInstanceEntity {
            dag_id: ti.dag_id.clone(),
            dag_run_id: ti.dag_run_id.clone(),
            task_id: ti.task_id.clone(),
            id: Some(ti.id.clone()),
            map_index: (ti.map_index >= 0).then_some(ti.map_index),
            region_id: ti.region_id.clone(),
            region_index: ti.region_index,
            new_state: None,
            note: None,
            include_upstream: false,
            include_downstream: false,
            include_future: false,
            include_past: false,
        })
        .collect();
    let bulk = use_mutation(
        move |()| {
            let request = TaskInstanceBulkRequest {
                action: "delete".to_string(),
                entities: entities.clone(),
                update_mask: None,
            };
            async move {
                server::task_instances_bulk(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![TASK_INSTANCE_LIST, DAG_RUN_LIST],
            on_success: Some(EventHandler::new(move |response: BulkResponse| {
                let action = response.delete.unwrap_or(BulkActionResponse {
                    success: Vec::new(),
                    errors: Vec::new(),
                });
                push_bulk_toast(
                    &toaster,
                    &shell,
                    BulkToast::Delete,
                    &action,
                    toast_resource.clone(),
                );
                on_deselect.call(action.success.clone());
                if action.errors.is_empty() {
                    open.set(false);
                }
            })),
            on_error: Some(EventHandler::new({
                let error_title = shell.t_args(
                    "common",
                    "toaster.bulkDelete.error",
                    &TranslateArgs::new().var("resourceName", &resource_name),
                );
                move |_| toaster.push(ToastKind::Error, error_title.clone(), String::new())
            })),
        },
    );
    let label = shell.t_args(
        "dags",
        "runAndTaskActions.delete.button",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_other")),
    );
    let title = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.title",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_other")),
    );
    let warning = shell.t_args(
        "dags",
        "runAndTaskActions.delete.dialog.warning",
        &TranslateArgs::new().var("type", &shell.t("common", "taskInstance_other")),
    );
    let confirm = shell.t("common", "modal.delete.button");
    let cancel = shell.t("common", "modal.cancel");
    let run_id = shell.t("common", "runId");
    let task_id = shell.t("common", "taskId");
    let map_index = shell.t("common", "mapIndex");
    let state_label = shell.t("common", "state");
    let response_errors = bulk
        .data()
        .and_then(|response| response.delete)
        .filter(|action| !action.errors.is_empty());
    rsx! {
        Button {
            palette: Palette::Danger,
            variant: ButtonVariant::Outline,
            onclick: move |_| open.set(true),
            {icons::trash(14)}
            "{label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next: bool| {
                if !next {
                    open.set(false);
                }
            },
            title,
            size: DialogSize::Xl,
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
                Button {
                    palette: Palette::Danger,
                    disabled: bulk.is_pending(),
                    onclick: move |_| bulk.mutate().call(()),
                    {icons::trash(14)}
                    "{confirm}"
                }
            },
            p { class: "runs-delete-warning", "{warning}" }
            div { class: "runs-affected",
                div { class: "runs-affected-heading", "{selected.len()} {resource_name}" }
                table { class: "airflow-table airflow-table--sm runs-affected-table",
                    thead {
                        tr {
                            th { "{run_id}" }
                            th { "{task_id}" }
                            th { "{map_index}" }
                            th { "{state_label}" }
                        }
                    }
                    tbody {
                        for ti in selected.clone() {
                            tr { key: "{task_instance_key(&ti)}",
                                td { "{ti.dag_run_id}" }
                                td { "{ti.task_id}" }
                                td { "{ti.map_index}" }
                                td { {cells::state_badge(&shell, ti.state.as_deref(), None)} }
                            }
                        }
                    }
                }
            }
            ActionErrors { error: bulk.error(), bulk: response_errors }
        }
    }
}
