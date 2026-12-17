//! The XCom pieces shared by the task-instance tab (RT-16) and the global `/xcoms` page (RT-30).
//!
//! Ports `pages/XCom/{XComEntry,XComModal,EditXComButton,DeleteXComButton}.tsx` of Apache Airflow
//! 3.4.0: the per-entry value read, the add/edit dialog and the delete confirmation. The components
//! and their markup are the RT-16 ones, moved verbatim; the global list turns on the reference's
//! collapsed JSON badges through `XComValue`'s `preview` prop.
//!
//! Reads and writes go through `data::server_fns::task_instance` (native `airflow-api-core`).
//! Stand-ins: `JsonEditor` (Monaco) is a plain textarea; the expanded value is a pretty-printed
//! text block.

use airflow_ui_kit::{Button, ConfirmationModal, Dialog, DialogSize, ToastKind};
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query, use_query_client};
use crate::data::server_fns::task_instance as server;
use crate::pages::runs::json_preview;
use crate::shell::{use_shell, use_toaster};

/// The per-entry value read (`XComEntry.tsx`): text or a compact/pretty JSON block, plus a copy
/// control; a refused read becomes the reference's status marker.
///
/// `preview` renders the reference's collapsed `JsonPreviewBadges` for object and array values
/// instead of the RT-16 text stand-in; the global list turns it on, the task-instance tab keeps
/// its original cell until its parity route carries an object value.
#[component]
pub(crate) fn XComValue(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i32,
    xcom_key: String,
    open: bool,
    #[props(default = false)] preview: bool,
) -> Element {
    let shell = use_shell();
    let value_query = use_query(
        server::xcom_entry_key(&dag_id, &run_id, &task_id, &xcom_key, map_index),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let xcom_key = xcom_key.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let xcom_key = xcom_key.clone();
                async move {
                    server::task_instance_xcom_entry(dag_id, run_id, task_id, xcom_key, map_index)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    // Unconditional hooks: Dioxus requires the same calls on every render.
    let mut preview_expanded = use_signal(|| open);
    let mut preview_last_open = use_signal(|| open);
    if value_query.is_loading() {
        return rsx! {
            span { class: "airflow-skeleton", "data-testid": "skeleton", style: "display:inline-block;height:10px;width:200px" }
        };
    }
    if let Some(error) = value_query.error.as_ref() {
        return rsx! {
            span { class: "ti-xcom-error", "data-testid": "xcom-entry-error",
                "{error.status.unwrap_or(0)}"
            }
        };
    }
    let Some(detail) = value_query.data.as_ref() else {
        return rsx! {};
    };
    let value = &detail.value;
    let formatted = if value.is_string() {
        value.as_str().unwrap_or_default().to_string()
    } else if open {
        serde_json::to_string_pretty(value).unwrap_or_default()
    } else {
        serde_json::to_string(value).unwrap_or_default()
    };
    if preview && (value.is_object() || value.is_array()) {
        // `collapsed={!open}`: the page's expand/collapse all drives the field, and the badge
        // preview expands it in place like `RenderedJsonField`.
        if open != preview_last_open() {
            preview_last_open.set(open);
            preview_expanded.set(open);
        }
        let body = if preview_expanded() {
            rsx! { pre { class: "ti-xcom-value__text", "{formatted}" } }
        } else {
            rsx! {
                div { class: "ti-xcom-preview",
                    {json_preview(
                        &shell,
                        value,
                        380,
                        EventHandler::new(move |()| preview_expanded.set(true)),
                    )}
                }
            }
        };
        return rsx! {
            div { class: "ti-xcom-value", "data-testid": "xcom-value",
                {body}
                div { XComCopyButton { value: formatted } }
            }
        };
    }
    rsx! {
        div { class: "ti-xcom-value", "data-testid": "xcom-value",
            p { class: "ti-xcom-value__text", "{formatted}" }
            if !value.is_null() {
                // XComEntry.tsx wraps the clipboard trigger in `ClipboardRoot`; the extra box is
                // what gives the value and the copy icon their separate text lines.
                div { XComCopyButton { value: formatted } }
            }
        }
    }
}

/// `ClipboardIconButton` under `XComEntry.tsx`'s value.
///
/// shortcut: the TI details tables own an identical button in `pages/task_instance/details.rs`,
/// which is private to that unit; lift one button into the kit when a third consumer appears.
#[component]
fn XComCopyButton(value: String) -> Element {
    let shell = use_shell();
    let label = shell.t("components", "clipboard.copy");
    let mut copied = use_signal(|| false);
    rsx! {
        button {
            r#type: "button",
            class: "ti-copy",
            title: label.clone(),
            aria_label: label.clone(),
            onclick: move |_| {
                copy_to_clipboard(&value);
                copied.set(true);
            },
            if copied() { "✓" } else { {clipboard_icon()} }
            // Chakra's `srOnly` copy text: visually hidden, but `innerText` reads it.
            span { class: "airflow-visually-hidden", "{label}" }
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

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct XComEditor {
    pub(crate) is_edit: bool,
    pub(crate) key: String,
    pub(crate) map_index: i32,
}

impl XComEditor {
    pub(crate) fn add(map_index: i32) -> Self {
        Self {
            is_edit: false,
            key: String::new(),
            map_index,
        }
    }

    pub(crate) fn edit(entry: &server::TaskXComEntry) -> Self {
        Self {
            is_edit: true,
            key: entry.key.clone(),
            map_index: entry.map_index,
        }
    }
}

enum XComSave {
    Create(server::TaskXComCreate),
    Update(server::TaskXComUpdate),
}

/// `XComModal.tsx`: key (fixed when editing) and the JSON value.
#[component]
pub(crate) fn XComModal(
    dag_id: String,
    run_id: String,
    task_id: String,
    editor: XComEditor,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let toaster = use_toaster();
    let is_edit = editor.is_edit;
    let mut key = use_signal(|| editor.key.clone());
    let mut raw_value = use_signal(String::new);
    let mut loaded = use_signal(|| !is_edit);
    let mut value_error = use_signal(|| false);

    // The edit dialog reads the stored value (`XComModal.tsx:83-91`); the key is fixed.
    let entry_query = use_query(
        server::xcom_entry_key(&dag_id, &run_id, &task_id, &editor.key, editor.map_index),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let editor_key = editor.key.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let editor_key = editor_key.clone();
                async move {
                    server::task_instance_xcom_entry(
                        dag_id,
                        run_id,
                        task_id,
                        editor_key,
                        editor.map_index,
                    )
                    .await
                    .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: is_edit,
            ..QueryOptions::default()
        },
    )?;
    if is_edit
        && !loaded()
        && let Some(detail) = entry_query.data.as_ref()
    {
        raw_value.set(
            serde_json::to_string_pretty(&detail.value).unwrap_or_else(|_| "null".to_string()),
        );
        loaded.set(true);
    }

    let title = shell.t(
        "browse",
        if is_edit {
            "xcom.edit.title"
        } else {
            "xcom.add.title"
        },
    );
    let operation = if is_edit { "edit" } else { "add" };
    let success_title = shell.t("browse", &format!("xcom.{operation}.successTitle"));
    let success_description = shell.t("browse", &format!("xcom.{operation}.success"));
    let error_title = shell.t("browse", &format!("xcom.{operation}.errorTitle"));
    let error_description = shell.t("browse", &format!("xcom.{operation}.error"));
    let editor_key = editor.key.clone();
    let editor_map_index = editor.map_index;
    let save = {
        let dag_id = dag_id.clone();
        let run_id = run_id.clone();
        let task_id = task_id.clone();
        move |_| {
            let Ok(value) = serde_json::from_str::<Value>(&raw_value()) else {
                value_error.set(true);
                return;
            };
            value_error.set(false);
            let request = if is_edit {
                XComSave::Update(server::TaskXComUpdate {
                    dag_id: dag_id.clone(),
                    dag_run_id: run_id.clone(),
                    task_id: task_id.clone(),
                    map_index: editor_map_index,
                    key: editor_key.clone(),
                    value,
                })
            } else {
                let key = key();
                if key.trim().is_empty() {
                    return;
                }
                XComSave::Create(server::TaskXComCreate {
                    dag_id: dag_id.clone(),
                    dag_run_id: run_id.clone(),
                    task_id: task_id.clone(),
                    map_index: editor_map_index,
                    key,
                    value,
                })
            };
            let client = client.clone();
            let success_title = success_title.clone();
            let success_description = success_description.clone();
            let error_title = error_title.clone();
            let error_description = error_description.clone();
            spawn(async move {
                let result = match request {
                    XComSave::Create(request) => {
                        server::create_task_instance_xcom(request).await.map(|_| ())
                    }
                    XComSave::Update(request) => {
                        server::update_task_instance_xcom(request).await.map(|_| ())
                    }
                };
                match result {
                    Ok(()) => {
                        client.invalidate(server::TASK_INSTANCE_XCOM);
                        client.invalidate(server::TASK_INSTANCE_XCOM_ENTRY);
                        on_close.call(());
                        toaster.push(ToastKind::Success, success_title, success_description);
                    }
                    Err(error) => {
                        let error = QueryError::from_server_fn(error);
                        client.observe_mutation_failure(&error);
                        toaster.push(ToastKind::Error, error_title, error_description);
                    }
                }
            });
        }
    };
    let disabled = !loaded() || (!is_edit && key().trim().is_empty());

    rsx! {
        Dialog {
            open: true,
            title: Some(title),
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            size: DialogSize::Lg,
            footer: rsx! {
                Button { disabled, onclick: save, "{shell.t(\"common\", \"modal.save\")}" }
            },
            div { class: "ti-form",
                div { class: "ti-form__field",
                    p { class: "ti-form__label", "{shell.t(\"browse\", \"xcom.key\")}" }
                    if is_edit {
                        p { class: "ti-form__readonly", "{editor.key}" }
                    } else {
                        input {
                            class: "ti-form__input",
                            r#type: "text",
                            value: "{key}",
                            oninput: move |event| key.set(event.value()),
                        }
                    }
                }
                div { class: "ti-form__field",
                    p { class: "ti-form__label", "{shell.t(\"browse\", \"xcom.value\")}" }
                    textarea {
                        class: "ti-form__textarea",
                        rows: "10",
                        value: "{raw_value}",
                        oninput: move |event| raw_value.set(event.value()),
                    }
                    if value_error() {
                        p { class: "ti-form__error", "{shell.t(\"common\", \"error.title\")}" }
                    }
                }
            }
        }
    }
}

/// `DeleteXComButton.tsx`: the confirmation and the delete write.
#[component]
pub(crate) fn DeleteXComButton(
    dag_id: String,
    run_id: String,
    task_id: String,
    entry: server::TaskXComEntry,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let toaster = use_toaster();
    let label = shell.t("browse", "xcom.delete.title");
    let warning = shell.t("browse", "xcom.delete.warning");
    let success_title = shell.t("browse", "xcom.delete.successTitle");
    let success_description = shell.t("browse", "xcom.delete.success");
    let error_title = shell.t("browse", "xcom.delete.errorTitle");
    let error_description = shell.t("browse", "xcom.delete.error");
    let confirm = move |_| {
        let request = server::TaskXComDelete {
            dag_id: dag_id.clone(),
            dag_run_id: run_id.clone(),
            task_id: task_id.clone(),
            map_index: entry.map_index,
            key: entry.key.clone(),
        };
        let client = client.clone();
        let success_title = success_title.clone();
        let success_description = success_description.clone();
        let error_title = error_title.clone();
        let error_description = error_description.clone();
        spawn(async move {
            match server::delete_task_instance_xcom(request).await {
                Ok(()) => {
                    client.invalidate(server::TASK_INSTANCE_XCOM);
                    on_close.call(());
                    toaster.push(ToastKind::Success, success_title, success_description);
                }
                Err(error) => {
                    let error = QueryError::from_server_fn(error);
                    client.observe_mutation_failure(&error);
                    toaster.push(ToastKind::Error, error_title, error_description);
                }
            }
        });
    };
    rsx! {
        ConfirmationModal {
            open: true,
            header: label.clone(),
            confirm_label: label,
            cancel_label: shell.t("common", "cancel"),
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            on_confirm: confirm,
            p { "{warning}" }
        }
    }
}

pub(crate) fn plus_icon() -> Element {
    icon("M12 5v14M5 12h14")
}

pub(crate) fn edit_icon() -> Element {
    icon("M17 3a2.85 2.83 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5Z")
}

pub(crate) fn trash_icon() -> Element {
    icon("M3 6h18M8 6V4a1 1 0 0 1 1-1h6a1 1 0 0 1 1 1v2m3 0v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6M10 11v6M14 11v6")
}

pub(crate) fn expand_icon() -> Element {
    fill_icon("M4 20h16v2H4zM4 2h16v2H4zm9 7h3l-4-4-4 4h3v6H8l4 4 4-4h-3z")
}

pub(crate) fn compress_icon() -> Element {
    fill_icon("M8 19h3v3h2v-3h3l-4-4zm8-15h-3V1h-2v3H8l4 4zM4 9v2h16V9zM4 12h16v2H4z")
}

fn fill_icon(path: &str) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "14",
            height: "14",
            view_box: "0 0 24 24",
            fill: "currentColor",
            "aria-hidden": "true",
            "focusable": "false",
            path { d: "{path}" }
        }
    }
}

fn icon(path: &str) -> Element {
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
            path { d: "{path}" }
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
