//! The two header actions of a task group in a run (RT-20): Clear and Mark as.
//!
//! `components/Clear/TaskInstance/ClearTaskInstanceButton.tsx` and
//! `components/MarkAs/TaskGroup/MarkTaskGroupAsButton.tsx` ported to the shared row endpoints: a
//! group is its member task instances, so both actions read the group's rows for this run and
//! send the row-level clear/bulk requests. The reference dialogs' dry-run preview and the
//! future/past options are not ported natively; the dialogs here confirm on the live rows.
//!
//! Named stand-ins: the icons match the reference (a redo glyph and `✓ / ✕`), the hotkeys and the
//! bulk toaster do not.

use airflow_ui_api::dto::runs::{
    TaskInstanceBulkRequest, TaskInstanceClearRequest, TaskInstanceClearTarget,
    TaskInstanceCollection, TaskInstanceEntity,
};
use airflow_ui_i18n::TranslateArgs;
use dioxus::prelude::*;

use airflow_ui_kit::{Button, ButtonSize, ButtonVariant, Dialog, DialogSize, StateBadge, TaskState};

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, QueryOptions, use_mutation, use_query};
use crate::data::runs_server as server;
use crate::data::server_fns::{task_instances_scoped, task_instances_scoped_key};
use crate::shell::use_shell;

/// The group's header actions, rendered beside the state badge.
#[component]
pub(crate) fn GroupActions(dag_id: String, run_id: String, group_id: String) -> Element {
    let shell = use_shell();
    let mut menu_open = use_signal(|| false);
    let mut mark_open = use_signal(|| false);
    let mut clear_open = use_signal(|| false);
    let mut chosen = use_signal(|| TaskState::Success);
    let enabled = menu_open() || mark_open() || clear_open();

    let list_params = format!("task_group_id={}&limit=100", encode(&group_id));
    let list_query = use_query(
        task_instances_scoped_key(&dag_id, &run_id, &list_params),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let query = list_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let query = query.clone();
                async move {
                    task_instances_scoped(dag_id, run_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled,
            ..QueryOptions::default()
        },
    )?;
    let instances = list_query
        .data
        .clone()
        .unwrap_or_else(TaskInstanceCollection::empty);

    let clear_request = TaskInstanceClearRequest {
        task_instances: instances
            .task_instances
            .iter()
            .map(|ti| TaskInstanceClearTarget {
                dag_id: ti.dag_id.clone(),
                dag_run_id: ti.dag_run_id.clone(),
                task_id: ti.task_id.clone(),
                map_index: ti.map_index,
                region_id: ti.region_id.clone(),
                region_index: ti.region_index,
            })
            .collect(),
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
            let request = clear_request.clone();
            async move {
                server::task_instances_clear(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![
                crate::data::server_fns::TASK_INSTANCES,
                crate::data::operations::DAG_LIST,
                crate::data::operations::DAG_RUN_STATE_COUNTS,
                crate::data::operations::DAG_RECENT_TASK_STATE_COUNTS,
            ],
            ..MutationOptions::default()
        },
    );
    let mark_request = TaskInstanceBulkRequest {
        action: "update".to_string(),
        entities: instances
            .task_instances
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
                include_downstream: true,
                include_future: false,
                include_past: false,
            })
            .collect(),
        update_mask: Some(vec!["new_state".to_string()]),
    };
    let mark = use_mutation(
        move |state: TaskState| {
            let mut request = mark_request.clone();
            for entity in &mut request.entities {
                entity.new_state = Some(state.as_str().to_string());
            }
            async move {
                server::task_instances_bulk(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![crate::data::server_fns::TASK_INSTANCES],
            ..MutationOptions::default()
        },
    );

    let clear_label = shell.t_args(
        "dags",
        "runAndTaskActions.clear.buttonTooltip",
        &TranslateArgs::new(),
    );
    let mark_label = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.button",
        &TranslateArgs::new().var("type", &shell.t("common", "taskGroup_one")),
    );
    let clear_title = shell.t_args(
        "dags",
        "runAndTaskActions.clear.title",
        &TranslateArgs::new().var("type", &shell.t("common", "taskGroup_one")),
    );
    let mark_title = shell.t_args(
        "dags",
        "runAndTaskActions.markAs.title",
        &TranslateArgs::new().var("type", &shell.t("common", "taskGroup_one")),
    );
    let cancel = shell.t("common", "modal.cancel");
    let confirm = shell.t("common", "modal.confirm");
    let mark_success = shell.t("dags", "runAndTaskActions.markAs.buttonTooltip.success");
    let mark_failed = shell.t("dags", "runAndTaskActions.markAs.buttonTooltip.failed");
    let affected = shell.t_args(
        "dags",
        "runAndTaskActions.affectedTasks.title",
        &TranslateArgs::new().count(instances.total_entries.unwrap_or(0).max(0) as f64),
    );

    rsx! {
        Button {
            variant: ButtonVariant::Outline,
            size: ButtonSize::Sm,
            class: "airflow-icon-button tp-action-button",
            aria_label: clear_label.clone(),
            title: clear_label,
            onclick: move |_| clear_open.set(true),
            {redo_icon()}
        }
        div { class: "tp-actions__menu",
            Button {
                variant: ButtonVariant::Outline,
                size: ButtonSize::Sm,
                class: "airflow-icon-button tp-action-button",
                aria_label: mark_label.clone(),
                title: mark_label,
                onclick: move |_| menu_open.toggle(),
                span { class: "tp-mark-glyph", aria_hidden: "true", {check_icon()} }
                span { class: "tp-mark-sep", "/" }
                span { class: "tp-mark-glyph", aria_hidden: "true", {cross_icon()} }
            }
            if menu_open() {
                div { class: "tp-menu", role: "menu",
                    button {
                        r#type: "button",
                        role: "menuitem",
                        class: "tp-menu__item",
                        title: mark_success,
                        onclick: move |_| {
                            chosen.set(TaskState::Success);
                            menu_open.set(false);
                            mark_open.set(true);
                        },
                        StateBadge { state: Some(TaskState::Success), size: airflow_ui_kit::BadgeSize::Sm,
                            {shell.t("common", "states.success")}
                        }
                    }
                    button {
                        r#type: "button",
                        role: "menuitem",
                        class: "tp-menu__item",
                        title: mark_failed,
                        onclick: move |_| {
                            chosen.set(TaskState::Failed);
                            menu_open.set(false);
                            mark_open.set(true);
                        },
                        StateBadge { state: Some(TaskState::Failed), size: airflow_ui_kit::BadgeSize::Sm,
                            {shell.t("common", "states.failed")}
                        }
                    }
                }
            }
        }
        Dialog {
            open: mark_open(),
            title: mark_title,
            size: DialogSize::Md,
            on_open_change: move |next| mark_open.set(next),
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| mark_open.set(false),
                    "{cancel}"
                }
                Button {
                    disabled: mark.is_pending(),
                    onclick: move |_| mark.mutate().call(chosen()),
                    "{confirm}"
                }
            },
            p { class: "tp-dialog-text", "{affected}" }
            if let Some(error) = mark.error() {
                p { class: "tp-dialog-text", "{error.message}" }
            }
        }
        Dialog {
            open: clear_open(),
            title: clear_title,
            size: DialogSize::Md,
            on_open_change: move |next| clear_open.set(next),
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| clear_open.set(false),
                    "{cancel}"
                }
                Button {
                    disabled: clear.is_pending(),
                    onclick: move |_| clear.mutate().call(()),
                    "{confirm}"
                }
            },
            p { class: "tp-dialog-text", "{affected}" }
            if let Some(error) = clear.error() {
                p { class: "tp-dialog-text", "{error.message}" }
            }
        }
    }
}

fn encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

fn redo_icon() -> Element {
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
            path { d: "M9 14 4 9l5-5" }
            path { d: "M4 9h10.5a5.5 5.5 0 0 1 0 11H11" }
        }
    }
}

fn check_icon() -> Element {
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
            path { d: "m5 12 5 5L20 7" }
        }
    }
}

fn cross_icon() -> Element {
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
            path { d: "M6 6l12 12M18 6 6 18" }
        }
    }
}
