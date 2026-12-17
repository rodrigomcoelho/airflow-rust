//! Per-row Dag actions: pause/drain, trigger, favorite and delete.
//!
//! Ports `components/TogglePause.tsx`, `components/TriggerDag/*`,
//! `components/DagActions/{FavoriteDagButton,DeleteDagButton}.tsx` and
//! `pages/DagsList/DagCardActions.tsx`. Every mutation goes through the `/ui/api/dags*` server
//! functions and invalidates the list and its count queries, like the reference hooks.

use airflow_ui_api::dto::dags::UiDag;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    ApiError, ConfirmationModal, Dialog, ErrorAlert, Palette, StateBadge, Toast, ToastKind, Toaster,
};
use chrono::{NaiveDateTime, Utc};
use dioxus::prelude::*;

use crate::data::detail::DAG_DETAILS;
use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, MutationState, use_mutation};
use crate::data::operations::{DAG_LIST, DAG_RECENT_TASK_STATE_COUNTS, DAG_RUN_STATE_COUNTS};
use crate::shell::use_shell;

use super::fns;

const INVALIDATE: [&str; 4] = [
    DAG_LIST,
    DAG_RUN_STATE_COUNTS,
    DAG_RECENT_TASK_STATE_COUNTS,
    DAG_DETAILS,
];

/// The page's toast queue. The shell does not own one yet (FND-05 leaves it to the page).
#[derive(Clone, Copy)]
pub(crate) struct DagsToaster {
    toasts: Signal<Vec<Toast>>,
    next_id: Signal<u64>,
}

impl DagsToaster {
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

    pub(crate) fn toasts(&self) -> Vec<Toast> {
        self.toasts.read().clone()
    }

    pub(crate) fn close(&self, id: u64) {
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

/// Provides the page toast queue and renders the viewport.
pub(crate) fn use_context_or_default() -> DagsToaster {
    try_consume_context().unwrap_or_else(|| use_context_provider(DagsToaster::new))
}

#[component]
pub(crate) fn DagsToasterProvider(children: Element) -> Element {
    let toaster = use_context_provider(DagsToaster::new);
    let toasts = toaster.toasts();
    let close = move |id: u64| toaster.close(id);
    rsx! {
        {children}
        Toaster { toasts, on_close: close }
    }
}

/// `DagCardActions.tsx`: review, pause, trigger, favorite, delete and plugin actions.
#[component]
pub(crate) fn DagActions(dag: UiDag, confirm_pause: bool) -> Element {
    let manual_allowed = dag
        .allowed_run_types
        .as_ref()
        .is_none_or(|types| types.iter().any(|kind| kind == "manual"));
    rsx! {
        if !dag.pending_actions.is_empty() {
            NeedsReviewBadge { count: dag.pending_actions.len() }
        }
        PauseToggle {
            dag_id: dag.dag_id.clone(),
            display_name: dag.dag_display_name.clone(),
            scheduling_state: dag.scheduling_state.clone(),
            has_unfinished_runs: Some(dag.has_unfinished_runs),
            confirm: confirm_pause,
        }
        TriggerButton {
            dag_id: dag.dag_id.clone(),
            display_name: dag.dag_display_name.clone(),
            disabled: !manual_allowed,
        }
        FavoriteButton { dag_id: dag.dag_id.clone(), is_favorite: dag.is_favorite }
        DeleteButton { dag_id: dag.dag_id.clone(), display_name: dag.dag_display_name.clone() }
        // PluginActions renders nothing when the deployment has no Dag actions; the React host
        // (FND-18) owns that list, so the slot stays empty here.
    }
}

/// `NeedsReviewIndicator.tsx`: the awaiting-input badge linking to the review page.
#[component]
pub(crate) fn NeedsReviewBadge(count: usize) -> Element {
    let shell = use_shell();
    let label = shell.t_args(
        "hitl",
        "requiredActionCount",
        &TranslateArgs::new().count(count as f64),
    );
    rsx! {
        a {
            class: "dags-needs-review",
            "data-testid": "needs-review-badge",
            href: "/required_actions?response_received=false",
            aria_label: label,
            StateBadge {
                state: None,
                palette: Some(Palette::AwaitingInput),
                size: airflow_ui_kit::BadgeSize::Md,
                {user_pen_icon(14)}
                "{count}"
            }
        }
    }
}

/// The styles of [`PauseSwitch`].
pub(crate) const PAUSE_CSS: &str = include_str!("pause.css");

/// The switch of `components/TogglePause.tsx`, without its dialogs.
#[component]
pub(crate) fn PauseSwitch(
    display_name: String,
    scheduling_state: String,
    disabled: bool,
    on_toggle: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let is_active = scheduling_state == "active";
    let label = if scheduling_state == "draining" {
        shell.t_args(
            "dags",
            "draining.tooltip",
            &TranslateArgs::new().var("dagDisplayName", &display_name),
        )
    } else {
        format!(
            "{} {display_name}",
            shell.t(
                "common",
                if scheduling_state == "paused" {
                    "unpause"
                } else {
                    "pause"
                }
            )
        )
    };
    rsx! {
        label {
            class: "dags-switch-root",
            "data-testid": "toggle-pause",
            "data-disabled": disabled,
            title: label.clone(),
            aria_label: label,
            input {
                r#type: "checkbox",
                class: "dags-switch-input",
                checked: is_active,
                disabled,
                onchange: move |_| on_toggle.call(()),
            }
            span {
                class: if is_active { "dags-switch dags-switch--checked" } else { "dags-switch" },
                span { class: "dags-switch-thumb",
                    if scheduling_state == "draining" { {hourglass_icon(10)} }
                }
            }
        }
    }
}

/// The TogglePause behavior from `components/TogglePause.tsx`.
///
/// `requested` replaces the switch: the page draws its own [`PauseSwitch`] and sets the signal to
/// the Dag id. The asset graph needs that, because a dialog inside its scaled nodes would be
/// scaled and clipped too. `on_pending_change` reports the mutation's pending state so that
/// externally drawn switch can be disabled while saving.
#[component]
pub(crate) fn PauseToggle(
    dag_id: String,
    display_name: String,
    scheduling_state: String,
    has_unfinished_runs: Option<bool>,
    confirm: bool,
    #[props(default)] requested: Option<Signal<Option<String>>>,
    #[props(default)] on_pending_change: Option<EventHandler<bool>>,
) -> Element {
    let shell = use_shell();
    let toaster = use_context_or_default();
    let mut confirm_open = use_signal(|| false);
    let choice_open = use_signal(|| false);
    let mut pending_state = use_signal(|| "paused".to_string());
    let id = dag_id.clone();
    let request_id = dag_id;
    let switch_state = scheduling_state.clone();
    let toggle = use_mutation(
        move |next_state: String| {
            let dag_id = id.clone();
            async move {
                fns::patch_dag(
                    dag_id,
                    fns::DagPatchBody {
                        is_paused: None,
                        scheduling_state: Some(next_state),
                    },
                )
                .await
                .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: INVALIDATE.to_vec(),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                let error = ApiError {
                    status: error.status.unwrap_or(0),
                    message: error.message.clone(),
                    detail: None,
                };
                toaster.push(
                    ToastKind::Error,
                    shell.t("common", "error.title"),
                    error.message,
                );
            })),
            ..MutationOptions::default()
        },
    );
    let apply = move |next_state: &str| {
        if toggle.state() == MutationState::Pending {
            return;
        }
        toggle.mutate().call(next_state.to_string());
    };
    let request = use_callback(move |next_state: String| {
        if confirm {
            pending_state.set(next_state.clone());
            confirm_open.set(true);
        } else {
            apply(&next_state);
        }
    });
    let mut choice = choice_open;
    let on_toggle = use_callback(move |_: ()| {
        if scheduling_state == "draining" {
            apply("active");
        } else if scheduling_state == "paused" {
            request.call("active".to_string());
        } else if has_unfinished_runs == Some(false) {
            request.call("paused".to_string());
        } else {
            choice.set(true);
        }
    });
    use_effect(move || {
        if let Some(mut requested) = requested
            && requested().as_deref() == Some(request_id.as_str())
        {
            requested.set(None);
            on_toggle.call(());
        }
    });
    // Starts `true` so the first effect reports `false`, clearing any stale id left by a remount.
    let reported_pending = use_signal(|| true);
    use_effect(move || {
        let Some(on_pending_change) = on_pending_change else {
            return;
        };
        let next = toggle.is_pending();
        let mut reported = reported_pending;
        if *reported.peek() != next {
            reported.set(next);
            on_pending_change.call(next);
        }
    });
    let pending = toggle.is_pending();
    rsx! {
        {
            let mut confirm_open = confirm_open;
            let mut choice_open = choice_open;
            rsx! {
                if requested.is_none() {
                    PauseSwitch {
                        display_name: display_name.clone(),
                        scheduling_state: switch_state,
                        disabled: pending,
                        on_toggle: move |_| on_toggle.call(()),
                    }
                }
                ConfirmationModal {
                    open: confirm_open(),
                    header: format!(
                        "{} {display_name}?",
                        shell.t("common", if pending_state() == "paused" { "pause" } else { "unpause" })
                    ),
                    on_open_change: move |open| confirm_open.set(open),
                    on_confirm: move |_| {
                        let next = pending_state();
                        apply(&next);
                    },
                }
                Dialog {
                    open: choice_open(),
                    on_open_change: move |open| choice_open.set(open),
                    title: format!("{} {display_name}?", shell.t("common", "pause")),
                    footer: rsx! {
                        button {
                            r#type: "button",
                            class: "airflow-button airflow-button--solid airflow-button--sm",
                            "data-testid": "drain-dag",
                            onclick: move |_| {
                                choice_open.set(false);
                                apply("draining");
                            },
                            {shell.t("dags", "schedulingActions.drain")}
                        }
                        button {
                            r#type: "button",
                            class: "airflow-button airflow-button--outline airflow-button--sm",
                            "data-testid": "pause-dag-now",
                            onclick: move |_| {
                                choice_open.set(false);
                                apply("paused");
                            },
                            {shell.t("dags", "schedulingActions.pauseNow")}
                        }
                    },
                    p { {shell.t("dags", "schedulingActions.drainPrompt")} }
                }
            }
        }
    }
}

/// `FavoriteDagButton.tsx`.
#[component]
pub(crate) fn FavoriteButton(dag_id: String, is_favorite: bool) -> Element {
    let shell = use_shell();
    let toaster = use_context_or_default();
    let id = dag_id.clone();
    let toggle = use_mutation(
        move |favorite: bool| {
            let dag_id = id.clone();
            async move {
                if favorite {
                    fns::favorite_dag(dag_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                } else {
                    fns::unfavorite_dag(dag_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        MutationOptions {
            invalidate: INVALIDATE.to_vec(),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                toaster.push(
                    ToastKind::Error,
                    shell.t("common", "error.title"),
                    error.message,
                );
            })),
            ..MutationOptions::default()
        },
    );
    let label = shell.t(
        "dags",
        if is_favorite {
            "unfavoriteDag"
        } else {
            "favoriteDag"
        },
    );
    let pending = matches!(toggle.state(), MutationState::Pending);
    rsx! {
        button {
            r#type: "button",
            class: "airflow-button airflow-button--ghost airflow-button--sm airflow-icon-button",
            aria_label: label.clone(),
            title: label,
            disabled: pending,
            onclick: move |_| toggle.mutate().call(is_favorite),
            if is_favorite { {star_icon(16, true)} } else { {star_icon(16, false)} }
        }
    }
}

/// `DeleteDagButton.tsx` and `DeleteDialog`.
#[component]
pub(crate) fn DeleteButton(dag_id: String, display_name: String) -> Element {
    let shell = use_shell();
    let toaster = use_context_or_default();
    let mut open = use_signal(|| false);
    let id = dag_id.clone();
    let name = display_name.clone();
    let delete = use_mutation(
        move |()| {
            let dag_id = id.clone();
            async move {
                fns::delete_dag(dag_id)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: INVALIDATE.to_vec(),
            on_success: Some(EventHandler::new(move |_| {
                let resource = shell.t("common", "dag_one");
                toaster.push(
                    ToastKind::Success,
                    shell.t_args(
                        "common",
                        "toaster.delete.success.title",
                        &TranslateArgs::new().var("resourceName", &resource),
                    ),
                    shell.t_args(
                        "common",
                        "toaster.delete.success.description",
                        &TranslateArgs::new().var("resourceName", &resource),
                    ),
                );
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                toaster.push(
                    ToastKind::Error,
                    shell.t("common", "error.title"),
                    error.message,
                );
            })),
        },
    );
    let label = shell.t("dags", "dagActions.delete.button");
    let warning = shell.t("dags", "dagActions.delete.warning");
    let pending = matches!(delete.state(), MutationState::Pending);
    rsx! {
        button {
            r#type: "button",
            class: "airflow-button airflow-button--ghost airflow-button--sm airflow-icon-button dags-delete",
            aria_label: label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {trash_icon(16)}
        }
        ConfirmationModal {
            open: open(),
            header: label.clone(),
            confirm_label: shell.t("common", "delete"),
            on_open_change: move |next| open.set(next),
            on_confirm: move |_| delete.mutate().call(()),
            p { "{warning}" }
            if pending { span { class: "dags-delete-pending", "{name}" } }
        }
    }
}

/// `TriggerDAGButton.tsx`: the play action opens the trigger form.
#[component]
pub(crate) fn TriggerButton(dag_id: String, display_name: String, disabled: bool) -> Element {
    let shell = use_shell();
    let toaster = use_context_or_default();
    let mut open = use_signal(|| false);
    let id = dag_id.clone();
    let trigger = use_mutation(
        move |body: serde_json::Value| {
            let dag_id = id.clone();
            async move {
                fns::trigger_dag(dag_id, body)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: INVALIDATE.to_vec(),
            on_success: Some(EventHandler::new({
                let mut open = open;
                move |_| {
                    open.set(false);
                    toaster.push(
                        ToastKind::Success,
                        shell.t("components", "triggerDag.toaster.success.title"),
                        shell.t("components", "triggerDag.toaster.success.description"),
                    );
                }
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                toaster.push(
                    ToastKind::Error,
                    shell.t("components", "triggerDag.toaster.error.title"),
                    error.message,
                );
            })),
        },
    );
    let label = shell.t("components", "triggerDag.title");
    let denied = shell.t("components", "triggerDag.manualRunDenied");
    let title = if disabled { denied } else { label.clone() };
    rsx! {
        button {
            r#type: "button",
            class: "airflow-button airflow-button--ghost airflow-button--sm airflow-icon-button",
            aria_label: label,
            title,
            disabled,
            "data-testid": "trigger-dag-button",
            onclick: move |_| open.set(true),
            {play_icon(16)}
        }
        TriggerDialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            dag_id: dag_id.clone(),
            display_name: display_name.clone(),
            pending: matches!(trigger.state(), MutationState::Pending),
            error: trigger.error(),
            on_submit: move |body| trigger.mutate().call(body),
        }
    }
}

/// The single-run trigger form. The data-interval and backfill sections of the reference modal
/// are not ported yet; the body still carries every field `POST /dagRuns` requires.
#[component]
fn TriggerDialog(
    open: bool,
    on_open_change: EventHandler<bool>,
    dag_id: String,
    display_name: String,
    pending: bool,
    error: Option<QueryError>,
    on_submit: EventHandler<serde_json::Value>,
) -> Element {
    let shell = use_shell();
    let mut logical_date = use_signal(|| Utc::now().format("%Y-%m-%dT%H:%M").to_string());
    let mut run_id = use_signal(String::new);
    let mut note = use_signal(String::new);
    let mut conf = use_signal(String::new);
    let mut local_error = use_signal(|| None::<String>);
    if !open {
        return rsx! {};
    }
    let submit = move |_| {
        let parsed = if conf().trim().is_empty() {
            Ok(serde_json::json!({}))
        } else {
            serde_json::from_str::<serde_json::Value>(&conf())
                .map_err(|_| "The configuration must be valid JSON".to_string())
        };
        let parsed = match parsed {
            Ok(parsed) => parsed,
            Err(error) => {
                local_error.set(Some(error));
                return;
            }
        };
        let logical = NaiveDateTime::parse_from_str(&logical_date(), "%Y-%m-%dT%H:%M")
            .map(|value| value.and_utc().to_rfc3339())
            .ok();
        let mut body = serde_json::json!({ "conf": parsed });
        if let Some(logical) = logical {
            body["logical_date"] = serde_json::Value::String(logical);
        }
        if !run_id().is_empty() {
            body["dag_run_id"] = serde_json::Value::String(run_id());
        }
        if !note().is_empty() {
            body["note"] = serde_json::Value::String(note());
        }
        local_error.set(None);
        on_submit.call(body);
    };
    rsx! {
        Dialog {
            open,
            on_open_change: move |next| on_open_change.call(next),
            title: format!("{} - {display_name}", shell.t("components", "triggerDag.title")),
            size: airflow_ui_kit::DialogSize::Xl,
            footer: rsx! {
                button {
                    r#type: "button",
                    class: "airflow-button airflow-button--solid airflow-button--sm",
                    "data-testid": "trigger-dag-submit",
                    disabled: pending,
                    onclick: submit,
                    {shell.t("components", "triggerDag.button")}
                }
                button {
                    r#type: "button",
                    class: "airflow-button airflow-button--outline airflow-button--sm",
                    onclick: move |_| on_open_change.call(false),
                    {shell.t("common", "cancel")}
                }
            },
            div { class: "dags-trigger-form", "data-dag-id": dag_id,
                if let Some(error) = error {
                    ErrorAlert { error: Some(ApiError { status: error.status.unwrap_or(0), message: error.message, detail: None }) }
                }
                if let Some(error) = local_error() {
                    p { class: "dags-form-error", "{error}" }
                }
                label { class: "dags-trigger-field",
                    span { "{shell.t(\"common\", \"logicalDate\")}" }
                    input {
                        r#type: "datetime-local",
                        value: logical_date(),
                        oninput: move |event| logical_date.set(event.value()),
                    }
                }
                label { class: "dags-trigger-field",
                    span { "{shell.t(\"common\", \"runId\")}" }
                    input {
                        r#type: "text",
                        value: run_id(),
                        placeholder: shell.t("components", "triggerDag.runIdHelp"),
                        oninput: move |event| run_id.set(event.value()),
                    }
                }
                label { class: "dags-trigger-field",
                    span { "{shell.t(\"common\", \"dagRun.conf\")}" }
                    textarea {
                        rows: "6",
                        value: conf(),
                        oninput: move |event| conf.set(event.value()),
                    }
                }
                label { class: "dags-trigger-field",
                    span { "{shell.t(\"common\", \"note.label\")}" }
                    textarea {
                        rows: "2",
                        value: note(),
                        placeholder: shell.t("common", "note.placeholder"),
                        oninput: move |event| note.set(event.value()),
                    }
                }
            }
        }
    }
}

fn user_pen_icon(size: u32) -> Element {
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
            path { d: "M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2" }
            circle { cx: "12", cy: "7", r: "4" }
        }
    }
}

fn play_icon(size: u32) -> Element {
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
            polygon { points: "5 3 19 12 5 21 5 3" }
        }
    }
}

fn trash_icon(size: u32) -> Element {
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
            polyline { points: "3 6 5 6 21 6" }
            path { d: "M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6m3 0V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2" }
            line { x1: "10", y1: "11", x2: "10", y2: "17" }
            line { x1: "14", y1: "11", x2: "14", y2: "17" }
        }
    }
}

fn star_icon(size: u32, filled: bool) -> Element {
    let path = if filled {
        "M12 17.27 18.18 21l-1.64-7.03L22 9.24l-7.19-.61L12 2 9.19 8.63 2 9.24l5.46 4.73L5.82 21z"
    } else {
        "m22 9.24-7.19-.62L12 2 9.19 8.63 2 9.24l5.46 4.73L5.82 21 12 17.27 18.18 21l-1.63-7.03zM12 15.4l-3.76 2.27 1-4.28-3.32-2.88 4.38-.38L12 6.1l1.71 4.04 4.38.38-3.32 2.88 1 4.28z"
    };
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path { d: path }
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
    use super::PauseSwitch;
    use crate::shell::preferences::Bootstrap;
    use crate::shell::provide_shell;
    use dioxus::prelude::*;

    #[component]
    fn DisabledSwitch() -> Element {
        provide_shell(Bootstrap::default());
        rsx! {
            PauseSwitch {
                display_name: "Canary".to_string(),
                scheduling_state: "active".to_string(),
                disabled: true,
                on_toggle: move |_| {},
            }
        }
    }

    #[test]
    fn a_disabled_switch_marks_the_root_and_input() {
        let html = dioxus_ssr::render_element(rsx! {
            DisabledSwitch {}
        });
        assert!(html.contains("data-disabled=true"), "{html}");
        let input = html.split("<input").nth(1).unwrap_or_default();
        assert!(input.contains("disabled=true"), "{html}");
    }
}
