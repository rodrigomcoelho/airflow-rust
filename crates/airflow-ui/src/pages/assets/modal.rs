//! The asset list's "create event" entry point (`pages/Asset/CreateAssetEvent*.tsx`).
//!
//! The row button opens a dialog with the reference's two modes: *Manual*, which posts an extra
//! object and an optional partition key to `/ui/api/assets/events`, and *Materialize*, which
//! triggers the single Dag producing the asset through `/ui/api/assets/materialize`.
//!
//! The materialize tab is a stand-in for `TriggerDAGForm`: the run is created with the reference
//! defaults instead of the logical date / run id / conf form, because that form is owned by the
//! Dag routes (RT-06/RT-05) and is not part of this unit. The upstream Dag is resolved from the
//! asset's producing tasks, the same `TaskOutletAssetReference` rows the REST route reads.

use airflow_ui_api::dto::assets::{AssetEventResponse, AssetResponse, CreateAssetEventBody};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{ApiError, Button, Dialog, ErrorAlert, Toast, ToastKind, Toaster};
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::data::operations::ASSET_LIST;
use crate::data::server_fns;
use crate::shell::use_shell;

/// The page's toast queue, copied from the Connections/Pools pages until the shell owns one.
#[derive(Clone, Copy)]
pub(crate) struct AssetsToaster {
    toasts: Signal<Vec<Toast>>,
    next_id: Signal<u64>,
}

impl AssetsToaster {
    fn new() -> Self {
        Self {
            toasts: Signal::new(Vec::new()),
            next_id: Signal::new(1),
        }
    }

    fn push(&self, kind: ToastKind, title: String, description: String) {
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

/// Provides the page toast queue and renders the viewport.
#[component]
pub(crate) fn AssetsToasterProvider(children: Element) -> Element {
    let toaster = use_context_provider(AssetsToaster::new);
    let toasts = toaster.toasts();
    let close = move |id: u64| toaster.close(id);
    rsx! {
        {children}
        Toaster { toasts, on_close: close }
    }
}

fn toaster() -> AssetsToaster {
    try_consume_context::<AssetsToaster>().unwrap_or_else(AssetsToaster::new)
}

/// Pushes a toast into the page queue; the asset detail page shares the same queue.
pub(crate) fn push_toast(kind: ToastKind, title: String, description: String) {
    toaster().push(kind, title, description);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EventType {
    Materialize,
    Manual,
}

/// The per-row play button and its dialog.
#[component]
pub(crate) fn CreateAssetEventButton(asset: AssetResponse) -> Element {
    let shell = use_shell();
    let label = shell.t("assets", "createEvent.button");
    let mut open = use_signal(|| false);
    // The dialog is mounted only while open, like `lazyMount`/`unmountOnExit`.
    rsx! {
        button {
            r#type: "button",
            class: "airflow-button airflow-button--ghost airflow-button--sm airflow-icon-button assets-event-button",
            aria_label: label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {fi_play(16)}
        }
        CreateAssetEventModal {
            asset,
            open: open(),
            on_close: move |_| open.set(false),
        }
    }
}

#[component]
pub(crate) fn CreateAssetEventModal(
    asset: AssetResponse,
    open: bool,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let toaster = toaster();
    let mut event_type = use_signal(|| EventType::Manual);
    let mut extra = use_signal(|| "{}".to_string());
    let mut extra_error = use_signal(|| None::<String>);
    let mut partition_key = use_signal(String::new);
    let asset_id = asset.id;
    let name = asset.name.clone();
    let title = shell.t_args(
        "assets",
        "createEvent.title",
        &TranslateArgs::new().var("name", &name),
    );
    // `hasUpstreamDag`: exactly one distinct producing Dag.
    let mut upstream_dags: Vec<String> = asset
        .producing_tasks
        .iter()
        .map(|task| task.dag_id.clone())
        .collect();
    upstream_dags.sort();
    upstream_dags.dedup();
    let upstream_dag = upstream_dags
        .first()
        .filter(|_| upstream_dags.len() == 1)
        .cloned();

    let manual_title = shell.t("assets", "createEvent.success.manualTitle");
    let manual_description = shell.t("assets", "createEvent.success.manualDescription");
    let materialize_title = shell.t("assets", "createEvent.success.materializeTitle");
    let materialize_description = shell.t_args(
        "assets",
        "createEvent.success.materializeDescription",
        &TranslateArgs::new().var("dagId", upstream_dag.as_deref().unwrap_or_default()),
    );
    let manual = use_mutation(
        move |body: CreateAssetEventBody| async move {
            server_fns::create_asset_event(body)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![ASSET_LIST],
            on_success: Some(EventHandler::new(move |_: AssetEventResponse| {
                toaster.push(
                    ToastKind::Success,
                    manual_title.clone(),
                    manual_description.clone(),
                );
                on_close.call(());
            })),
            on_error: None,
        },
    );
    let materialize_title_for_success = materialize_title.clone();
    let materialize_description_for_success = materialize_description.clone();
    let materialize = use_mutation(
        move |id: i32| async move {
            server_fns::materialize_asset(id)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![ASSET_LIST],
            on_success: Some(EventHandler::new(move |_: String| {
                toaster.push(
                    ToastKind::Success,
                    materialize_title_for_success.clone(),
                    materialize_description_for_success.clone(),
                );
                on_close.call(());
            })),
            on_error: None,
        },
    );

    let manual_error = manual.error().map(api_error);
    let materialize_error = materialize.error().map(api_error);
    let pending = manual.is_pending() || materialize.is_pending();
    let invalid_json = shell.t("components", "configForm.invalidJson");
    let dialog_title = title.clone();
    let close_label = shell.t("components", "close");
    let footer = match event_type() {
        EventType::Manual => rsx! {
            Button {
                disabled: extra_error().is_some() || pending,
                onclick: move |_| {
                    if let Some(body) = manual_body(asset_id, &extra(), partition_key()) {
                        manual.mutate().call(body);
                    }
                },
                {fi_play(16)}
                "{shell.t(\"assets\", \"createEvent.button\")}"
            }
        },
        EventType::Materialize => {
            let upstream_for_click = upstream_dag.clone();
            rsx! {
            Button {
                disabled: upstream_for_click.is_none() || pending,
                onclick: move |_| {
                    if upstream_for_click.is_some() {
                        materialize.mutate().call(asset_id);
                    }
                },
                {fi_play(16)}
                "{shell.t(\"assets\", \"createEvent.materialize.label\")}"
            }
            }
        }
    };

    let materialize_description = match &upstream_dag {
        Some(dag) => shell.t_args(
            "assets",
            "createEvent.materialize.descriptionWithDag",
            &TranslateArgs::new().var("dagName", dag),
        ),
        None => shell.t("assets", "createEvent.materialize.description"),
    };
    let has_upstream = upstream_dag.is_some();
    let selected = event_type();
    let extra_value = extra();
    let partition_value = partition_key();
    let validation_message = invalid_json.clone();

    rsx! {
        Dialog {
            open,
            on_open_change: move |_| on_close.call(()),
            title: dialog_title,
            close_label,
            footer,
            div { class: "assets-event-form",
                div { class: "assets-radio-cards", role: "radiogroup",
                    label {
                        class: if selected == EventType::Materialize {
                            "assets-radio-card assets-radio-card--selected"
                        } else {
                            "assets-radio-card"
                        },
                        input {
                            r#type: "radio",
                            name: "asset-event-type",
                            value: "materialize",
                            checked: selected == EventType::Materialize,
                            disabled: !has_upstream,
                            onchange: move |_| event_type.set(EventType::Materialize),
                        }
                        span { class: "assets-radio-card-label",
                            "{shell.t(\"assets\", \"createEvent.materialize.label\")}"
                        }
                        span { class: "assets-radio-card-description", "{materialize_description}" }
                    }
                    label {
                        class: if selected == EventType::Manual {
                            "assets-radio-card assets-radio-card--selected"
                        } else {
                            "assets-radio-card"
                        },
                        input {
                            r#type: "radio",
                            name: "asset-event-type",
                            value: "manual",
                            checked: selected == EventType::Manual,
                            onchange: move |_| event_type.set(EventType::Manual),
                        }
                        span { class: "assets-radio-card-label",
                            "{shell.t(\"assets\", \"createEvent.manual.label\")}"
                        }
                        span { class: "assets-radio-card-description",
                            "{shell.t(\"assets\", \"createEvent.manual.description\")}"
                        }
                    }
                }
                if selected == EventType::Manual {
                    div { class: "assets-field",
                        label { class: "assets-field-label",
                            "{shell.t(\"assets\", \"createEvent.manual.extra\")}"
                        }
                        textarea {
                            class: "airflow-textarea airflow-json-editor",
                            rows: 6,
                            value: extra_value,
                            oninput: move |event| {
                                let text = event.value();
                                let error = match serde_json::from_str::<Value>(&text) {
                                    Ok(Value::Object(_)) => None,
                                    Ok(_) => Some(
                                        validation_message.replace("{{errorMessage}}", "expected an object"),
                                    ),
                                    Err(error) => Some(validation_message.replace("{{errorMessage}}", &error.to_string())),
                                };
                                extra_error.set(error);
                                extra.set(text);
                            },
                        }
                        if let Some(error) = extra_error() {
                            p { class: "assets-field-error", "{error}" }
                        }
                    }
                    div { class: "assets-field",
                        label { class: "assets-field-label",
                            "{shell.t(\"common\", \"dagRun.partitionKey\")}"
                        }
                        input {
                            class: "airflow-input",
                            value: partition_value,
                            oninput: move |event| partition_key.set(event.value()),
                        }
                    }
                    if let Some(error) = manual_error.clone() {
                        ErrorAlert { error }
                    }
                }
                if selected == EventType::Materialize
                    && let Some(error) = materialize_error.clone()
                {
                    ErrorAlert { error }
                }
            }
        }
    }
}

/// The manual request body; `partition_key` follows `toNullablePartitionKey` (empty is null).
fn manual_body(asset_id: i32, extra: &str, partition_key: String) -> Option<CreateAssetEventBody> {
    let Value::Object(extra) = serde_json::from_str::<Value>(extra).ok()? else {
        return None;
    };
    Some(CreateAssetEventBody {
        asset_id,
        partition_key: (!partition_key.is_empty()).then_some(partition_key),
        extra,
    })
}

fn api_error(error: QueryError) -> ApiError {
    ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    }
}

fn fi_play(size: u32) -> Element {
    rsx! {
        svg {
            width: size,
            height: size,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_body_requires_an_object_and_nulls_an_empty_partition_key() {
        let body = manual_body(7, r#"{"a":1}"#, String::new()).expect("body");
        assert_eq!(body.asset_id, 7);
        assert_eq!(body.partition_key, None);
        assert_eq!(body.extra.get("a"), Some(&Value::from(1)));
        assert!(manual_body(7, "[]", String::new()).is_none());
        assert!(manual_body(7, "{", String::new()).is_none());
        assert_eq!(
            manual_body(7, "{}", "2026-01-01".to_string())
                .expect("body")
                .partition_key
                .as_deref(),
            Some("2026-01-01")
        );
    }
}
