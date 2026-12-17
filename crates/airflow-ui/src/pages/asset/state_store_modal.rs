//! The asset state store dialogs (`pages/Asset/AssetStateStore/*Button.tsx`).
//!
//! The add/edit dialog is the reference's two fields: a key (fixed in edit mode) and a value typed
//! as JSON; Save is disabled until the value parses and, in add mode, the key is not empty. The
//! delete and clear-all buttons share the kit confirmation modal.
//!
//! Stand-ins: `JsonEditor` (Monaco) is a plain textarea; the edit dialog reuses the value the list
//! row already rendered instead of re-reading the single entry.

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{Button, ButtonVariant, ConfirmationModal, Dialog, Palette, ToastKind};
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::error::QueryError;
use crate::data::hooks::use_query_client;
use crate::data::server_fns::asset as asset_api;
use crate::data::server_fns::asset::AssetStateStoreBody;
use crate::shell::{use_shell, use_toaster};

/// Parses the value field; the reference requires a non-empty JSON document.
pub(crate) fn parse_value(raw: &str) -> Option<Value> {
    if raw.trim().is_empty() {
        return None;
    }
    let value: Value = serde_json::from_str(raw).ok()?;
    (!value.is_null()).then_some(value)
}

/// The add/edit dialog.
#[component]
pub(crate) fn AssetStateStoreModal(
    asset_id: String,
    is_edit: bool,
    #[props(default)] store_key: Option<String>,
    #[props(default)] initial_value: Option<Value>,
    open: bool,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let toaster = use_toaster();
    let mut key = use_signal(|| store_key.clone().unwrap_or_default());
    let mut value = use_signal(|| {
        initial_value
            .as_ref()
            .map(|value| serde_json::to_string_pretty(value).unwrap_or_default())
            .unwrap_or_default()
    });
    let can_save = parse_value(&value()).is_some() && (is_edit || !key().trim().is_empty());

    let title = shell.t(
        "assets",
        if is_edit {
            "assetStateStore.edit"
        } else {
            "assetStateStore.add"
        },
    );
    let operation = if is_edit { "update" } else { "create" };
    let resource_name = shell.t("assets", "assetStateStore.title");
    let success_title = shell.t_args(
        "common",
        &format!("toaster.{operation}.success.title"),
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let success_description = shell.t_args(
        "common",
        &format!("toaster.{operation}.success.description"),
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let error_title = shell.t_args(
        "common",
        &format!("toaster.{operation}.error"),
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let save = {
        let asset_id = asset_id.clone();
        let on_close = on_close;
        move |_| {
            let Some(parsed) = parse_value(&value()) else {
                return;
            };
            let asset_id = asset_id.clone();
            let store_key = key();
            let client = client.clone();
            let success_title = success_title.clone();
            let success_description = success_description.clone();
            let error_title = error_title.clone();
            spawn(async move {
                match asset_api::set_asset_state_store(
                    asset_id,
                    store_key,
                    AssetStateStoreBody { value: parsed },
                )
                .await
                {
                    Ok(()) => {
                        client.invalidate(asset_api::ASSET_STATE_STORE);
                        on_close.call(());
                        toaster.push(ToastKind::Success, success_title, success_description);
                    }
                    Err(error) => {
                        let error = QueryError::from_server_fn(error);
                        client.observe_mutation_failure(&error);
                        if error.status != Some(403) {
                            toaster.push(ToastKind::Error, error_title, error.message);
                        }
                    }
                }
            });
        }
    };
    rsx! {
        Dialog {
            open,
            title: Some(title),
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            size: airflow_ui_kit::DialogSize::Xl,
            footer: rsx! {
                Button { disabled: !can_save, onclick: save, "{shell.t(\"common\", \"modal.save\")}" }
            },
            div { class: "asset-store-form",
                div { class: "asset-store-field",
                    p { class: "asset-store-label", "{shell.t(\"common\", \"key\")}" }
                    if is_edit {
                        p { class: "asset-store-readonly", "{store_key.clone().unwrap_or_default()}" }
                    } else {
                        input {
                            class: "asset-store-input",
                            r#type: "text",
                            value: "{key}",
                            oninput: move |event| key.set(event.value()),
                        }
                    }
                }
                div { class: "asset-store-field",
                    p { class: "asset-store-label", "{shell.t(\"common\", \"value\")}" }
                    textarea {
                        class: "asset-store-textarea",
                        rows: "6",
                        value: "{value}",
                        oninput: move |event| value.set(event.value()),
                    }
                }
            }
        }
    }
}

/// The add button and its dialog.
#[component]
pub(crate) fn AddAssetStateStoreButton(asset_id: String, on_saved: EventHandler<()>) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let label = shell.t("assets", "assetStateStore.add");
    rsx! {
        Button {
            onclick: move |_| open.set(true),
            {plus_icon()}
            "{label}"
        }
        AssetStateStoreModal {
            asset_id,
            is_edit: false,
            open: open(),
            on_close: move |_| {
                open.set(false);
                on_saved.call(());
            },
        }
    }
}

/// The per-row edit button and its dialog.
#[component]
pub(crate) fn EditAssetStateStoreButton(
    asset_id: String,
    store_key: String,
    value: Value,
    on_saved: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let label = shell.t("assets", "assetStateStore.edit");
    rsx! {
        Button {
            variant: ButtonVariant::Ghost,
            class: "airflow-icon-button",
            aria_label: label.clone(),
            title: label,
            onclick: move |_| open.set(true),
            {edit_icon()}
        }
        AssetStateStoreModal {
            asset_id,
            is_edit: true,
            store_key: Some(store_key),
            initial_value: Some(value),
            open: open(),
            on_close: move |_| {
                open.set(false);
                on_saved.call(());
            },
        }
    }
}

/// The per-row delete button and its confirmation.
#[component]
pub(crate) fn DeleteAssetStateStoreButton(
    asset_id: String,
    store_key: String,
    on_deleted: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let label = shell.t("assets", "assetStateStore.delete");
    let resource_name = shell.t("assets", "assetStateStore.title");
    let success_title = shell.t_args(
        "common",
        "toaster.delete.success.title",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.delete.success.description",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.delete.error",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let on_deleted = on_deleted;
    let key = store_key;
    let confirm = move |_| {
        let asset_id = asset_id.clone();
        let key = key.clone();
        let client = client.clone();
        let success_title = success_title.clone();
        let success_description = success_description.clone();
        let error_title = error_title.clone();
        spawn(async move {
            match asset_api::delete_asset_state_store(asset_id, Some(key)).await {
                Ok(()) => {
                    client.invalidate(asset_api::ASSET_STATE_STORE);
                    on_deleted.call(());
                    toaster.push(ToastKind::Success, success_title, success_description);
                }
                Err(error) => {
                    let error = QueryError::from_server_fn(error);
                    client.observe_mutation_failure(&error);
                    if error.status != Some(403) {
                        toaster.push(ToastKind::Error, error_title, error.message);
                    }
                }
            }
        });
    };
    rsx! {
        Button {
            variant: ButtonVariant::Ghost,
            palette: Palette::Danger,
            class: "airflow-icon-button",
            aria_label: label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {trash_icon()}
        }
        ConfirmationModal {
            open: open(),
            header: label.clone(),
            confirm_label: label.clone(),
            cancel_label: shell.t("common", "cancel"),
            on_open_change: move |next| open.set(next),
            on_confirm: confirm,
            p { "{shell.t(\"assets\", \"assetStateStore.deleteWarning\")}" }
        }
    }
}

/// The clear-all button (only rendered when the store has entries) and its confirmation.
#[component]
pub(crate) fn ClearAllAssetStateStoreButton(asset_id: String, on_cleared: EventHandler<()>) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let label = shell.t("assets", "assetStateStore.clearAll.title");
    let resource_name = shell.t("assets", "assetStateStore.clearAll.resource");
    let success_title = shell.t_args(
        "common",
        "toaster.delete.success.title",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.delete.success.description",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.delete.error",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let on_cleared = on_cleared;
    let confirm = move |_| {
        let asset_id = asset_id.clone();
        let client = client.clone();
        let success_title = success_title.clone();
        let success_description = success_description.clone();
        let error_title = error_title.clone();
        spawn(async move {
            match asset_api::delete_asset_state_store(asset_id, None).await {
                Ok(()) => {
                    client.invalidate(asset_api::ASSET_STATE_STORE);
                    on_cleared.call(());
                    toaster.push(ToastKind::Success, success_title, success_description);
                }
                Err(error) => {
                    let error = QueryError::from_server_fn(error);
                    client.observe_mutation_failure(&error);
                    if error.status != Some(403) {
                        toaster.push(ToastKind::Error, error_title, error.message);
                    }
                }
            }
        });
    };
    rsx! {
        Button {
            variant: ButtonVariant::Outline,
            palette: Palette::Danger,
            onclick: move |_| open.set(true),
            {trash_icon()}
            "{label}"
        }
        ConfirmationModal {
            open: open(),
            header: label.clone(),
            confirm_label: label.clone(),
            cancel_label: shell.t("common", "cancel"),
            on_open_change: move |next| open.set(next),
            on_confirm: confirm,
            p { "{shell.t(\"assets\", \"assetStateStore.clearAll.warning\")}" }
        }
    }
}

fn plus_icon() -> Element {
    icon("M12 5v14M5 12h14")
}

fn edit_icon() -> Element {
    icon("M17 3a2.85 2.83 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5Z")
}

fn trash_icon() -> Element {
    icon("M3 6h18M8 6V4a1 1 0 0 1 1-1h6a1 1 0 0 1 1 1v2m3 0v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6M10 11v6M14 11v6")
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_json_values_are_savable() {
        assert_eq!(parse_value("{}"), Some(serde_json::json!({})));
        assert_eq!(parse_value(" 42 "), Some(serde_json::json!(42)));
        assert_eq!(parse_value(""), None);
        assert_eq!(parse_value("   "), None);
        assert_eq!(parse_value("null"), None);
        assert_eq!(parse_value("{"), None);
    }
}
