//! The add/edit form and delete confirmation for the Pools page.
//!
//! Ports `pages/Pools/PoolForm.tsx`, `AddPoolButton.tsx`, `EditPoolButton.tsx` and
//! `DeletePoolButton.tsx` of Apache Airflow 3.4.0.

use airflow_ui_api::dto::admin::PoolResponse;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    ApiError, Button, ButtonSize, ButtonVariant, Dialog, ErrorAlert, Palette, ToastKind,
};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::data::operations::POOL_LIST;
use crate::data::server_fns::{self, PoolBody, PoolUpdate};
use crate::shell::{use_shell, use_toaster};

/// The minimum accepted slots value; `-1` means unlimited (`PoolForm.tsx:50`).
const POOL_SLOTS_MIN: i64 = -1;

/// The per-row edit action and its dialog.
#[component]
pub(crate) fn EditPoolDialog(
    pool: PoolResponse,
    label: String,
    #[props(default)] multi_team: bool,
) -> Element {
    let mut open = use_signal(|| false);
    let mut open_signal = open;
    rsx! {
        Button {
            size: ButtonSize::Sm,
            variant: ButtonVariant::Ghost,
            "aria-label": label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {fi_edit(14)}
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: label.clone(),
            PoolForm {
                initial: Some(pool.clone()),
                on_done: move |_| open_signal.set(false),
                multi_team,
            }
        }
    }
}

/// The per-row delete action, its confirmation and the toast on success.
#[component]
pub(crate) fn DeletePoolDialog(pool_name: String, label: String) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let name = pool_name.clone();
    let resource_name = shell.t("admin", "pools.pool_one");
    let delete_title = shell.t_args(
        "common",
        "toaster.delete.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let delete_description = shell.t_args(
        "common",
        "toaster.delete.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let delete_error = shell.t_args(
        "common",
        "toaster.delete.error",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let delete = use_mutation(
        move |()| {
            let name = name.clone();
            async move {
                server_fns::delete_pool(name)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![POOL_LIST],
            on_success: Some(EventHandler::new(move |()| {
                toaster.push(
                    ToastKind::Success,
                    delete_title.clone(),
                    delete_description.clone(),
                );
                open_for_success.set(false);
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                if error.status != Some(403) {
                    toaster.push(
                        ToastKind::Error,
                        delete_error.clone(),
                        error.message.clone(),
                    );
                }
            })),
        },
    );
    let is_deleting = delete.is_pending();
    let confirm_name = pool_name.clone();
    let delete_confirmation = shell.t_args(
        "common",
        "modal.delete.confirmation",
        &TranslateArgs::new().var("resourceName", &confirm_name),
    );
    let delete_warning = shell.t("admin", "pools.delete.warning");
    let delete_button = shell.t("common", "modal.delete.button");
    let cancel_button = shell.t("common", "modal.cancel");
    rsx! {
        Button {
            size: ButtonSize::Sm,
            variant: ButtonVariant::Ghost,
            palette: Palette::Danger,
            "aria-label": label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {fi_trash(14)}
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: label.clone(),
            "data-testid": "delete-dialog",
            footer: rsx! {
                Button {
                    palette: Palette::Danger,
                    disabled: is_deleting,
                    "data-testid": "delete-confirm-button",
                    onclick: move |_| delete.mutate().call(()),
                    {fi_trash(14)}
                    "{delete_button}"
                }
                Button {
                    variant: ButtonVariant::Outline,
                    disabled: is_deleting,
                    "data-testid": "delete-cancel-button",
                    onclick: move |_| open.set(false),
                    "{cancel_button}"
                }
            },
            p { "{delete_confirmation}" }
            p { class: "pools-delete-warning", "{delete_warning}" }
        }
    }
}

/// The add action and its dialog.
#[component]
pub(crate) fn AddPoolButton(#[props(default)] multi_team: bool) -> Element {
    let shell = use_shell();
    let label = shell.t("admin", "pools.add");
    let mut open = use_signal(|| false);
    let mut open_signal = open;
    rsx! {
        Button {
            onclick: move |_| open.set(true),
            {fi_plus(14)}
            "{label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: label.clone(),
            PoolForm {
                initial: None,
                on_done: move |_| open_signal.set(false),
                multi_team,
            }
        }
    }
}

/// The dialog body, field rules and save/reset footer (`PoolForm.tsx:52-183`).
#[component]
fn PoolForm(
    initial: Option<PoolResponse>,
    on_done: EventHandler<()>,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let team_options = crate::pages::teams::use_team_options(multi_team)?;
    let initial_name = initial
        .as_ref()
        .map(|pool| pool.name.clone())
        .unwrap_or_default();
    let initial_slots = initial.as_ref().map(|pool| pool.slots).unwrap_or(0);
    let initial_description = initial
        .as_ref()
        .and_then(|pool| pool.description.clone())
        .unwrap_or_default();
    let initial_include_deferred = initial
        .as_ref()
        .map(|pool| pool.include_deferred)
        .unwrap_or(false);
    let initial_team = crate::pages::teams::initial_team(
        initial.as_ref().and_then(|pool| pool.team_name.as_deref()),
        multi_team,
    );
    let is_edit = initial.is_some();

    let mut name = use_signal(|| initial_name.clone());
    let mut slots = use_signal(|| initial_slots.to_string());
    let mut description = use_signal(|| initial_description.clone());
    let mut include_deferred = use_signal(|| initial_include_deferred);
    let mut team_name = use_signal(|| initial_team.clone());
    // react-hook-form only surfaces `fieldState.error` after the field is touched; the initial
    // empty name keeps the dialog quiet while leaving Save disabled (`PoolForm.tsx:71-104`).
    let mut name_touched = use_signal(|| false);
    let mut slots_touched = use_signal(|| false);

    let slot_text = slots();
    let parsed_slots = slot_text.trim().parse::<i64>().ok();
    let slots_error = match parsed_slots {
        None => Some(shell.t_args(
            "common",
            "validation.mustBeValidNumber",
            &TranslateArgs::new(),
        )),
        Some(value) if value < POOL_SLOTS_MIN => Some(shell.t_args(
            "common",
            "validation.mustBeAtLeast",
            &TranslateArgs::new().var("min", POOL_SLOTS_MIN),
        )),
        Some(_) => None,
    };
    let name_now = name();
    let name_error = if name_now.is_empty() {
        Some(shell.t("admin", "pools.form.nameRequired"))
    } else if name_now.chars().count() > 256 {
        Some(shell.t("admin", "pools.form.nameMaxLength"))
    } else {
        None
    };
    let valid = name_error.is_none() && slots_error.is_none();
    let team_now = team_name();
    let dirty = name_now != initial_name
        || parsed_slots != Some(initial_slots)
        || description() != initial_description
        || include_deferred() != initial_include_deferred
        || team_now != initial_team;

    let body = move || {
        let team = team_name();
        PoolBody {
            name: name(),
            slots: parsed_slots.unwrap_or_default(),
            description: Some(description()).filter(|value| !value.is_empty()),
            include_deferred: include_deferred(),
            team_name: (!team.is_empty()).then_some(team),
        }
    };
    let resource_name = shell.t("admin", "pools.pool_one");
    let create_title = shell.t_args(
        "common",
        "toaster.create.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let create_description = shell.t_args(
        "common",
        "toaster.create.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let update_title = shell.t_args(
        "common",
        "toaster.update.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let update_description = shell.t_args(
        "common",
        "toaster.update.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let edit_name = initial_name.clone();
    let add = use_mutation(
        move |body: PoolBody| async move {
            server_fns::create_pool(body)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![POOL_LIST],
            on_success: Some(EventHandler::new(move |_: PoolResponse| {
                toaster.push(
                    ToastKind::Success,
                    create_title.clone(),
                    create_description.clone(),
                );
                on_done.call(());
            })),
            ..Default::default()
        },
    );
    let edit_initial_description = initial_description.clone();
    let edit_initial_team = initial_team.clone();
    let edit = use_mutation(
        move |body: PoolBody| {
            let edit_name = edit_name.clone();
            let update = pool_update(
                initial_slots,
                &edit_initial_description,
                initial_include_deferred,
                &edit_initial_team,
                body,
            );
            async move {
                server_fns::update_pool(edit_name, update)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![POOL_LIST],
            on_success: Some(EventHandler::new(move |_: PoolResponse| {
                toaster.push(
                    ToastKind::Success,
                    update_title.clone(),
                    update_description.clone(),
                );
                on_done.call(());
            })),
            ..Default::default()
        },
    );
    let pending = if is_edit {
        edit.is_pending()
    } else {
        add.is_pending()
    };
    let error = if is_edit { edit.error() } else { add.error() };
    let save_disabled = pending || !dirty || !valid;

    let save = move |_| {
        if save_disabled {
            return;
        }
        let body = body();
        if is_edit {
            edit.mutate().call(body);
        } else {
            add.mutate().call(body);
        }
    };
    let description_disabled = initial_name == "default_pool";
    let reset = move |_| {
        name.set(initial_name.clone());
        slots.set(initial_slots.to_string());
        description.set(initial_description.clone());
        include_deferred.set(initial_include_deferred);
        team_name.set(initial_team.clone());
        name_touched.set(false);
        slots_touched.set(false);
        add.reset();
        edit.reset();
    };

    let name_label = shell.t("admin", "columns.name");
    let slots_label = shell.t("admin", "pools.form.slots");
    let slots_helper = shell.t("admin", "pools.form.slotsHelperText");
    let description_label = shell.t("admin", "columns.description");
    let include_deferred_label = shell.t("admin", "pools.form.includeDeferred");
    let checkbox_label = shell.t("admin", "pools.form.checkbox");
    let reset_label = shell.t("common", "reset");
    let save_label = shell.t("admin", "formActions.save");
    rsx! {
        div { class: "pools-field",
            label { class: "pools-field-label", r#for: "pool-name",
                "{name_label}"
                span { class: "airflow-field-required", aria_hidden: "true", "*" }
            }
            input {
                id: "pool-name",
                class: "airflow-input",
                r#type: "text",
                value: name(),
                disabled: is_edit,
                required: true,
                aria_invalid: name_touched() && name_error.is_some(),
                oninput: move |event| {
                    name_touched.set(true);
                    name.set(event.value());
                },
            }
            if let Some(error) = name_error.clone().filter(|_| name_touched()) {
                div { class: "airflow-field-error", role: "alert", "{error}" }
            }
        }
        div { class: "pools-field pools-field--spaced",
            label { class: "pools-field-label", r#for: "pool-slots",
                "{slots_label}"
            }
            input {
                id: "pool-slots",
                class: "airflow-input",
                r#type: "number",
                min: "-1",
                value: slot_text,
                aria_invalid: slots_touched() && slots_error.is_some(),
                oninput: move |event| {
                    slots_touched.set(true);
                    slots.set(event.value());
                },
            }
            if let Some(error) = slots_error.clone().filter(|_| slots_touched()) {
                div { class: "airflow-field-error", role: "alert", "{error}" }
            } else {
                div { class: "airflow-field-helper",
                    "{slots_helper}"
                }
            }
        }
        div { class: "pools-field pools-field--spaced",
            label { class: "pools-field-label", r#for: "pool-description",
                "{description_label}"
            }
            textarea {
                id: "pool-description",
                class: "airflow-textarea",
                rows: 2,
                value: description(),
                disabled: description_disabled,
                oninput: move |event| description.set(event.value()),
            }
        }
        div { class: "pools-field pools-field--spaced",
            span { class: "pools-field-label", "{include_deferred_label}" }
            label { class: "airflow-checkbox",
                input {
                    class: "airflow-checkbox-input",
                    r#type: "checkbox",
                    checked: include_deferred(),
                    onchange: move |event| include_deferred.set(event.checked()),
                }
                span { class: "airflow-checkbox-control", aria_hidden: "true", {fi_check(12)} }
                span { class: "airflow-checkbox-label", "{checkbox_label}" }
            }
        }
        if multi_team {
            div { class: "pools-field pools-field--spaced",
                crate::pages::teams::TeamSelector {
                    value: team_now,
                    options: team_options,
                    on_change: move |value| team_name.set(value),
                }
            }
        }
        if let Some(error) = error {
            div { class: "pools-form-error",
                ErrorAlert {
                    error: ApiError {
                        status: error.status.unwrap_or(0),
                        message: error.message.clone(),
                        detail: None,
                    },
                }
            }
        }
        div { class: "pools-form-footer",
            div { class: "pools-form-footer-row",
                if dirty {
                    Button {
                        variant: ButtonVariant::Outline,
                        onclick: reset,
                        "{reset_label}"
                    }
                }
                span { class: "pools-form-spacer" }
                Button {
                    disabled: save_disabled,
                    onclick: save,
                    {fi_save(14)}
                    "{save_label}"
                }
            }
        }
    }
}

fn icon(size: u32, view_box: &str, path: Element) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "{view_box}",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            {path}
        }
    }
}

/// `FiEdit` (react-icons 5.7.0).
fn fi_edit(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M11 4H4a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-7" }
            path { d: "M18.5 2.5a2.121 2.121 0 0 1 3 3L12 15l-4 1 1-4 9.5-9.5z" }
        },
    )
}

/// `FiTrash2` (react-icons 5.7.0).
fn fi_trash(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            polyline { points: "3 6 5 6 21 6" }
            path { d: "M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6m3 0V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2" }
            line { x1: "10", y1: "11", x2: "10", y2: "17" }
            line { x1: "14", y1: "11", x2: "14", y2: "17" }
        },
    )
}

/// `MdAdd` (react-icons 5.7.0).
fn fi_plus(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M19 13h-6v6h-2v-6H5v-2h6V5h2v6h6v2z" }
        },
    )
}

/// `FiSave` (react-icons 5.7.0).
fn fi_save(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2z" }
            polyline { points: "17 21 17 13 7 13 7 21" }
            polyline { points: "7 3 7 8 15 8" }
        },
    )
}

/// `LuCheck` (lucide 0.468.0), used by the checkbox control.
fn fi_check(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M20 6 9 17l-5-5" }
        },
    )
}

/// `useEditPool`'s `updateMask`: only the fields whose value differs from the opened pool.
fn pool_update(
    initial_slots: i64,
    initial_description: &str,
    initial_include_deferred: bool,
    initial_team: &str,
    body: PoolBody,
) -> PoolUpdate {
    let description = body.description.unwrap_or_default();
    let description_changed = description != initial_description;
    let clear_description = description_changed && description.is_empty();
    let team = body.team_name.as_deref().unwrap_or_default();
    let team_changed = team != initial_team;
    PoolUpdate {
        name: body.name,
        slots: (body.slots != initial_slots).then_some(body.slots),
        description: (description_changed && !description.is_empty()).then_some(description),
        clear_description,
        include_deferred: (body.include_deferred != initial_include_deferred)
            .then_some(body.include_deferred),
        team_name: (team_changed && !team.is_empty()).then_some(team.to_string()),
        clear_team: team_changed && team.is_empty(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(slots: i64, description: Option<&str>, include_deferred: bool) -> PoolBody {
        PoolBody {
            name: "p".into(),
            slots,
            description: description.map(str::to_string),
            include_deferred,
            team_name: None,
        }
    }

    fn team_body(team: Option<&str>) -> PoolBody {
        let mut body = body(10, Some("old"), false);
        body.team_name = team.map(str::to_string);
        body
    }

    #[test]
    fn unchanged_fields_are_left_out_of_the_update_mask() {
        let update = pool_update(10, "old", false, "", body(10, Some("old"), false));
        assert_eq!(update.slots, None);
        assert_eq!(update.description, None);
        assert!(!update.clear_description);
        assert_eq!(update.include_deferred, None);
        assert_eq!(update.team_name, None);
        assert!(!update.clear_team);
    }

    #[test]
    fn only_the_changed_fields_and_an_explicit_clear_are_sent() {
        let update = pool_update(10, "old", false, "", body(25, Some("old"), true));
        assert_eq!(update.slots, Some(25));
        assert_eq!(update.description, None);
        assert_eq!(update.include_deferred, Some(true));

        let cleared = pool_update(10, "old", false, "", body(10, None, false));
        assert_eq!(cleared.description, None);
        assert!(cleared.clear_description);
    }

    #[test]
    fn team_changes_are_sent_and_an_explicit_clear_is_flagged() {
        let unchanged = pool_update(10, "old", false, "team_a", team_body(Some("team_a")));
        assert_eq!(unchanged.team_name, None);
        assert!(!unchanged.clear_team);

        let changed = pool_update(10, "old", false, "team_a", team_body(Some("team_b")));
        assert_eq!(changed.team_name.as_deref(), Some("team_b"));
        assert!(!changed.clear_team);

        let cleared = pool_update(10, "old", false, "team_a", team_body(None));
        assert_eq!(cleared.team_name, None);
        assert!(cleared.clear_team);
    }

    #[test]
    fn pool_bodies_drop_an_empty_description_like_use_add_pool() {
        let body = PoolBody {
            name: "p".into(),
            slots: 1,
            description: Some(String::new()).filter(|value| !value.is_empty()),
            include_deferred: false,
            team_name: None,
        };
        assert_eq!(body.description, None);
    }
}

#[cfg(all(test, feature = "server"))]
mod ssr_tests {
    use super::*;
    use crate::pages::teams::test_support::{TeamFixture, render};

    fn pool(team_name: Option<&str>) -> PoolResponse {
        PoolResponse {
            name: "p".into(),
            slots: 1,
            description: None,
            include_deferred: false,
            occupied_slots: 0,
            running_slots: 0,
            queued_slots: 0,
            scheduled_slots: 0,
            open_slots: 1,
            deferred_slots: 0,
            team_name: team_name.map(str::to_string),
        }
    }

    #[component]
    fn OffProbe() -> Element {
        rsx! {
            TeamFixture {
                PoolForm { initial: None, on_done: move |_| {}, multi_team: false }
            }
        }
    }

    #[component]
    fn OnProbe() -> Element {
        rsx! {
            TeamFixture {
                PoolForm { initial: None, on_done: move |_| {}, multi_team: true }
            }
        }
    }

    #[component]
    fn EditOnProbe() -> Element {
        rsx! {
            TeamFixture {
                PoolForm {
                    initial: Some(pool(Some("team_a"))),
                    on_done: move |_| {},
                    multi_team: true,
                }
            }
        }
    }

    #[tokio::test]
    async fn ssr_renders_the_team_selector_only_when_multi_team_is_on() {
        let off = render(OffProbe).await;
        assert!(!off.contains("team-selector"), "{off}");
        assert!(!off.contains("Select a team"), "{off}");
        assert!(!off.contains("Optional. Restrict"), "{off}");

        let on = render(OnProbe).await;
        assert!(on.contains(r#"data-testid="team-selector""#), "{on}");
        assert!(on.contains(">Team</label>"), "{on}");
        assert!(on.contains(">Select a team</option>"), "{on}");
        assert!(on.contains("Optional. Restrict usage to a specific team."), "{on}");
        assert!(on.contains(r#"<option value="team_a""#), "{on}");
        assert!(on.contains(r#"<option value="team_b""#), "{on}");

        let edit = render(EditOnProbe).await;
        assert!(
            edit.contains(r#"<option value="team_a" selected"#),
            "{edit}"
        );
    }
}
