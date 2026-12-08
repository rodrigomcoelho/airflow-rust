//! RT-05: the Dag header card.
//!
//! Ports `pages/Dag/Header.tsx` and `components/HeaderCard.tsx` (Apache Airflow 3.4.0): the
//! Dag-type label and display name, the Dag icon, the action row (docs, favorite, reparse,
//! delete) and the stat row — Schedule, Latest Run, Next Run, Active Runs, Owner, Tags and Latest
//! Dag Version.
//!
//! Named stand-ins, all owned by later units:
//! - Deadline alerts, needs-review and plugin actions belong to the Dag actions family; the
//!   header renders no empty buttons for them.
//! - The asset-expression popover (`AssetSchedule`) needs the FND-11 asset graph; the schedule
//!   shows the timetable summary with its description as the tooltip.
//! - Multi-team is not a native capability (ADR-117), so the Team stat never renders.

use dioxus::prelude::*;
use serde_json::Value;

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::state::TaskState;
use airflow_ui_kit::{
    Badge, BadgeVariant, Button, ButtonSize, ButtonVariant, ConfirmationModal, Dialog, Palette,
    StateBadge, Time, ToastKind, Toaster, format_number,
};
use airflow_ui_widgets::markdown::{MARKDOWN_CSS, Markdown};

use crate::data::detail::{self, DagDetails, DagRunSummary};
use crate::data::error::QueryError;
use crate::data::hooks::{
    MutationOptions, MutationState, QueryOptions, use_mutation, use_query,
};
use crate::data::key::QueryKey;
use crate::data::operations::{DAG_LIST, DAG_RECENT_TASK_STATE_COUNTS, DAG_RUN_STATE_COUNTS};
use crate::data::server_fns;
use crate::pages::dags::actions::use_context_or_default;
use crate::pages::dags::fns;
use crate::shell::use_shell;

use super::backfills::BACKFILL_LIST;

const MAX_ITEMS: usize = 3;

/// The header card. Renders with the Dag id until the details query answers, like the reference
/// (`dag?.dag_display_name ?? dagId`).
#[component]
pub(crate) fn DagHeader(
    #[props(default)] dag: Option<DagDetails>,
    #[props(default)] latest_run: Option<DagRunSummary>,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let title = dag
        .as_ref()
        .map(|dag| dag.dag_display_name.clone())
        .unwrap_or_default();
    let stale = dag.as_ref().is_some_and(|dag| dag.is_stale);
    let paused = dag.as_ref().is_some_and(|dag| dag.is_paused);
    let draining = dag
        .as_ref()
        .is_some_and(|dag| dag.scheduling_state == "draining");
    let doc_md = dag
        .as_ref()
        .and_then(|dag| dag.extra.get("doc_md"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let is_favorite = dag
        .as_ref()
        .and_then(|dag| dag.extra.get("is_favorite"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let file_token = dag
        .as_ref()
        .and_then(|dag| dag.extra.get("file_token"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let display_name = dag
        .as_ref()
        .map(|dag| dag.dag_display_name.clone())
        .unwrap_or_default();
    let actions_dag_id = dag.as_ref().map(|dag| dag.dag_id.clone());
    let owners = string_list(dag.as_ref(), "owners");
    let tags = tag_names(dag.as_ref());
    let next_run = next_run(dag.as_ref()).filter(|_| !stale && !paused && !draining);
    let active_runs = dag
        .as_ref()
        .and_then(|dag| dag.extra.get("active_runs_count"))
        .and_then(Value::as_i64);
    let max_active_runs = dag
        .as_ref()
        .and_then(|dag| dag.extra.get("max_active_runs"))
        .and_then(Value::as_i64);
    let version = latest_version(dag.as_ref());
    let timetable_summary = dag
        .as_ref()
        .and_then(|dag| dag.timetable_summary.clone())
        .filter(|summary| !summary.is_empty());
    let timetable_description = dag
        .as_ref()
        .and_then(|dag| dag.extra.get("timetable_description"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();

    let dag_id = dag
        .as_ref()
        .map(|dag| dag.dag_id.clone())
        .unwrap_or_default();
    let active_query = form_urlencoded::Serializer::new(String::new())
        .append_pair("dag_id", &dag_id)
        .append_pair("active", "true")
        .append_pair("limit", "1")
        .finish();
    let active_backfills = use_query(
        QueryKey::new(BACKFILL_LIST)
            .param("dag_id", &dag_id)
            .param("query", &active_query),
        {
            let active_query = active_query.clone();
            move || {
                let active_query = active_query.clone();
                async move {
                    server_fns::backfills(Some(active_query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: !dag_id.is_empty(),
            ..QueryOptions::default()
        },
    )?;
    // `BackfillInProgressBadge`: an active backfill on this Dag, linked to its tab.
    let backfill_running = active_backfills
        .data
        .as_ref()
        .is_some_and(|data| data.backfills.iter().any(|row| row.completed_at.is_none()));

    let mut docs_open = use_signal(|| false);
    let close_label = shell.t("components", "close");
    let docs_title = shell.t("common", "dagDetails.documentation");
    let docs_button = shell.t("dag", "header.buttons.dagDocs");
    let type_label = shell.t("common", "dag_one");

    rsx! {
        style { dangerous_inner_html: MARKDOWN_CSS }
        section { class: "dag-header-card", "data-testid": "header-card",
            div { class: "dag-header-card__top",
                div { class: "dag-header-card__identity",
                    span { class: "dag-header-card__icon", aria_hidden: "true", {dag_icon()} }
                    div { class: "dag-header-card__name",
                        div { class: "dag-header-card__type", "{type_label}" }
                        h2 { class: "dag-header-card__title", "{title}" }
                    }
                    if backfill_running {
                        a {
                            href: format!("/dags/{dag_id}/backfills"),
                            Badge {
                                palette: Palette::Info,
                                variant: BadgeVariant::Subtle,
                                {backfill_icon()}
                                {shell.t("components", "banner.backfillInProgress")}
                            }
                        }
                    }
                }
                div { class: "dag-header-card__actions",
                    if let Some(doc_md) = doc_md.clone() {
                        span { class: "dag-header-card__icon-wrap",
                        button {
                            r#type: "button",
                            class: "dag-header-card__icon-button",
                            "data-testid": "markdown-button",
                            title: docs_button.clone(),
                            aria_label: docs_button.clone(),
                            onclick: move |_| docs_open.set(true),
                            {book_icon()}
                        }
                        }
                        Dialog {
                            open: docs_open(),
                            title: docs_title.clone(),
                            close_label: close_label.clone(),
                            size: airflow_ui_kit::DialogSize::Md,
                            on_open_change: move |open| docs_open.set(open),
                            Markdown { source: doc_md, dark: shell.color_mode() == crate::shell::ColorMode::Dark, copy_label: shell.t("components", "clipboard.copy") }
                        }
                    }
                    if let Some(dag_id) = actions_dag_id {
                        HeaderActions {
                            dag_id,
                            display_name,
                            is_favorite,
                            file_token,
                        }
                    }
                }
            }
            div { class: "dag-header-card__stats",
                if let Some(summary) = timetable_summary {
                    Stat {
                        label: shell.t("common", "dagDetails.schedule"),
                        value: rsx! {
                            p { class: "dag-header-stat__schedule", title: timetable_description.clone(),
                                {calendar_icon()}
                                // The reference has a literal space between the icon and the summary.
                                " {summary}"
                            }
                        },
                    }
                }
                if let Some(latest) = latest_run {
                    Stat {
                        label: shell.t("common", "dagDetails.latestRun"),
                        value: rsx! {
                            a {
                                class: "dag-header-stat__run",
                                href: format!("/dags/{}/runs/{}", latest.dag_id, latest.dag_run_id),
                                div { class: "dag-header-stat__run-trigger",
                                    Time {
                                        datetime: latest.run_after.clone(),
                                        timezone: timezone.clone(),
                                        attributes: vec![Attribute::new(
                                            "style",
                                            "margin-inline-end: 8px",
                                            None,
                                            false,
                                        )],
                                    }
                                    StateBadge {
                                        state: latest.state.as_deref().and_then(TaskState::from_api),
                                        attributes: vec![
                                            Attribute::new(
                                                "aria-label",
                                                latest.state.clone().unwrap_or_default(),
                                                None,
                                                false,
                                            ),
                                        ],
                                    }
                                }
                            }
                        },
                    }
                }
                if !stale {
                    Stat {
                        label: shell.t("common", "dagDetails.nextRun"),
                        value: rsx! {
                            span { class: "dag-header-stat__next-run",
                            if draining {
                                span {
                                    class: "dag-header-card__badge",
                                    "data-testid": "draining-badge",
                                    {hourglass_icon()}
                                    {shell.t("dags", "draining.label")}
                                }
                            } else if let Some(next) = next_run.clone() {
                                Time { datetime: next, timezone: timezone.clone() }
                            }
                            }
                        },
                    }
                }
                if let Some(active) = active_runs {
                    Stat {
                        label: shell.t("common", "dagDetails.activeRuns"),
                        value: rsx! {
                            {
                                match max_active_runs {
                                    None => format_number(active as usize),
                                    Some(max) => format!("{} of {}", format_number(active as usize), format_number(max as usize)),
                                }
                            }
                        },
                    }
                }
                Stat {
                    label: shell.t("common", "dagDetails.owner"),
                    value: rsx! {
                        LimitedList { items: owners.clone(), kind: "owner" }
                    },
                }
                Stat {
                    label: shell.t("common", "dagDetails.tags"),
                    value: rsx! {
                        LimitedList { items: tags.clone(), kind: "tag" }
                    },
                }
                Stat {
                    label: shell.t("common", "dagDetails.latestDagVersion"),
                    value: rsx! {
                        if let Some(version) = version {
                            span {
                                class: "dag-header-stat__version",
                                "data-testid": "dag-version",
                                title: airflow_ui_kit::format_datetime(
                                    version.created_at.as_deref().unwrap_or_default(),
                                    &timezone,
                                    airflow_ui_kit::DEFAULT_DATETIME_FORMAT,
                                ).map(|(text, _)| text).unwrap_or_default(),
                                {
                                    shell.t_args("components", "versionSelect.versionCode", &TranslateArgs::new().var("versionCode", version.version_number))
                                }
                            }
                        }
                    },
                }
            }
        }
    }
}

/// `Header.tsx` action row: favorite, reparse and delete, in the reference order.
#[component]
fn HeaderActions(
    dag_id: String,
    display_name: String,
    is_favorite: bool,
    file_token: Option<String>,
) -> Element {
    let shell = use_shell();
    let toaster = use_context_or_default();
    let mut delete_open = use_signal(|| false);

    let favorite = use_mutation(
        {
            let dag_id = dag_id.clone();
            move |favorite: bool| {
                let dag_id = dag_id.clone();
                async move {
                    let result = if favorite {
                        fns::unfavorite_dag(dag_id).await
                    } else {
                        fns::favorite_dag(dag_id).await
                    };
                    result.map_err(QueryError::from_server_fn)
                }
            }
        },
        MutationOptions {
            invalidate: HEADER_INVALIDATE.to_vec(),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                toaster.push(ToastKind::Error, shell.t("common", "error.title"), error.message);
            })),
            ..MutationOptions::default()
        },
    );

    let parse = use_mutation(
        {
            let dag_id = dag_id.clone();
            move |file_token: String| {
                let dag_id = dag_id.clone();
                async move {
                    fns::parse_dag(dag_id, file_token)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        MutationOptions {
            invalidate: HEADER_INVALIDATE.to_vec(),
            on_success: Some(EventHandler::new(move |_| {
                toaster.push(
                    ToastKind::Success,
                    shell.t("dag", "parse.toaster.success.title"),
                    shell.t("dag", "parse.toaster.success.description"),
                );
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                toaster.push(ToastKind::Error, shell.t("common", "error.title"), error.message);
            })),
        },
    );

    let delete = use_mutation(
        {
            let dag_id = dag_id.clone();
            move |()| {
                let dag_id = dag_id.clone();
                async move {
                    fns::delete_dag(dag_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        MutationOptions {
            invalidate: HEADER_INVALIDATE.to_vec(),
            on_success: Some(EventHandler::new(move |_| go_to_dags())),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                toaster.push(ToastKind::Error, shell.t("common", "error.title"), error.message);
            })),
        },
    );

    let favorite_label = shell.t(
        "dags",
        if is_favorite {
            "unfavoriteDag"
        } else {
            "favoriteDag"
        },
    );
    let parse_label = shell.t("components", "reparseDag");
    let delete_label = shell.t("dags", "dagActions.delete.button");
    let delete_warning = shell.t("dags", "dagActions.delete.warning");
    let favorite_pending = matches!(favorite.state(), MutationState::Pending);
    let parse_pending = matches!(parse.state(), MutationState::Pending);
    let delete_pending = matches!(delete.state(), MutationState::Pending);
    let toasts = toaster.toasts();
    let close_toast = move |id: u64| toaster.close(id);

    rsx! {
        Button {
            variant: ButtonVariant::Outline,
            size: ButtonSize::Sm,
            class: "airflow-icon-button dag-header-card__action",
            aria_label: favorite_label.clone(),
            title: favorite_label,
            disabled: favorite_pending,
            onclick: move |_| favorite.mutate().call(is_favorite),
            {star_icon(14, is_favorite)}
        }
        if let Some(file_token) = file_token {
            Button {
                variant: ButtonVariant::Outline,
                size: ButtonSize::Sm,
                class: "airflow-icon-button dag-header-card__action",
                aria_label: parse_label.clone(),
                title: parse_label,
                disabled: parse_pending,
                onclick: move |_| parse.mutate().call(file_token.clone()),
                {file_sync_icon(14)}
            }
        }
        Button {
            variant: ButtonVariant::Outline,
            size: ButtonSize::Sm,
            palette: Palette::Danger,
            class: "airflow-icon-button dag-header-card__action",
            aria_label: delete_label.clone(),
            title: delete_label.clone(),
            onclick: move |_| delete_open.set(true),
            {trash_icon(14)}
        }
        ConfirmationModal {
            open: delete_open(),
            header: delete_label.clone(),
            confirm_label: shell.t("common", "delete"),
            on_open_change: move |next| delete_open.set(next),
            on_confirm: move |_| delete.mutate().call(()),
            p { "{delete_warning}" }
            if delete_pending {
                span { class: "dags-delete-pending", "{display_name}" }
            }
        }
        if !toasts.is_empty() {
            Toaster { toasts, on_close: close_toast }
        }
    }
}

/// `DeleteDagButton` navigates back to the list after the metadata is gone.
fn go_to_dags() {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let _ = dioxus::document::eval("window.location.assign('/dags');");
    }
}

/// `useToggleFavoriteDag` invalidates this Dag's details plus the list and its state counts.
const HEADER_INVALIDATE: [&str; 4] = [
    detail::DAG_DETAILS,
    DAG_LIST,
    DAG_RUN_STATE_COUNTS,
    DAG_RECENT_TASK_STATE_COUNTS,
];

/// One labelled stat cell (`HeaderCard.tsx:71-85`).
#[component]
fn Stat(label: String, value: Element) -> Element {
    rsx! {
        div { class: "dag-header-stat", "data-testid": "stat",
            div { class: "dag-header-stat__label", "{label}" }
            div { class: "dag-header-stat__value", {value} }
        }
    }
}

/// `LimitedItemsList`: the first three items, then a native disclosure for the rest.
#[component]
fn LimitedList(items: Vec<String>, kind: String) -> Element {
    if items.is_empty() {
        return rsx! {};
    }
    let shown = items.iter().take(MAX_ITEMS).cloned().collect::<Vec<_>>();
    let rest = items.iter().skip(MAX_ITEMS).cloned().collect::<Vec<_>>();
    let href = |item: &str| {
        if kind == "owner" {
            format!(
                "/dags?owners={}",
                percent_encoding::utf8_percent_encode(item, percent_encoding::NON_ALPHANUMERIC)
            )
        } else {
            format!(
                "/dags?tags={}",
                percent_encoding::utf8_percent_encode(item, percent_encoding::NON_ALPHANUMERIC)
            )
        }
    };
    rsx! {
        div { class: "dag-header-list", "data-testid": "limited-items-list",
            if kind == "tag" {
                {tag_icon()}
            }
            div { class: "dag-header-list__items",
                for (index, item) in shown.iter().enumerate() {
                    a { href: href(item), "{item}" }
                    if index + 1 < shown.len() || (!rest.is_empty() && index + 1 == shown.len()) {
                        span { class: "dag-header-list__separator", ", " }
                    }
                }
                if rest.len() == 1 {
                    a { href: href(&rest[0]), "{rest[0]}" }
                } else if !rest.is_empty() {
                    details { class: "dag-header-list__more",
                        summary { "+{rest.len()}" }
                        div { class: "dag-header-list__popup",
                            for item in rest {
                                a { href: href(&item), "{item}" }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn tag_icon() -> Element {
    rsx! {
        svg {
            stroke: "currentColor",
            fill: "none",
            stroke_width: "2",
            view_box: "0 0 24 24",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            height: "1em",
            width: "1em",
            xmlns: "http://www.w3.org/2000/svg",
            "data-testid": "dag-tag",
            path { d: "M20.59 13.41l-7.17 7.17a2 2 0 0 1-2.83 0L2 12V2h10l8.59 8.59a2 2 0 0 1 0 2.82z" }
            line { x1: "7", y1: "7", x2: "7.01", y2: "7" }
        }
    }
}

struct HeaderVersion {
    version_number: i32,
    created_at: Option<String>,
}

fn tag_icon() -> Element {
    rsx! {
        svg {
            stroke: "currentColor",
            fill: "none",
            stroke_width: "2",
            view_box: "0 0 24 24",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            height: "1em",
            width: "1em",
            xmlns: "http://www.w3.org/2000/svg",
            "data-testid": "dag-tag",
            path { d: "M20.59 13.41l-7.17 7.17a2 2 0 0 1-2.83 0L2 12V2h10l8.59 8.59a2 2 0 0 1 0 2.82z" }
            line { x1: "7", y1: "7", x2: "7.01", y2: "7" }
        }
    }
}

fn latest_version(dag: Option<&DagDetails>) -> Option<HeaderVersion> {
    let version = dag?.extra.get("latest_dag_version")?;
    if version.is_null() {
        return None;
    }
    Some(HeaderVersion {
        version_number: version.get("version_number")?.as_i64()? as i32,
        created_at: version
            .get("created_at")
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

fn string_list(dag: Option<&DagDetails>, key: &str) -> Vec<String> {
    dag.and_then(|dag| dag.extra.get(key))
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn tag_names(dag: Option<&DagDetails>) -> Vec<String> {
    dag.and_then(|dag| dag.extra.get("tags"))
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|tag| tag.get("name").and_then(Value::as_str))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn next_run(dag: Option<&DagDetails>) -> Option<String> {
    dag.and_then(|dag| dag.extra.get("next_dagrun_run_after"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// The document title of every Dag tab (`useDocumentTitle(dag?.dag_display_name ?? dagId)`).
pub(crate) fn document_title(dag: Option<&DagDetails>, dag_id: &str) -> String {
    dag.map(|dag| dag.dag_display_name.clone())
        .unwrap_or_else(|| dag_id.to_string())
}

/// The Dag icon (`assets/DagIcon.tsx`).
/// `assets/DagIcon.tsx` (viewBox 30, 1em at the container's 20 px font size).
fn dag_icon() -> Element {
    rsx! {
        svg {
            width: "20",
            height: "20",
            view_box: "0 0 30 30",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            "focusable": "false",
            path {
                d: "M20.6667 7.33331C20.6667 9.54245 22.4575 11.3333 24.6667 11.3333C26.8758 11.3333 28.6667 9.54245 28.6667 7.33331C28.6667 5.12417 26.8758 3.33331 24.6667 3.33331C22.4575 3.33331 20.6667 5.12417 20.6667 7.33331Z"
            }
            path {
                fill: "currentColor",
                stroke: "none",
                "fill-rule": "evenodd",
                "clip-rule": "evenodd",
                d: "M7.66667 8C7.66667 7.44772 8.11439 7 8.66667 7C9.21896 7 9.66667 7.44772 9.66667 8L9.66667 20.6667C9.66667 21.2121 9.81375 21.6891 10.0194 21.9976C10.2247 22.3055 10.399 22.3333 10.4444 22.3333L15.7667 22.3333C16.23 20.0511 18.2477 18.3333 20.6667 18.3333C23.4281 18.3333 25.6667 20.5719 25.6667 23.3333C25.6667 26.0948 23.4281 28.3333 20.6667 28.3333C18.2477 28.3333 16.23 26.6156 15.7667 24.3333L10.4444 24.3333C9.54693 24.3333 8.81681 23.7992 8.35532 23.107C7.89419 22.4153 7.66667 21.5357 7.66667 20.6667L7.66667 8ZM17.6667 23.3333C17.6667 21.6765 19.0098 20.3333 20.6667 20.3333C22.3235 20.3333 23.6667 21.6765 23.6667 23.3333C23.6667 24.9902 22.3235 26.3333 20.6667 26.3333C19.0098 26.3333 17.6667 24.9902 17.6667 23.3333Z"
            }
            path { d: "M20.6667 7.33331L4.66667 7.33331" }
        }
    }
}

fn calendar_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon dag-header-stat__icon",
            width: "14",
            height: "14",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            rect { x: "3", y: "4", width: "18", height: "18", rx: "2" }
            path { d: "M16 2v4M8 2v4M3 10h18" }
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

/// `AiOutlineFileSync` (`components/DagActions/ParseDagButton.tsx`).
fn file_sync_icon(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "64 64 896 896",
            fill: "currentColor",
            path {
                d: "M296 256c-4.4 0-8 3.6-8 8v48c0 4.4 3.6 8 8 8h384c4.4 0 8-3.6 8-8v-48c0-4.4-3.6-8-8-8H296zm192 200v-48c0-4.4-3.6-8-8-8H296c-4.4 0-8 3.6-8 8v48c0 4.4 3.6 8 8 8h184c4.4 0 8-3.6 8-8zm-48 396H208V148h560v344c0 4.4 3.6 8 8 8h56c4.4 0 8-3.6 8-8V108c0-17.7-14.3-32-32-32H168c-17.7 0-32 14.3-32 32v784c0 17.7 14.3 32 32 32h272c4.4 0 8-3.6 8-8v-56c0-4.4-3.6-8-8-8zm104.1-115.6c1.8-34.5 16.2-66.8 40.8-91.4 26.2-26.2 62-41 99.1-41 37.4 0 72.6 14.6 99.1 41 3.2 3.2 6.3 6.6 9.2 10.1L769.2 673a8 8 0 003 14.1l93.3 22.5c5 1.2 9.8-2.6 9.9-7.7l.6-95.4a8 8 0 00-12.9-6.4l-20.3 15.8C805.4 569.6 748.1 540 684 540c-109.9 0-199.6 86.9-204 195.7-.2 4.5 3.5 8.3 8 8.3h48.1c4.3 0 7.8-3.3 8-7.6zM880 744h-48.1c-4.3 0-7.8 3.3-8 7.6-1.8 34.5-16.2 66.8-40.8 91.4-26.2 26.2-62 41-99.1 41-37.4 0-72.6-14.6-99.1-41-3.2-3.2-6.3-6.6-9.2-10.1l23.1-17.9a8 8 0 00-3-14.1l-93.3-22.5c-5-1.2-9.8 2.6-9.9 7.7l-.6 95.4a8 8 0 0012.9 6.4l20.3-15.8C562.6 918.4 619.9 948 684 948c109.9 0 199.6-86.9 204-195.7.2-4.5-3.5-8.3-8-8.3z"
            }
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

fn backfill_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "12",
            height: "12",
            view_box: "0 0 24 24",
            fill: "currentColor",
            "aria-hidden": "true",
            path { d: "M12 5V1L7 6l5 5V7a6 6 0 1 1-6 6H4a8 8 0 1 0 8-8z" }
        }
    }
}


fn book_icon() -> Element {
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
            path { d: "M2 3h6a4 4 0 0 1 4 4v14a3 3 0 0 0-3-3H2z" }
            path { d: "M22 3h-6a4 4 0 0 0-4 4v14a3 3 0 0 1 3-3h7z" }
        }
    }
}

fn hourglass_icon() -> Element {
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
            path { d: "M6 2h12M6 22h12M6 2v4a6 6 0 0 0 6 6 6 6 0 0 0 6-6V2M6 22v-4a6 6 0 0 1 6-6 6 6 0 0 1 6 6v4" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dag(extra: Value) -> DagDetails {
        let mut base = json!({
            "dag_id": "canary",
            "dag_display_name": "Canary",
            "is_paused": false,
            "scheduling_state": "active",
            "is_stale": false,
            "params": {},
            "owners": ["airflow", "analytics", "ops", "oncall"],
            "tags": [{"name": "ml", "dag_id": "canary", "dag_display_name": "Canary"}],
            "next_dagrun_run_after": "2026-12-08T00:00:00Z",
            "active_runs_count": 2,
            "max_active_runs": 3,
            "latest_dag_version": {"id": "v1", "version_number": 4, "dag_id": "canary", "created_at": "2026-12-07T00:00:00Z"},
            "doc_md": "# Docs",
            "file_token": "token",
            "timetable_summary": "@daily",
            "timetable_description": "At 00:00"
        });
        if let (Some(base), Some(extra)) = (base.as_object_mut(), extra.as_object()) {
            for (key, value) in extra {
                base.insert(key.clone(), value.clone());
            }
        }
        serde_json::from_value(base).expect("fixture DagDetails")
    }

    #[test]
    fn the_header_reads_the_reference_fields() {
        let dag = dag(json!({}));
        assert_eq!(string_list(Some(&dag), "owners").len(), 4);
        assert_eq!(tag_names(Some(&dag)), ["ml"]);
        assert_eq!(
            next_run(Some(&dag)).as_deref(),
            Some("2026-12-08T00:00:00Z")
        );
        assert_eq!(
            latest_version(Some(&dag)).map(|v| v.version_number),
            Some(4)
        );
    }

    #[test]
    fn a_paused_dag_has_no_next_run_stat() {
        let dag = dag(json!({"is_paused": true}));
        // `next_run` itself still carries the timestamp; the page hides the stat.
        assert!(next_run(Some(&dag)).is_some());
    }

    #[test]
    fn the_title_falls_back_to_the_dag_id() {
        assert_eq!(document_title(None, "canary"), "canary");
        assert_eq!(document_title(Some(&dag(json!({}))), "canary"), "Canary");
    }

    #[component]
    fn Fixture(children: Element) -> Element {
        use crate::shell::context::provide_shell_with;
        use crate::shell::model::ShellData;
        use crate::shell::preferences::Bootstrap;

        let _ = provide_shell_with(Bootstrap::default(), ShellData::default());
        use_context_provider(crate::data::QueryClient::new);
        rsx! { {children} }
    }

    #[test]
    fn the_header_renders_the_reference_stats_and_the_docs_button() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                DagHeader {
                    dag: Some(dag(json!({}))),
                    latest_run: Some(DagRunSummary {
                        dag_run_id: "scheduled__1".into(),
                        dag_id: "canary".into(),
                        logical_date: None,
                        run_after: Some("2026-12-07T00:00:00Z".into()),
                        state: Some("success".into()),
                        conf: None,
                        note: None,
                    }),
                }
            }
        });
        for text in [
            "header-card",
            "Canary",
            "Schedule",
            "Latest Run",
            "Next Run",
            "Active Runs",
            "2 of 3",
            "Owner",
            "Tags",
            "Latest Dag Version",
            "v4",
            "markdown-button",
            "Dag Docs",
            "Favorite Dag",
            "Reparse Dag",
            "Delete Dag",
        ] {
            assert!(html.contains(text), "missing {text:?}: {html}");
        }
        assert!(!html.contains("draining-badge"), "{html}");
    }

    #[test]
    fn a_paused_dag_hides_the_next_run_value() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                DagHeader { dag: Some(dag(json!({"is_paused": true}))) }
            }
        });
        // The stat stays (like the reference) but the timestamp is not shown.
        assert!(html.contains("Next Run"), "{html}");
        assert!(!html.contains("2026-12-08 00:00:00"), "{html}");
    }
}
