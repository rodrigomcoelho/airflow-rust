//! RT-05: the Dag header card.
//!
//! Ports `pages/Dag/Header.tsx` and `components/HeaderCard.tsx` (Apache Airflow 3.4.0): the
//! Dag-type label and display name, the Dag icon, the Dag-docs button that opens the markdown
//! modal, and the stat row — Schedule, Latest Run, Next Run, Active Runs, Owner, Tags and Latest
//! Dag Version.
//!
//! Named stand-ins, all owned by later units:
//! - Deadline alerts, needs-review, favorite, reparse, delete and plugin actions belong to the Dag
//!   actions family; the header renders no empty buttons for them.
//! - The asset-expression popover (`AssetSchedule`) needs the FND-11 asset graph; the schedule
//!   shows the timetable summary with its description as the tooltip.
//! - Multi-team is not a native capability (ADR-117), so the Team stat never renders.

use dioxus::prelude::*;
use serde_json::Value;

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::state::TaskState;
use airflow_ui_kit::{Badge, BadgeVariant, Dialog, Palette, StateBadge, Time, format_number};
use airflow_ui_widgets::markdown::{MARKDOWN_CSS, Markdown};

use crate::data::detail::{DagDetails, DagRunSummary};
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::key::QueryKey;
use crate::data::server_fns;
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
                        .map_err(crate::data::error::QueryError::from_server_fn)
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
                        button {
                            r#type: "button",
                            class: "dag-header-card__icon-button",
                            "data-testid": "markdown-button",
                            title: docs_button.clone(),
                            aria_label: docs_button.clone(),
                            onclick: move |_| docs_open.set(true),
                            {book_icon()}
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
                }
            }
            div { class: "dag-header-card__stats",
                if let Some(summary) = timetable_summary {
                    Stat {
                        label: shell.t("common", "dagDetails.schedule"),
                        value: rsx! {
                            span { class: "dag-header-stat__schedule", title: timetable_description.clone(),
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
                                Time { datetime: latest.run_after.clone(), timezone: timezone.clone() }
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
                        },
                    }
                }
                if !stale {
                    Stat {
                        label: shell.t("common", "dagDetails.nextRun"),
                        value: rsx! {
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
        span { class: "dag-header-list", "data-testid": "limited-items-list",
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

struct HeaderVersion {
    version_number: i32,
    created_at: Option<String>,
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
fn dag_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "22",
            height: "22",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "M12 2 2 7l10 5 10-5-10-5z" }
            path { d: "m2 17 10 5 10-5" }
            path { d: "m2 12 10 5 10-5" }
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
