//! The HITL review modal shared by the Dag and run `required_actions` deep links.
//!
//! Ports `components/HITLReview/{HITLReviewModal,HITLReviewList,HITLReviewListSection,
//! HITLReviewDetail,HITLReviewDetailSummary,useHITLReviewModalSelection}.tsx` and the modal half of
//! `components/NeedsReviewButton.tsx` (Apache Airflow 3.4.0).
//!
//! React keeps both legacy URLs alive by rendering the page they belong to — the Dag overview and
//! the run's Task Instances tab — and opening this modal because the pathname ends with
//! `/required_actions` (`useHITLReviewModalRouteSync`). Closing it navigates back to the page it
//! covers; the Dag and run shells own that navigation.
//!
//! The reads are the same native `hitlDetails` collection the `/required_actions` page uses
//! (RT-31): pending rows are `response_received=false` with the two parked states, completed rows
//! are `response_received=true`. The response form is the shared RT-31 form; the list here is the
//! modal's own five-column table.
//!
//! Named limits:
//! - The modal renders the kit's dialog CSS (`airflow-dialog*`) directly instead of the kit
//!   `Dialog`: that primitive injects its focus-trap `document::Script`, whose asset still carries
//!   the dx placeholder path in this build, so any open dialog throws
//!   `SyntaxError: Unexpected token '<'`. The inline focus trap below reproduces the primitive's
//!   behaviour; drop it when the kit's asset is fixed.
//! - The info icon renders a native `title` instead of a Chakra tooltip; the copy is identical.

use chrono::{DateTime, Utc};
use dioxus::prelude::*;

use airflow_ui_api::dto::hitl::{HitlDetail, HitlDetailCollection};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{Button, ButtonSize, ButtonVariant, Palette, Time};

use crate::data::QueryKey as CacheKey;
use crate::data::config::use_auto_refresh;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::HITL_DETAIL_LIST;
use crate::data::refresh::RefetchInterval;
use crate::data::server_fns;
use crate::pages::browse::{api_query, current_query};
use crate::pages::required_actions::form::{RequiredActionResponseForm, preloaded_options};
use crate::shell::use_shell;

pub(crate) const HITL_REVIEW_CSS: &str = include_str!("hitl_review.css");

/// The kit dialog primitive's focus trap, inlined: its `document::Script` asset is still the dx
/// placeholder in this build, so loading it throws `SyntaxError: Unexpected token '<'`.
///
/// shortcut: inline trap until the kit's focus-trap asset resolves in the dx build.
const HITL_FOCUS_TRAP: &str = r#"
(() => {
  const container = document.getElementById("hitl-review-dialog");
  if (!container) return;
  const selector = 'a[href],button:not([disabled]),input:not([disabled]),select:not([disabled]),textarea:not([disabled]),[tabindex]:not([tabindex="-1"])';
  const previous = document.activeElement;
  const onKey = (event) => {
    if (event.key !== "Tab") return;
    const focusable = Array.from(container.querySelectorAll(selector));
    if (focusable.length === 0) {
      event.preventDefault();
      return;
    }
    const first = focusable[0];
    const last = focusable[focusable.length - 1];
    if (event.shiftKey && document.activeElement === first) {
      event.preventDefault();
      last.focus();
    } else if (!event.shiftKey && document.activeElement === last) {
      event.preventDefault();
      first.focus();
    }
  };
  container.addEventListener("keydown", onKey);
  container.focus();
  window.__airflowHitlTrap = {
    remove() {
      container.removeEventListener("keydown", onKey);
      if (previous && typeof previous.focus === "function") previous.focus();
    }
  };
})();
"#;

const HITL_FOCUS_RELEASE: &str = r#"
(() => {
  if (window.__airflowHitlTrap) {
    window.__airflowHitlTrap.remove();
    window.__airflowHitlTrap = null;
  }
})();
"#;

/// `HITLReviewModal`: the pending/completed list and the selected action's response form.
///
/// `run_id` is the exact run for the run deep link; the Dag deep link leaves it empty and the
/// collection reads every run through the `~` sentinel, like React's `dagRunId ?? "~"`.
#[component]
pub(crate) fn HitlReviewModal(
    dag_id: String,
    #[props(default)] run_id: Option<String>,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let scoped_run = run_id
        .clone()
        .filter(|run| !run.is_empty())
        .unwrap_or_else(|| "~".to_string());

    let pending_pairs = review_pairs(false);
    let pending_query_string = api_query(&pending_pairs);
    let pending_key = CacheKey::new(HITL_DETAIL_LIST)
        .params(pending_pairs)
        .param("dag_id", &dag_id)
        .param("dag_run_id", &scoped_run);
    // `usePendingHitl`: poll only while a parked row still waits for an answer.
    let auto_refresh = use_auto_refresh()?;
    let interval = auto_refresh.base().map(|base| {
        RefetchInterval::dynamic(move |data: Option<&HitlDetailCollection>| {
            data.is_some_and(|data| {
                data.hitl_details.iter().any(|detail| {
                    !detail.response_received && is_pending(detail.task_instance.state.as_deref())
                })
            })
            .then_some(base)
        })
    });
    let pending = use_query(
        pending_key,
        {
            let dag_id = dag_id.clone();
            let run_id = scoped_run.clone();
            let query = pending_query_string.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let query = query.clone();
                async move {
                    server_fns::required_actions_scoped(dag_id, run_id, Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            refetch_interval: interval,
            ..QueryOptions::default()
        },
    )?;

    let completed_pairs = review_pairs(true);
    let completed_query_string = api_query(&completed_pairs);
    let completed_key = CacheKey::new(HITL_DETAIL_LIST)
        .params(completed_pairs)
        .param("dag_id", &dag_id)
        .param("dag_run_id", &scoped_run);
    let completed = use_query(
        completed_key,
        {
            let dag_id = dag_id.clone();
            let run_id = scoped_run.clone();
            let query = completed_query_string.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let query = query.clone();
                async move {
                    server_fns::required_actions_scoped(dag_id, run_id, Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;

    let pending_data = pending.data.clone();
    let completed_data = completed.data.clone();
    let pending_details = pending_data
        .as_ref()
        .map(|data| data.hitl_details.clone())
        .unwrap_or_default();
    let completed_details = completed_data
        .as_ref()
        .map(|data| data.hitl_details.clone())
        .unwrap_or_default();

    let mut mode = use_signal(|| ReviewMode::Pending);
    let mut selected = use_signal(|| Option::<String>::None);
    let all = mode() == ReviewMode::All;
    let mut visible = pending_details.clone();
    if all {
        visible.extend(completed_details.iter().cloned());
    }
    let selected_detail = visible
        .iter()
        .find(|detail| selected() == Some(detail.task_instance.id.clone()))
        .cloned()
        .or_else(|| visible.first().cloned());

    let preload = use_hook(current_query);
    let preloaded = selected_detail
        .as_ref()
        .map(|detail| preloaded_options(&preload, &detail.options))
        .unwrap_or_default();

    let on_responded = {
        let visible = visible.clone();
        let selected_id = selected_detail
            .as_ref()
            .map(|detail| detail.task_instance.id.clone());
        let mut selected = selected;
        EventHandler::new(move |_| {
            let index = selected_id.as_ref().and_then(|id| {
                visible
                    .iter()
                    .position(|detail| &detail.task_instance.id == id)
            });
            if let Some(next) = index.and_then(|index| visible.get(index + 1)) {
                selected.set(Some(next.task_instance.id.clone()));
            }
        })
    };

    let close_label = shell.t("components", "close");
    let title = shell.t("hitl", "requiredAction_other");
    let view_all = shell.t("hitl", "review.viewAll");
    let hint = shell.t("hitl", "review.pageLimitHint");
    let pending_label = shell.t("hitl", "filters.response.pending");
    let all_label = shell.t("hitl", "filters.response.all");
    let pending_total = pending_data
        .as_ref()
        .map(|data| data.total_entries.max(0))
        .unwrap_or(0);
    let completed_total = completed_data
        .as_ref()
        .map(|data| data.total_entries.max(0))
        .unwrap_or(0);
    let pending_heading =
        count_heading(&shell, "review.list.pendingRequiredActions", pending_total);
    let completed_heading = count_heading(
        &shell,
        "review.list.completedRequiredActions",
        completed_total,
    );
    let loading_pending = pending.is_loading();
    let loading_completed = completed.is_loading();
    let error_pending = pending.error.is_some();
    let error_completed = completed.error.is_some();

    // The primitive's own trap cannot load in this build; run the same cycle inline instead.
    let trap_started = use_hook(|| std::rc::Rc::new(std::cell::Cell::new(false)));
    use_effect(move || {
        if trap_started.replace(true) {
            return;
        }
        let _ = dioxus::document::eval(HITL_FOCUS_TRAP);
    });
    use_drop(move || {
        let _ = dioxus::document::eval(HITL_FOCUS_RELEASE);
    });

    rsx! {
        style { dangerous_inner_html: HITL_REVIEW_CSS }
        div {
            class: "airflow-dialog-overlay",
            "data-state": "open",
            onclick: move |_| on_close.call(()),
            onkeydown: move |event: KeyboardEvent| {
                if event.key() == Key::Escape {
                    event.prevent_default();
                    on_close.call(());
                }
            },
            div {
                id: "hitl-review-dialog",
                class: "airflow-dialog airflow-dialog--xl",
                role: "dialog",
                aria_modal: "true",
                "aria-label": title.clone(),
                tabindex: "-1",
                onclick: move |event| event.stop_propagation(),
                div { class: "airflow-dialog-body",
                    div { class: "hitl-review",
                        div { class: "hitl-review__header",
                            div { class: "hitl-review__heading",
                                h2 { class: "hitl-review__title", "{title}" }
                                span { class: "hitl-review__info", title: hint, {info_icon()} }
                            }
                            div { class: "hitl-review__actions",
                                a {
                                    class: "airflow-button airflow-button--outline airflow-button--sm",
                                    href: "/required_actions?response_received=false",
                                    "{view_all}"
                                }
                                div { class: "hitl-review__toggle",
                                    Button {
                                        palette: Palette::Brand,
                                        size: ButtonSize::Sm,
                                        variant: if !all { ButtonVariant::Solid } else { ButtonVariant::Outline },
                                        "aria-pressed": !all,
                                        onclick: move |_| mode.set(ReviewMode::Pending),
                                        "{pending_label}"
                                    }
                                    Button {
                                        palette: Palette::Brand,
                                        size: ButtonSize::Sm,
                                        variant: if all { ButtonVariant::Solid } else { ButtonVariant::Outline },
                                        "aria-pressed": all,
                                        onclick: move |_| mode.set(ReviewMode::All),
                                        "{all_label}"
                                    }
                                }
                            }
                            button {
                                r#type: "button",
                                class: "hitl-review__close",
                                aria_label: close_label.clone(),
                                onclick: move |_| on_close.call(()),
                                {close_icon()}
                            }
                        }
                        div { class: "hitl-review__body",
                            div { class: "hitl-review__columns",
                                div { class: "hitl-review__list-column",
                                    ReviewList {
                                        heading: pending_heading,
                                        details: pending_details,
                                        selected: selected_detail.as_ref().map(|detail| detail.task_instance.id.clone()),
                                        loading: loading_pending,
                                        error: error_pending,
                                        on_select: move |detail: HitlDetail| selected.set(Some(detail.task_instance.id)),
                                    }
                                    if all {
                                        ReviewList {
                                            heading: completed_heading,
                                            details: completed_details,
                                            selected: selected_detail.as_ref().map(|detail| detail.task_instance.id.clone()),
                                            loading: loading_completed,
                                            error: error_completed,
                                            on_select: move |detail: HitlDetail| selected.set(Some(detail.task_instance.id)),
                                        }
                                    }
                                }
                                div { class: "hitl-review__detail",
                                    ReviewDetail {
                                        detail: selected_detail,
                                        preloaded,
                                        on_responded,
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The two list sections the toggle switches between.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReviewMode {
    Pending,
    All,
}

/// `review.list.*RequiredActions`: the heading count is the collection total, not the page length.
fn count_heading(shell: &crate::shell::ShellContext, key: &str, total: i64) -> String {
    shell.t_args("hitl", key, &TranslateArgs::new().count(total as f64))
}

/// The `hitlDetails` query the modal uses: React's order and response filter, plus the two parked
/// states for the pending list.
fn review_pairs(response_received: bool) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    for order in ["dag_id", "run_after", "created_at", "task_display_name"] {
        pairs.push(("order_by".to_string(), order.to_string()));
    }
    pairs.push((
        "response_received".to_string(),
        response_received.to_string(),
    ));
    if !response_received {
        pairs.push(("state".to_string(), "deferred".to_string()));
        pairs.push(("state".to_string(), "awaiting_input".to_string()));
    }
    pairs
}

/// `isHITLPending` (`utils/hitl.ts:35-36`).
fn is_pending(state: Option<&str>) -> bool {
    matches!(state, Some("deferred" | "awaiting_input"))
}

/// `HITLReviewListSection`: a heading and the five-column list, or its loading/error text.
#[component]
fn ReviewList(
    heading: String,
    details: Vec<HitlDetail>,
    selected: Option<String>,
    loading: bool,
    error: bool,
    on_select: EventHandler<HitlDetail>,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    rsx! {
        div { class: "hitl-review__section",
            h2 { class: "hitl-review__section-title", "{heading}" }
            div { class: "hitl-review__list",
                if loading {
                    p { class: "hitl-review__list-status", "{shell.t(\"hitl\", \"review.list.loadingActions\")}" }
                } else if error {
                    p { class: "hitl-review__list-status hitl-review__list-status--error", "{shell.t(\"hitl\", \"review.list.loadError\")}" }
                } else {
                    table { class: "hitl-review__table",
                        thead {
                            tr {
                                th { class: "hitl-review__dag", "{shell.t(\"common\", \"dagId\")}" }
                                th { class: "hitl-review__run", "{shell.t(\"common\", \"dagRun_one\")}" }
                                th { class: "hitl-review__map", "{shell.t(\"common\", \"mapIndex\")}" }
                                th { "{shell.t(\"common\", \"taskId\")}" }
                                th { class: "hitl-review__created", "{shell.t(\"common\", \"table.createdAt\")}" }
                            }
                        }
                        tbody {
                            for (index, detail) in details.iter().enumerate() {
                                {
                                    let ti = detail.task_instance.clone();
                                    let is_selected = selected.as_deref() == Some(ti.id.as_str());
                                    let group = if group_index(&details, index).is_multiple_of(2) {
                                        "hitl-review__cell--green"
                                    } else {
                                        "hitl-review__cell--purple"
                                    };
                                    let map_index = ti
                                        .rendered_map_index
                                        .clone()
                                        .or_else(|| (ti.map_index >= 0).then(|| ti.map_index.to_string()))
                                        .unwrap_or_default();
                                    let row_detail = detail.clone();
                                    let key_detail = detail.clone();
                                    rsx! {
                                        tr {
                                            key: "{ti.id}",
                                            class: "hitl-review__row",
                                            tabindex: "0",
                                            "aria-pressed": is_selected,
                                            onclick: move |_| on_select.call(row_detail.clone()),
                                            onkeydown: move |event: KeyboardEvent| {
                                                if event.key() == Key::Enter
                                                    || event.key() == Key::Character(" ".to_string())
                                                {
                                                    event.prevent_default();
                                                    on_select.call(key_detail.clone());
                                                }
                                            },
                                            td { class: "hitl-review__cell hitl-review__cell--group {group}", "{ti.dag_id}" }
                                            td { Time { datetime: ti.run_after.clone(), timezone: timezone.clone() } }
                                            td { "{map_index}" }
                                            td { "{ti.task_id}" }
                                            td { Time { datetime: detail.created_at.clone(), timezone: timezone.clone() } }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `getHitlGroupColor`: rows of the same Dag share a colour; each Dag change advances the group.
fn group_index(details: &[HitlDetail], index: usize) -> usize {
    let mut group = 0;
    for current in 1..=index.min(details.len().saturating_sub(1)) {
        if details[current].task_instance.dag_id != details[current - 1].task_instance.dag_id {
            group += 1;
        }
    }
    group
}

/// `HITLReviewDetail`: the summary table plus the shared response form.
#[component]
fn ReviewDetail(
    #[props(default)] detail: Option<HitlDetail>,
    preloaded: Vec<String>,
    on_responded: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let Some(detail) = detail else {
        return rsx! {
            div { class: "hitl-review__empty",
                p { "{shell.t(\"hitl\", \"review.detail.selectRequiredAction\")}" }
            }
        };
    };
    let timezone = shell.timezone();
    let ti = detail.task_instance.clone();
    let mapped = ti
        .rendered_map_index
        .clone()
        .or_else(|| (ti.map_index >= 0).then(|| ti.map_index.to_string()))
        .unwrap_or_else(|| "-".to_string());
    let task_href = task_instance_href(&ti);
    let created_at = detail.created_at.clone();
    let relative = created_at
        .as_deref()
        .and_then(|value| relative_time(value, shell.data.read().now()));
    let form_key = format!("{}-{}", ti.id, created_at.clone().unwrap_or_default());
    rsx! {
        div { key: "{form_key}", class: "hitl-review__detail-body",
            table { class: "hitl-review__summary",
                tbody {
                    SummaryRow { label: shell.t("common", "dagId"), "{ti.dag_id}" }
                    SummaryRow { label: shell.t("common", "dagRunId"), "{ti.dag_run_id}" }
                    SummaryRow { label: shell.t("common", "mapIndex"), "{mapped}" }
                    SummaryRow { label: shell.t("common", "taskId"),
                        a { href: task_href, "{ti.task_id}" }
                    }
                    SummaryRow { label: shell.t("common", "table.createdAt"),
                        p {
                            Time { datetime: created_at.clone(), timezone: timezone.clone() }
                            if let Some(relative) = relative {
                                " ({relative})"
                            }
                        }
                    }
                    SummaryRow { label: shell.t("common", "tryNumber"), "{ti.try_number}" }
                }
            }
            RequiredActionResponseForm {
                detail: detail.clone(),
                preloaded,
                on_responded: move |_| on_responded.call(()),
            }
        }
    }
}

#[component]
fn SummaryRow(label: String, children: Element) -> Element {
    rsx! {
        tr {
            td { class: "hitl-review__summary-label", "{label}" }
            td { {children} }
        }
    }
}

/// `getTaskInstanceLink(ti, "required_actions")` (`utils/links.ts:29-63`).
fn task_instance_href(ti: &airflow_ui_api::dto::runs::TaskInstanceResponse) -> String {
    let path = format!(
        "/dags/{}/runs/{}/tasks/{}{}/required_actions",
        ti.dag_id,
        ti.dag_run_id,
        ti.task_id,
        if ti.map_index >= 0 {
            format!("/mapped/{}", ti.map_index)
        } else {
            String::new()
        }
    );
    match (&ti.region_id, ti.region_index) {
        (Some(region_id), Some(region_index)) => {
            format!("{path}?region_id={region_id}&region_index={region_index}")
        }
        _ => path,
    }
}

/// `getRelativeTime` (`utils/datetimeUtils.ts:248-270`), the same helper the Dag bundles use.
///
/// shortcut: English unit words only; FND-03 owns CLDR relative formatting for the other locales.
/// The modal is parity-gated on `en-US`, like RT-28 and RT-31.
fn relative_time(value: &str, now: DateTime<Utc>) -> Option<String> {
    let date = parse_datetime(value)?;
    let elapsed = (date - now).num_milliseconds() as f64 / 1000.0;
    let magnitude = elapsed.abs();
    let units: [(f64, &str); 7] = [
        (31_557_600.0, "year"),
        (2_629_800.0, "month"),
        (604_800.0, "week"),
        (86_400.0, "day"),
        (3_600.0, "hour"),
        (60.0, "minute"),
        (1.0, "second"),
    ];
    let index = units
        .iter()
        .position(|(seconds, _)| magnitude >= *seconds)
        .unwrap_or(units.len() - 1);
    let candidate = units[index];
    let rounded = (elapsed / candidate.0).round() as i64;
    let (seconds, unit) = match index.checked_sub(1).map(|larger| units[larger]) {
        Some(larger) if (rounded as f64).abs() * candidate.0 >= larger.0 => larger,
        _ => candidate,
    };
    format_relative((elapsed / seconds).round() as i64, unit)
}

fn parse_datetime(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|date| date.with_timezone(&Utc))
}

/// `Intl.RelativeTimeFormat("en-US", {numeric: "auto"})`.
fn format_relative(value: i64, unit: &str) -> Option<String> {
    if value == 0 && unit == "second" {
        return Some("now".to_string());
    }
    let auto = match (value, unit) {
        (1, "day") => Some("tomorrow"),
        (-1, "day") => Some("yesterday"),
        (1, "week") => Some("next week"),
        (-1, "week") => Some("last week"),
        (1, "month") => Some("next month"),
        (-1, "month") => Some("last month"),
        (1, "year") => Some("next year"),
        (-1, "year") => Some("last year"),
        _ => None,
    };
    if let Some(text) = auto {
        return Some(text.to_string());
    }
    let plural = if value.abs() == 1 {
        unit.to_string()
    } else {
        format!("{unit}s")
    };
    let number = value.abs();
    if value < 0 {
        Some(format!("{number} {plural} ago"))
    } else {
        Some(format!("in {number} {plural}"))
    }
}

/// `FiInfo` (react-icons 5.7.0, `fi`).
fn info_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            circle { cx: "12", cy: "12", r: "10" }
            line { x1: "12", y1: "16", x2: "12", y2: "12" }
            line { x1: "12", y1: "8", x2: "12.01", y2: "8" }
        }
    }
}

fn close_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path {
                fill_rule: "evenodd",
                clip_rule: "evenodd",
                d: "M18.7071 6.70711C19.0976 6.31658 19.0976 5.68342 18.7071 5.29289C18.3166 4.90237 17.6834 4.90237 17.2929 5.29289L12 10.5858L6.70711 5.29289C6.31658 4.90237 5.68342 4.90237 5.29289 5.29289C4.90237 5.68342 4.90237 6.31658 5.29289 6.70711L10.5858 12L5.29289 17.2929C4.90237 17.6834 4.90237 18.3166 5.29289 18.7071C5.68342 19.0976 6.31658 19.0976 6.70711 18.7071L12 13.4142L17.2929 18.7071C17.6834 19.0976 18.3166 19.0976 18.7071 18.7071C19.0976 18.3166 19.0976 17.6834 18.7071 17.2929L13.4142 12L18.7071 6.70711Z",
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use airflow_ui_api::dto::hitl::HitlUser;
    use airflow_ui_api::dto::runs::TaskInstanceResponse;
    use serde_json::json;

    use super::*;

    /// The shell and query context every page component expects; `render_element` runs no effects.
    #[component]
    fn Fixture(children: Element) -> Element {
        use_context_provider(crate::data::QueryClient::new);
        let _ = crate::shell::provide_shell_with(
            crate::shell::preferences::Bootstrap {
                language: "en".to_string(),
                timezone: "UTC".to_string(),
                ..Default::default()
            },
            crate::shell::model::ShellData::default(),
        );
        rsx! { {children} }
    }

    fn task_instance(state: &str) -> TaskInstanceResponse {
        TaskInstanceResponse {
            id: "ti".into(),
            task_id: "task".into(),
            dag_id: "dag".into(),
            dag_run_id: "run".into(),
            map_index: -1,
            region_id: None,
            region_index: None,
            in_loop: false,
            loop_iteration: None,
            logical_date: None,
            run_after: Some("2026-01-15T11:00:00Z".into()),
            start_date: None,
            end_date: None,
            duration: None,
            state: Some(state.into()),
            try_number: 1,
            max_tries: 0,
            task_display_name: "Task".into(),
            dag_display_name: "Dag".into(),
            hostname: None,
            unixname: None,
            pool: "default_pool".into(),
            pool_slots: 1,
            queue: None,
            priority_weight: None,
            operator: Some("HITLOperator".into()),
            operator_name: None,
            queued_when: None,
            scheduled_when: None,
            pid: None,
            executor: Some("CeleryExecutor".into()),
            executor_config: "{}".into(),
            note: None,
            rendered_map_index: None,
            rendered_fields: None,
            trigger: None,
            triggerer_job: None,
            dag_version: None,
            team_name: None,
            state_reason: None,
            retry_at: None,
        }
    }

    fn detail(id: &str, dag: &str) -> HitlDetail {
        let mut ti = task_instance("awaiting_input");
        ti.id = id.into();
        ti.dag_id = dag.into();
        HitlDetail {
            options: vec!["Approve".into(), "Reject".into()],
            subject: "Approve?".into(),
            body: Some("body".into()),
            defaults: None,
            multiple: false,
            params: json!({}),
            assigned_users: vec![HitlUser {
                id: "1".into(),
                name: "airflow".into(),
            }],
            created_at: Some("2026-01-15T11:56:20Z".into()),
            responded_by_user: None,
            responded_at: None,
            chosen_options: None,
            params_input: json!({}),
            response_received: false,
            task_instance: ti,
        }
    }

    #[test]
    fn pending_rows_keep_the_two_parked_states_and_the_response_filter() {
        let pairs = review_pairs(false);
        assert!(pairs.contains(&("response_received".into(), "false".into())));
        assert!(pairs.contains(&("state".into(), "deferred".into())));
        assert!(pairs.contains(&("state".into(), "awaiting_input".into())));
        for order in ["dag_id", "run_after", "created_at", "task_display_name"] {
            assert!(pairs.contains(&("order_by".into(), order.into())));
        }
        let completed = review_pairs(true);
        assert!(completed.contains(&("response_received".into(), "true".into())));
        assert!(!completed.iter().any(|(key, _)| key == "state"));
    }

    #[test]
    fn the_group_colour_advances_when_the_dag_changes() {
        let details = vec![detail("a", "one"), detail("b", "one"), detail("c", "two")];
        assert_eq!(group_index(&details, 0), 0);
        assert_eq!(group_index(&details, 1), 0);
        assert_eq!(group_index(&details, 2), 1);
    }

    #[test]
    fn the_relative_time_matches_the_fixture_clock() {
        let now = parse_datetime("2026-01-15T12:00:00Z").unwrap();
        assert_eq!(
            relative_time("2026-01-15T11:56:20Z", now).as_deref(),
            Some("4 minutes ago")
        );
        assert_eq!(
            relative_time("2026-01-15T10:00:00Z", now).as_deref(),
            Some("2 hours ago")
        );
        assert_eq!(relative_time("not a date", now), None);
    }

    #[test]
    fn the_task_link_appends_a_mapped_segment_and_region_params() {
        let mut mapped = task_instance("awaiting_input");
        mapped.map_index = 2;
        assert_eq!(
            task_instance_href(&mapped),
            "/dags/dag/runs/run/tasks/task/mapped/2/required_actions"
        );
        mapped.region_id = Some("r".into());
        mapped.region_index = Some(3);
        assert_eq!(
            task_instance_href(&mapped),
            "/dags/dag/runs/run/tasks/task/mapped/2/required_actions?region_id=r&region_index=3"
        );
    }

    #[test]
    fn the_populated_modal_renders_the_list_and_the_response_form() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                PopulatedModal {}
            }
        });
        assert!(html.contains("Pending required actions (1)"), "{html}");
        assert!(html.contains("Dag ID"), "{html}");
        assert!(
            html.contains("state_awaiting_input") || html.contains("one"),
            "{html}"
        );
        assert!(html.contains("Approve?"), "{html}");
        assert!(html.contains("hitl-option-Approve"), "{html}");
    }

    /// The populated surfaces inside a real component render, where handler props exist.
    #[component]
    fn PopulatedModal() -> Element {
        let detail = detail("a", "one");
        rsx! {
            ReviewList {
                heading: "Pending required actions (1)".to_string(),
                details: vec![detail.clone()],
                selected: Some("a".to_string()),
                loading: false,
                error: false,
                on_select: move |_| {},
            }
            ReviewDetail {
                detail: Some(detail),
                preloaded: Vec::new(),
                on_responded: move |_| {},
            }
        }
    }
}
