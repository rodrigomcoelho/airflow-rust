//! RT-15: the task-instance Details tab.
//!
//! Ports `pages/TaskInstance/Details.tsx` (Apache Airflow 3.4.0): the try selector, the operator
//! extra links, the blocking dependencies of a scheduled try, the striped attribute table and the
//! "Additional Task Instance Attributes" table.
//!
//! Sources of the reads: `getMappedTaskInstanceTries`, `getTaskInstanceTryDetails`,
//! `getExtraLinks` and `getTaskInstanceDependencies`, served by `data::server_fns::task_instance`.
//!
//! Named stand-ins, owned by later units:
//! - the `?try_number` key is written through the raw query reader/writer; the URL contract
//!   (FND-19) still owns the complete key set;
//! - `RenderedJsonField` renders a pretty-printed block instead of the expandable tree (same
//!   stand-in as RT-11);
//! - the loop iteration row is not surfaced yet.

use std::collections::BTreeMap;

use dioxus::prelude::*;
use serde_json::Value;

use airflow_ui_api::dto::runs::{DagVersionResponse, TaskInstanceResponse};
use airflow_ui_kit::{StateBadge, TaskState, Time, render_duration};

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::task_instance as server;
use crate::detail::query::{current_query, replace_url};
use crate::shell::use_shell;

const TRY_NUMBER_KEY: &str = "try_number";

#[component]
pub(crate) fn TaskInstanceDetailsTab(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    path: String,
    task_instance: TaskInstanceResponse,
    #[props(default)] live_task_instance: Option<TaskInstanceResponse>,
    #[props(default)] historical_try: Option<server::TaskTry>,
    #[props(default)] historical: bool,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let language = shell.language();
    let selected_try_number = task_instance.try_number;
    let live_try_number = live_task_instance
        .as_ref()
        .map(|instance| instance.try_number)
        .unwrap_or(selected_try_number);
    let mut selected_try = use_signal(|| initial_try_number(selected_try_number));
    let try_number = selected_try();

    let params = current_query();
    let region = super::region_query(&params);
    let inspect_history = super::is_exact_try_view(&params);
    // `TaskTrySelect` and `BlockingDeps` address the fetched instance, not the URL.
    let instance_map_index = i64::from(task_instance.map_index);
    let instance_region = super::instance_region(&task_instance);

    let try_query = use_query(
        server::try_key(&dag_id, &run_id, &task_id, try_number, map_index, &region),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance_try(dag_id, run_id, task_id, try_number, map_index, region)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: !historical,
            ..QueryOptions::default()
        },
    )?;
    let current_try = try_query.data.clone();

    let tries_query = use_query(
        server::tries_key(&dag_id, &run_id, &task_id, instance_map_index, &instance_region),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = instance_region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance_tries(dag_id, run_id, task_id, instance_map_index, region)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: inspect_history || selected_try_number > 1,
            ..QueryOptions::default()
        },
    )?;

    let links_query = use_query(
        server::links_key(&dag_id, &run_id, &task_id, try_number, map_index, &region),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance_links(dag_id, run_id, task_id, try_number, map_index, region)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: !historical,
            ..QueryOptions::default()
        },
    )?;

    let live = live_task_instance.as_ref().unwrap_or(&task_instance);
    let pending = !historical
        && matches!(
            live.state.as_deref(),
            None | Some("queued") | Some("scheduled")
        );
    let dependencies_query = use_query(
        server::dependencies_key(&dag_id, &run_id, &task_id, instance_map_index, &instance_region),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = instance_region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance_dependencies(dag_id, run_id, task_id, instance_map_index, region)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: pending,
            ..QueryOptions::default()
        },
    )?;

    let mut tries: BTreeMap<i32, Option<String>> = BTreeMap::new();
    if let Some(collection) = tries_query.data.as_ref() {
        for try_instance in &collection.task_instances {
            tries.insert(try_instance.try_number, try_instance.state.clone());
        }
    }
    tries.insert(selected_try_number, task_instance.state.clone());

    let select_try = use_callback(move |next: i32| {
        let mut params = current_query();
        if !historical && next == live_try_number {
            params.remove_raw(TRY_NUMBER_KEY);
        } else {
            params.set_raw(TRY_NUMBER_KEY, next.to_string());
        }
        replace_url(&path, &params);
        selected_try.set(next);
    });

    let try_text = if historical {
        historical_try.as_ref()
    } else {
        current_try.as_ref()
    };
    let try_state = try_text
        .and_then(|instance| instance.state.as_deref())
        .and_then(TaskState::from_api);
    let try_state_label = try_text
        .and_then(|instance| instance.state.clone())
        .unwrap_or_else(|| shell.t("common", "states.no_status"));
    let try_state_reason = try_text
        .and_then(|instance| {
            state_reason_key(instance.state.as_deref())
                .and(instance.state_reason.as_deref())
                .filter(|reason| !reason.is_empty())
        })
        .map(str::to_string);
    let trigger = trigger_without_kwargs(live.trigger.as_ref());
    let live_dag_version = if historical {
        live_task_instance
            .as_ref()
            .and_then(|instance| instance.dag_version.clone())
    } else {
        task_instance.dag_version.clone()
    };
    let displayed_map_index = server::effective_map_index(&task_instance);
    let value = |value: Option<&Value>| value_text(value);

    rsx! {
        div { class: "ti-details",
            if tries.last_key_value().is_some_and(|(number, _)| *number > 1) {
                div { class: "ti-tries",
                    h3 { class: "ti-details__heading", {shell.t("components", "taskTries")} }
                    div { class: "ti-tries__buttons",
                        for (number, state) in tries {
                            button {
                                r#type: "button",
                                class: if number == try_number { "ti-try-button ti-try-button--active" } else { "ti-try-button" },
                                "data-testid": "log-attempt-select-button-{number}",
                                onclick: move |_| select_try.call(number),
                                "{number}"
                                StateBadge {
                                    state: state.as_deref().and_then(TaskState::from_api),
                                }
                            }
                        }
                    }
                }
            }
            if !historical
                && let Some(links) = links_query.data.as_ref().filter(|links| !links.extra_links.is_empty())
            {
                div { class: "ti-links",
                    h3 { class: "ti-details__heading", {shell.t("dag", "extraLinks")} }
                    div { class: "ti-links__buttons",
                        for (label, url) in &links.extra_links {
                            if let Some(url) = url.as_deref().and_then(safe_link) {
                                a {
                                    class: "airflow-button airflow-button--surface airflow-button--sm",
                                    href: url.clone(),
                                    target: link_target(&url),
                                    rel: "noopener noreferrer",
                                    "{label}"
                                }
                            }
                        }
                    }
                }
            }
            if !historical
                && let Some(dependencies) = dependencies_query
                    .data
                    .as_ref()
                    .filter(|dependencies| !dependencies.dependencies.is_empty())
            {
                div { class: "ti-dependencies",
                    h3 { class: "ti-details__heading", {shell.t("dag", "blockingDeps.title")} }
                    table { class: "ti-table",
                        thead {
                            tr {
                                th { {shell.t("dag", "blockingDeps.dependency")} }
                                th { {shell.t("dag", "blockingDeps.reason")} }
                            }
                        }
                        tbody {
                            for dependency in &dependencies.dependencies {
                                tr {
                                    td { "{dependency.name}" }
                                    td { "{dependency.reason}" }
                                }
                            }
                        }
                    }
                }
            }
            table { class: "ti-table",
                tbody {
                    Row { label: shell.t("common", "state"),
                        span { class: "ti-state",
                            StateBadge { state: try_state }
                            "{try_state_label}"
                        }
                    }
                    if let Some(reason) = try_state_reason {
                        Row { label: shell.t("common", "taskInstance.stateReason"), {reason} }
                    }
                    Row { label: shell.t("common", "taskId"),
                        div { class: "ti-cell-copy",
                            span { {try_text.map(|instance| instance.task_id.clone()).unwrap_or_default()} }
                            CopyButton { value: try_text.map(|instance| instance.task_id.clone()).unwrap_or_default() }
                        }
                    }
                    Row { label: shell.t("common", "runId"),
                        div { class: "ti-cell-copy",
                            span { {try_text.map(|instance| instance.dag_run_id.clone()).unwrap_or_default()} }
                            CopyButton { value: try_text.map(|instance| instance.dag_run_id.clone()).unwrap_or_default() }
                        }
                    }
                    Row { label: shell.t("common", "mapIndex"),
                        {try_text.map(|_| displayed_map_index.to_string()).unwrap_or_default()}
                    }
                    if multi_team && let Some(team) = live.team_name.clone() {
                        Row { label: shell.t("common", "dagDetails.team"),
                            crate::pages::teams::TeamName { team_name: Some(team) }
                        }
                    }
                    Row { label: shell.t("common", "task.operator"),
                        {try_text.and_then(|instance| instance.operator_name.clone()).unwrap_or_default()}
                    }
                    Row { label: shell.t("common", "duration"),
                        {render_duration(try_text.and_then(|instance| instance.duration), &language).unwrap_or_default()}
                    }
                    Row { label: shell.t("common", "taskInstance.scheduledWhen"),
                        Time {
                            datetime: try_text.and_then(|instance| instance.scheduled_when.clone()),
                            timezone: timezone.clone(),
                        }
                    }
                    Row { label: shell.t("common", "taskInstance.queuedWhen"),
                        Time {
                            datetime: try_text.and_then(|instance| instance.queued_when.clone()),
                            timezone: timezone.clone(),
                        }
                    }
                    Row { label: shell.t("common", "startDate"),
                        Time {
                            datetime: try_text.and_then(|instance| instance.start_date.clone()),
                            timezone: timezone.clone(),
                        }
                    }
                    Row { label: shell.t("common", "endDate"),
                        Time {
                            datetime: try_text.and_then(|instance| instance.end_date.clone()),
                            timezone: timezone.clone(),
                        }
                    }
                    if let Some(retry_at) = try_text.and_then(|instance| instance.retry_at.clone()) {
                        Row { label: shell.t("common", "taskInstance.retryAt"),
                            Time { datetime: retry_at, timezone: timezone.clone() }
                        }
                    }
                    Row { label: shell.t("common", "taskInstance.dagVersion"),
                        if let Some(version) = live_dag_version.clone() {
                            DagVersionDetails { version, timezone: timezone.clone() }
                        }
                    }
                    Row { label: shell.t("common", "taskInstance.pid"),
                        div { class: "ti-cell-copy",
                            span { {try_text.and_then(|instance| instance.pid).map(|pid| pid.to_string()).unwrap_or_default()} }
                            CopyButton {
                                value: try_text.and_then(|instance| instance.pid).map(|pid| pid.to_string()).unwrap_or_default()
                            }
                        }
                    }
                    Row { label: shell.t("common", "taskInstance.hostname"),
                        div { class: "ti-cell-copy",
                            span { {try_text.and_then(|instance| instance.hostname.clone()).unwrap_or_default()} }
                            CopyButton {
                                value: try_text.and_then(|instance| instance.hostname.clone()).unwrap_or_default()
                            }
                        }
                    }
                    Row { label: shell.t("common", "taskInstance.unixname"),
                        {try_text.and_then(|instance| instance.unixname.clone()).unwrap_or_default()}
                    }
                    Row { label: shell.t("common", "taskInstance.pool"),
                        {try_text.and_then(|instance| instance.pool.clone()).unwrap_or_default()}
                    }
                    Row { label: shell.t("common", "taskInstance.queue"),
                        {try_text.and_then(|instance| instance.queue.clone()).unwrap_or_default()}
                    }
                    Row { label: shell.t("common", "taskInstance.priorityWeight"),
                        {try_text.and_then(|instance| instance.priority_weight).map(|weight| weight.to_string()).unwrap_or_default()}
                    }
                    Row { label: shell.t("common", "taskInstance.executor"),
                        {try_text.and_then(|instance| instance.executor_config.clone()).unwrap_or_default()}
                    }
                }
            }
            div { class: "ti-additional",
                h3 { class: "ti-details__heading", {shell.t("common", "taskInstance.additionalAttributes")} }
                table { class: "ti-table",
                    tbody {
                        Row { label: shell.t("common", "taskInstance.id"),
                            {text_value(try_text.map(|instance| instance.id.as_str()))}
                        }
                        Row { label: shell.t("common", "tryNumber"),
                            {try_text.map(|instance| instance.try_number.to_string()).unwrap_or_default()}
                        }
                        Row { label: shell.t("common", "taskInstance.maxTries"),
                            {try_text.map(|instance| instance.max_tries.to_string()).unwrap_or_default()}
                        }
                        Row { label: shell.t("common", "dagId"),
                            {text_value(try_text.map(|instance| instance.dag_id.as_str()))}
                        }
                        if !historical {
                            Row { label: shell.t("common", "taskInstance.trigger"),
                                {value(trigger.as_ref())}
                            }
                            Row { label: shell.t("common", "taskInstance.triggerer.job"),
                                {value(live.triggerer_job.as_ref())}
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `stateReason.ts`: only these two states show a reason.
fn state_reason_key(state: Option<&str>) -> Option<&'static str> {
    match state {
        Some("failed") => Some("failed"),
        Some("up_for_retry") => Some("upForRetry"),
        _ => None,
    }
}

/// The try selected on load: `?try_number`, else the live try.
fn initial_try_number(live: i32) -> i32 {
    current_query()
        .get_raw(TRY_NUMBER_KEY)
        .and_then(|value| value.parse::<i32>().ok())
        .unwrap_or(live)
}

/// `triggerWithoutKwargs`: the kwargs are the DAG author's payload, not part of the trigger.
fn trigger_without_kwargs(trigger: Option<&Value>) -> Option<Value> {
    let mut map = trigger?.as_object()?.clone();
    map.remove("kwargs");
    Some(Value::Object(map))
}

/// `renderValue` for a text column: an absent value is `None`.
fn text_value(value: Option<&str>) -> String {
    match value {
        None | Some("") => "None".to_string(),
        Some(text) => text.to_string(),
    }
}

/// `renderValue`: null/empty is `None`, scalars as text, objects as their JSON.
fn value_text(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "None".to_string(),
        Some(Value::String(text)) if text.is_empty() => "None".to_string(),
        Some(Value::String(text)) => text.clone(),
        Some(Value::Number(number)) => number.to_string(),
        Some(Value::Bool(boolean)) => boolean.to_string(),
        Some(other) => serde_json::to_string_pretty(other).unwrap_or_default(),
    }
}

/// `getSafeExternalUrl`: only absolute HTTP(S) links and same-origin paths are rendered.
fn safe_link(url: &str) -> Option<String> {
    if url.starts_with("http://") || url.starts_with("https://") || url.starts_with('/') {
        Some(url.to_string())
    } else {
        None
    }
}

fn link_target(url: &str) -> &'static str {
    if url.starts_with("http://") || url.starts_with("https://") {
        "_blank"
    } else {
        "_self"
    }
}

#[component]
pub(super) fn Row(label: String, children: Element) -> Element {
    rsx! {
        tr {
            td { class: "ti-table__label", "{label}" }
            td { {children} }
        }
    }
}

#[component]
pub(crate) fn CopyButton(value: String) -> Element {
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

/// `DagVersionDetails`: the version row expanded into its own striped table.
#[component]
fn DagVersionDetails(version: DagVersionResponse, timezone: String) -> Element {
    let shell = use_shell();
    rsx! {
        table { class: "ti-table ti-table--nested", "data-testid": "dag-version-details",
            tbody {
                Row { label: shell.t("components", "versionDetails.versionId"), "{version.id}" }
                Row { label: shell.t("components", "versionDetails.bundleName"),
                    {version.bundle_name.clone().unwrap_or_default()}
                }
                if let Some(bundle_version) = version.bundle_version {
                    Row { label: shell.t("components", "versionDetails.bundleVersion"), "{bundle_version}" }
                }
                if let Some(bundle_url) = version.bundle_url {
                    Row { label: shell.t("components", "versionDetails.bundleLink"),
                        a { href: bundle_url.clone(), "{bundle_url}" }
                    }
                }
                Row { label: shell.t("components", "versionDetails.createdAt"),
                    Time { datetime: version.created_at, timezone }
                }
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_reason_only_shows_for_the_states_that_carry_one() {
        assert_eq!(state_reason_key(Some("failed")), Some("failed"));
        assert_eq!(state_reason_key(Some("running")), None);
    }

    #[test]
    fn the_trigger_keeps_every_field_but_the_kwargs() {
        let trigger = json!({"id": 1, "classpath": "a.b", "kwargs": {"x": 1}});
        let trimmed = trigger_without_kwargs(Some(&trigger)).expect("object");
        assert!(trimmed.get("kwargs").is_none());
        assert_eq!(trimmed.get("classpath").and_then(Value::as_str), Some("a.b"));
        assert!(trigger_without_kwargs(Some(&json!(null))).is_none());
    }

    #[test]
    fn the_value_cell_matches_the_reference_none_and_object_rules() {
        assert_eq!(value_text(None), "None");
        assert_eq!(value_text(Some(&json!(null))), "None");
        assert_eq!(value_text(Some(&json!(""))), "None");
        assert_eq!(value_text(Some(&json!("text"))), "text");
        assert_eq!(value_text(Some(&json!(3))), "3");
        assert_eq!(value_text(Some(&json!(true))), "true");
        assert!(value_text(Some(&json!({"a": 1}))).contains("\"a\""));
    }

    #[test]
    fn only_http_and_same_origin_links_are_safe() {
        assert!(safe_link("https://example.com/x").is_some());
        assert!(safe_link("/dags/canary").is_some());
        assert!(safe_link("javascript:alert(1)").is_none());
        assert_eq!(link_target("https://example.com"), "_blank");
        assert_eq!(link_target("/dags/canary"), "_self");
    }

    fn instance(team_name: Option<&str>) -> TaskInstanceResponse {
        serde_json::from_value(json!({
            "id": "ti-1",
            "task_id": "extract",
            "dag_id": "canary",
            "dag_run_id": "run",
            "map_index": -1,
            "in_loop": false,
            "logical_date": null,
            "run_after": null,
            "start_date": "2026-01-01T00:00:00Z",
            "end_date": "2026-01-01T00:00:30Z",
            "duration": 30.0,
            "state": "success",
            "try_number": 1,
            "max_tries": 1,
            "task_display_name": "Extract",
            "dag_display_name": "Canary",
            "hostname": null,
            "unixname": null,
            "pool": "default_pool",
            "pool_slots": 1,
            "queue": null,
            "priority_weight": 1,
            "operator": null,
            "operator_name": "PythonOperator",
            "queued_when": null,
            "scheduled_when": null,
            "pid": null,
            "executor": null,
            "executor_config": "{}",
            "note": null,
            "rendered_map_index": null,
            "trigger": null,
            "triggerer_job": null,
            "dag_version": null,
            "team_name": team_name,
            "state_reason": null,
            "retry_at": null
        }))
        .expect("fixture TaskInstanceResponse")
    }

    #[test]
    fn the_details_table_shows_the_team_row_only_in_multi_team() {
        let ti = instance(Some("team_a"));
        let render = |multi_team, live: Option<TaskInstanceResponse>, selected| {
            crate::pages::runs::test_support::render_with_shell(rsx! {
                TaskInstanceDetailsTab {
                    dag_id: "canary".to_string(),
                    run_id: "run".to_string(),
                    task_id: "extract".to_string(),
                    map_index: -1,
                    path: "/dags/canary/runs/run/tasks/extract/details".to_string(),
                    task_instance: selected,
                    live_task_instance: live,
                    multi_team,
                }
            })
        };
        let html = render(true, Some(ti.clone()), ti.clone());
        let map_index = html.find("Map Index").expect("map index row");
        let team = html.find(">Team<").expect("team row");
        let operator = html.find("Operator").expect("operator row");
        assert!(map_index < team && team < operator, "{html}");
        assert!(html.contains("airflow-team-link"), "{html}");
        assert!(html.contains("href=\"/dags?teams=team_a\""), "{html}");

        let off = render(false, Some(ti.clone()), ti.clone());
        assert!(!off.contains("airflow-team-link"), "{off}");
        assert!(!off.contains(">Team<"), "{off}");

        let historical = render(true, None, instance(None));
        assert!(!historical.contains("airflow-team-link"), "{historical}");
        assert!(!historical.contains(">Team<"), "{historical}");
    }
}
