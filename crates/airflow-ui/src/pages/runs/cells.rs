//! Shared cells for the two run lists: links, state/run-type badges, Dag versions and the
//! collapsed JSON preview.
//!
//! Sources: `components/{DagVersion,RunTypeIcon,StateBadge,TruncatedText}.tsx`,
//! `components/RenderedJsonField.tsx`, `components/JsonPreviewBadges.tsx`,
//! `utils/jsonPreview.ts` and `utils/links.ts` (Apache Airflow 3.4.0).

use airflow_ui_api::dto::runs::{DagRunResponse, DagVersionResponse, TaskInstanceResponse};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{Palette, RunTypeIcon, StateBadge, TaskState};
use dioxus::prelude::*;
use serde_json::Value;

use crate::shell::ShellContext;

/// `/dags/{dag_id}/runs/{run_id}`.
pub(crate) fn dag_run_href(run: &DagRunResponse) -> String {
    format!("/dags/{}/runs/{}", run.dag_id, run.dag_run_id)
}

/// `getTaskInstanceLink` (`utils/links.ts:29-63`) without the region query when the row has none.
pub(crate) fn task_instance_href(ti: &TaskInstanceResponse) -> String {
    let path = if ti.map_index >= 0 {
        format!(
            "/dags/{}/runs/{}/tasks/{}/mapped/{}",
            ti.dag_id, ti.dag_run_id, ti.task_id, ti.map_index
        )
    } else {
        format!(
            "/dags/{}/runs/{}/tasks/{}",
            ti.dag_id, ti.dag_run_id, ti.task_id
        )
    };
    match (&ti.region_id, ti.region_index) {
        (Some(region_id), Some(region_index)) => {
            format!("{path}?region_id={region_id}&region_index={region_index}")
        }
        _ => path,
    }
}

/// A `StateBadge` with the translated state name.
pub(crate) fn state_badge(
    shell: &ShellContext,
    state: Option<&str>,
    none_label: Option<&str>,
) -> Element {
    let parsed = state.and_then(TaskState::from_api);
    let label = match state {
        Some(state) => shell.t("common", &format!("states.{state}")),
        None => none_label
            .map(str::to_string)
            .unwrap_or_else(|| shell.t("common", "states.none")),
    };
    rsx! { StateBadge { state: parsed, "{label}" } }
}

/// `RunTypeIcon` + `common:runTypes.*`, as the run-type column renders it.
pub(crate) fn run_type_cell(shell: &ShellContext, run_type: &str) -> Element {
    let parsed = airflow_ui_kit::RunType::from_api(run_type);
    let label = shell.t("common", &format!("runTypes.{run_type}"));
    rsx! {
        div { class: "runs-run-type",
            RunTypeIcon { run_type: parsed }
            p { class: "runs-text", "{label}" }
        }
    }
}

/// `components:versionSelect.versionCode`; a missing version renders nothing.
pub(crate) fn dag_version_cell(
    shell: &ShellContext,
    version: Option<&DagVersionResponse>,
) -> Element {
    let Some(version) = version else {
        return rsx! {};
    };
    let label = shell.t_args(
        "components",
        "versionSelect.versionCode",
        &TranslateArgs::new().var("versionCode", version.version_number),
    );
    rsx! {
        // The React tooltip shows the version's creation time; the title keeps it reachable
        // without a portal in every cell.
        span {
            class: "runs-dag-version",
            "data-testid": "dag-version",
            title: version.created_at.clone().unwrap_or_default(),
            "{label}"
        }
    }
}

/// `LimitedItemsList` for the run's Dag versions: max 4 then `+N more`.
pub(crate) fn dag_versions_cell(shell: &ShellContext, versions: &[DagVersionResponse]) -> Element {
    if versions.is_empty() {
        return rsx! {};
    }
    const MAX_ITEMS: usize = 4;
    let shown = versions.len().min(MAX_ITEMS);
    let remaining = versions.len().saturating_sub(MAX_ITEMS);
    let remaining_label = shell.t_args(
        "components",
        "limitedList",
        &TranslateArgs::new().count(remaining as f64),
    );
    rsx! {
        span { class: "runs-version-list", "data-testid": "limited-items-list",
            span { class: "runs-version-inner",
                for (index, version) in versions.iter().take(shown).enumerate() {
                    if index > 0 {
                        span { class: "runs-version-separator", ", " }
                    }
                    {dag_version_cell(shell, Some(version))}
                }
                if remaining > 0 {
                    span { class: "runs-version-separator", ", " }
                }
                if remaining == 1 {
                    {dag_version_cell(shell, versions.get(MAX_ITEMS))}
                } else if remaining > 1 {
                    span { class: "runs-version-more", "{remaining_label}" }
                }
            }
        }
    }
}

fn is_primitive(value: &Value) -> bool {
    matches!(
        value,
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)
    )
}

/// One badge of a collapsed JSON field.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct JsonPreviewEntry {
    pub id: String,
    pub label: Option<String>,
    pub value: String,
    pub is_complex: bool,
    pub item_count: Option<usize>,
}

/// `getJsonPreviewEntries` (`utils/jsonPreview.ts`): one badge per top-level entry.
pub(crate) fn json_preview_entries(content: &Value) -> Option<Vec<JsonPreviewEntry>> {
    match content {
        Value::Array(items) => {
            if items.is_empty() {
                return None;
            }
            if items.iter().all(is_primitive) {
                return Some(
                    items
                        .iter()
                        .enumerate()
                        .map(|(index, value)| JsonPreviewEntry {
                            id: index.to_string(),
                            label: None,
                            value: format_value(value).1,
                            is_complex: format_value(value).0,
                            item_count: None,
                        })
                        .collect(),
                );
            }
            Some(vec![JsonPreviewEntry {
                id: "items".to_string(),
                label: None,
                value: "[…]".to_string(),
                is_complex: true,
                item_count: Some(items.len()),
            }])
        }
        Value::Object(entries) => {
            if entries.is_empty() {
                return None;
            }
            Some(
                entries
                    .iter()
                    .map(|(key, value)| {
                        let (is_complex, value) = format_value(value);
                        JsonPreviewEntry {
                            id: key.clone(),
                            label: Some(key.clone()),
                            value,
                            is_complex,
                            item_count: None,
                        }
                    })
                    .collect(),
            )
        }
        _ => None,
    }
}

fn format_value(value: &Value) -> (bool, String) {
    match value {
        Value::String(text) => (
            false,
            if text.is_empty() {
                "\"\"".to_string()
            } else {
                text.clone()
            },
        ),
        Value::Null => (false, "null".to_string()),
        Value::Bool(value) => (false, value.to_string()),
        Value::Number(value) => (false, value.to_string()),
        Value::Array(items) => (
            true,
            if items.is_empty() {
                "[]".to_string()
            } else {
                "[…]".to_string()
            },
        ),
        Value::Object(entries) => (
            true,
            if entries.is_empty() {
                "{}".to_string()
            } else {
                "{…}".to_string()
            },
        ),
    }
}

/// `JsonPreviewBadges`: a single-line preview that opens the full payload.
pub(crate) fn json_preview(
    shell: &ShellContext,
    content: &Value,
    max_width: u32,
    on_expand: EventHandler<()>,
) -> Element {
    const MIN_VALUE_CHARS: usize = 12;
    const MAX_VALUE_CHARS: usize = 40;
    const CHAR_WIDTH: f64 = 7.3;
    const BADGE_CHROME: f64 = 20.0;
    const MORE_BUTTON_WIDTH: f64 = 64.0;

    let Some(entries) = json_preview_entries(content) else {
        return rsx! {};
    };
    let mut previews = Vec::with_capacity(entries.len());
    for entry in &entries {
        let full = match entry.item_count {
            Some(count) => shell.t_args(
                "components",
                "jsonPreview.items",
                &TranslateArgs::new().count(count as f64),
            ),
            None => entry.value.split_whitespace().collect::<Vec<_>>().join(" "),
        };
        let label_chars = entry
            .label
            .as_ref()
            .map_or(0, |label| label.chars().count() + 1) as f64;
        let room = ((f64::from(max_width) - BADGE_CHROME) / CHAR_WIDTH - label_chars).floor();
        let value_chars = (room as usize).clamp(MIN_VALUE_CHARS, MAX_VALUE_CHARS);
        let text = if full.chars().count() > value_chars {
            format!("{}…", full.chars().take(value_chars).collect::<String>())
        } else {
            full.clone()
        };
        let is_elided = entry.is_complex || text != full;
        previews.push((entry, full, text, is_elided));
    }

    let mut visible: Vec<(usize, String, String, bool)> = Vec::new();
    let mut used_width = 0.0;
    for (index, preview) in previews.iter().enumerate() {
        let label_chars = preview
            .0
            .label
            .as_ref()
            .map_or(0, |label| label.chars().count() + 1) as f64;
        let badge_width =
            (preview.2.chars().count() as f64 + label_chars) * CHAR_WIDTH + BADGE_CHROME;
        let needs_button = index < previews.len() - 1
            || preview.3
            || visible
                .iter()
                .any(|(_, _, _, elided): &(usize, String, String, bool)| *elided);
        if !visible.is_empty()
            && used_width + badge_width + if needs_button { MORE_BUTTON_WIDTH } else { 0.0 }
                > f64::from(max_width)
        {
            break;
        }
        visible.push((index, preview.1.clone(), preview.2.clone(), preview.3));
        used_width += badge_width;
    }

    let hidden_count = previews.len() - visible.len();
    let can_expand = hidden_count > 0 || visible.iter().any(|(_, _, _, elided)| *elided);
    let preview_width =
        (used_width + if can_expand { MORE_BUTTON_WIDTH } else { 0.0 }).min(f64::from(max_width));
    let badge_max_width = f64::from(max_width) - if can_expand { MORE_BUTTON_WIDTH } else { 0.0 };
    let more_label = if hidden_count > 0 {
        shell.t_args(
            "components",
            "limitedList",
            &TranslateArgs::new().count(hidden_count as f64),
        )
    } else {
        shell.t("common", "expand.expand")
    };

    rsx! {
        span {
            class: "runs-json-preview",
            "data-testid": "json-preview-badges",
            style: format!("gap:var(--chakra-spacing-1);min-width:{preview_width}px"),
            for (index, _full, text, is_elided) in visible {
                {
                    let entry = &entries[index];
                    let label = entry.label.clone().unwrap_or_default();
                    let style = format!(
                        "{}max-width:{badge_max_width}px;overflow:hidden;white-space:nowrap;",
                        Palette::Gray.css_vars()
                    );
                    rsx! {
                        span {
                            class: "airflow-badge airflow-badge--surface airflow-badge--sm runs-json-badge",
                            style,
                            title: entry.value.clone(),
                            if !label.is_empty() {
                                span { class: "runs-json-label", "{label}:" }
                            }
                            span {
                                class: if is_elided { "runs-json-value runs-json-value--muted" } else { "runs-json-value" },
                                "{text}"
                            }
                        }
                    }
                }
            }
            if can_expand {
                button {
                    r#type: "button",
                    class: "airflow-button airflow-button--subtle airflow-button--xs runs-json-more",
                    "data-testid": "json-preview-more",
                    onclick: move |_| on_expand.call(()),
                    "{more_label}"
                }
            }
        }
    }
}

/// The expanded form of [`json_preview`]: the formatted payload without Monaco.
pub(crate) fn json_editor(content: &Value) -> Element {
    let pretty = serde_json::to_string_pretty(content).unwrap_or_else(|_| "{}".to_string());
    rsx! {
        pre { class: "runs-json-editor", "{pretty}" }
    }
}

/// `DagVersionResponse` cell used by the Task Instances list.
pub(crate) fn task_instance_version_cell(
    shell: &ShellContext,
    ti: &TaskInstanceResponse,
) -> Element {
    dag_version_cell(shell, ti.dag_version.as_ref())
}

/// `formatNumber(selected, language)` for the ActionBar.
pub(crate) fn selected_label(shell: &ShellContext, count: usize) -> String {
    format!(
        "{} {}",
        airflow_ui_kit::format_number(count),
        shell.t("common", "selected")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn preview_flattens_top_level_entries() {
        let entries =
            json_preview_entries(&json!({"country": "FR", "nested": {"a": 1}, "items": [1, 2]}))
                .unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].label.as_deref(), Some("country"));
        assert_eq!(entries[0].value, "FR");
        assert!(entries[1].is_complex);
        assert_eq!(entries[1].value, "{…}");
        assert_eq!(entries[2].value, "[…]");
    }

    #[test]
    fn an_empty_object_and_array_have_no_preview() {
        assert!(json_preview_entries(&json!({})).is_none());
        assert!(json_preview_entries(&json!([])).is_none());
    }

    #[test]
    fn a_primitive_array_renders_one_badge_per_item() {
        let entries = json_preview_entries(&json!([1, "two", true])).unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].value, "1");
        assert_eq!(entries[1].value, "two");
    }

    #[test]
    fn links_follow_the_reference_urls() {
        let mut ti = fixture_ti();
        assert_eq!(task_instance_href(&ti), "/dags/d/runs/r/tasks/work");
        ti.map_index = 2;
        assert_eq!(
            task_instance_href(&ti),
            "/dags/d/runs/r/tasks/work/mapped/2"
        );
        ti.region_id = Some("region".into());
        ti.region_index = Some(2);
        assert!(task_instance_href(&ti).ends_with("?region_id=region&region_index=2"));
    }

    fn fixture_ti() -> TaskInstanceResponse {
        TaskInstanceResponse {
            id: "1".into(),
            task_id: "work".into(),
            dag_id: "d".into(),
            dag_run_id: "r".into(),
            map_index: -1,
            region_id: None,
            region_index: None,
            in_loop: false,
            loop_iteration: None,
            logical_date: None,
            run_after: None,
            start_date: None,
            end_date: None,
            duration: None,
            state: None,
            try_number: 0,
            max_tries: 0,
            task_display_name: "work".into(),
            dag_display_name: "D".into(),
            hostname: None,
            unixname: None,
            pool: "default_pool".into(),
            pool_slots: 1,
            queue: None,
            priority_weight: None,
            operator: None,
            operator_name: None,
            queued_when: None,
            scheduled_when: None,
            pid: None,
            executor: None,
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
}
