//! RT-10: the Dag Versions tab.
//!
//! Ports `pages/Dag/Versions/{Versions,SelectedVersionsDiff,VersionDiff,DiffValue,PathText,
//! DiffUnavailableAlert,MaxChangesField}.tsx` (Apache Airflow 3.4.0): the base/target version
//! selects, the max-changes bound, the prompt before both are chosen, and the change table of
//! `GET /api/v2/dags/{dag_id}/dagVersions/diff`.
//!
//! The three controls live in the URL under the reference keys (`base_version_number`,
//! `target_version_number`, `max_changes`), written with `replace` like `setSearchParams(...,
//! { replace: true })`. `max_changes` is clamped to the endpoint's 5000 so a hand-edited link
//! cannot make the request fail.
//!
//! Named stand-ins:
//! - The object/array value preview is a collapsed `<details>` with the pretty JSON instead of
//!   `RenderedJsonField`'s badge list and editor.
//! - The truncation notice is a `title` on the warning icon instead of a tooltip.

use dioxus::prelude::*;

use airflow_ui_api::{QueryKey, QueryParams};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    ApiError, Badge, DataTable, DataTableColumn, DataTableRow, ErrorAlert, TableDisplay,
    state::Palette,
};

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::{
    self, DagVersionCollection, DagVersionDiff, DagVersionDiffChange, dag_version_diff_key,
    dag_versions_key,
};
use crate::shell::{table_labels, use_shell};

use super::code::VersionSelect;
use super::query::current_query;

/// `MAX_ALLOWED_CHANGES` on the diff endpoint (`dag_versions.py`): the real guard.
const MAX_CHANGES_LIMIT: i64 = 5000;
/// `DEFAULT_MAX_CHANGES` on the endpoint, named by the truncation notice.
const DEFAULT_MAX_CHANGES: i64 = 500;
const VERSIONS_QUERY: &str = "order_by=-version_number";

/// The URL state of the tab.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct VersionsState {
    base: Option<i32>,
    target: Option<i32>,
    max_changes: Option<i64>,
}

impl VersionsState {
    fn read(params: &QueryParams) -> Self {
        Self {
            base: positive_i32(params.get(QueryKey::BaseVersionNumber)),
            target: positive_i32(params.get(QueryKey::TargetVersionNumber)),
            max_changes: positive_int(params.get(QueryKey::MaxChanges))
                .map(|value| value.min(MAX_CHANGES_LIMIT)),
        }
    }

    fn write(&self, params: &mut QueryParams) {
        params.remove(QueryKey::BaseVersionNumber);
        params.remove(QueryKey::TargetVersionNumber);
        params.remove(QueryKey::MaxChanges);
        if let Some(base) = self.base {
            params.set(QueryKey::BaseVersionNumber, base.to_string());
        }
        if let Some(target) = self.target {
            params.set(QueryKey::TargetVersionNumber, target.to_string());
        }
        if let Some(max_changes) = self.max_changes {
            params.set(QueryKey::MaxChanges, max_changes.to_string());
        }
    }

    fn query(&self) -> Option<String> {
        let (base, target) = (self.base?, self.target?);
        let mut query =
            format!("base_version_number={base}&target_version_number={target}");
        if let Some(max_changes) = self.max_changes {
            query.push_str(&format!("&max_changes={max_changes}"));
        }
        Some(query)
    }
}

fn positive_int(raw: Option<&str>) -> Option<i64> {
    raw.and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value > 0)
}

fn positive_i32(raw: Option<&str>) -> Option<i32> {
    raw.and_then(|value| value.parse::<i32>().ok())
        .filter(|value| *value > 0)
}

/// The Dag Versions tab.
#[component]
pub(crate) fn VersionsTab(dag_id: String) -> Element {
    let shell = use_shell();
    let initial = use_hook(|| VersionsState::read(&current_query()));
    let mut state = use_signal(|| initial.clone());

    let versions_query = use_query(
        dag_versions_key(&dag_id, VERSIONS_QUERY),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    server_fns::dag_versions(dag_id, VERSIONS_QUERY.to_string())
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let versions = versions_query
        .data
        .clone()
        .unwrap_or(DagVersionCollection {
            dag_versions: Vec::new(),
            total_entries: 0,
        })
        .dag_versions;

    let current = state();
    let diff_params = current.query();
    let diff_query = use_query(
        dag_version_diff_key(&dag_id, diff_params.as_deref().unwrap_or_default()),
        {
            let dag_id = dag_id.clone();
            let query = diff_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    match query {
                        Some(query) => server_fns::dag_version_diff(dag_id, query)
                            .await
                            .map(Some)
                            .map_err(QueryError::from_server_fn),
                        None => Ok(None),
                    }
                }
            }
        },
        QueryOptions {
            enabled: diff_params.is_some(),
            ..QueryOptions::default()
        },
    )?;
    let diff = diff_query.data.clone().flatten();
    let truncated = diff.as_ref().is_some_and(|diff| diff.truncated);
    let error = diff_query.error.as_ref().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });

    let apply = use_callback({
        let dag_id = dag_id.clone();
        move |next: VersionsState| {
            let mut params = current_query();
            next.write(&mut params);
            state.set(next);
            replace_url(&format!("/dags/{dag_id}/versions"), &params);
        }
    });

    let css = super::code::CODE_CSS_DAG;
    rsx! {
        style { dangerous_inner_html: "{css}" }
        div { class: "dag-versions",
            div { class: "dag-versions__filters",
                VersionSelect {
                    versions: versions.clone(),
                    selected: current.base,
                    label: Some(shell.t("dag", "versions.base")),
                    placeholder: shell.t("components", "versionSelect.placeholder"),
                    width: "240px",
                    variant: super::code::SelectVariant::Compare,
                    test_id: None,
                    on_select: move |version: i32| {
                        let mut next = state();
                        next.base = Some(version);
                        apply.call(next);
                    },
                }
                VersionSelect {
                    versions: versions.clone(),
                    selected: current.target,
                    label: Some(shell.t("dag", "versions.target")),
                    placeholder: shell.t("components", "versionSelect.placeholder"),
                    width: "240px",
                    variant: super::code::SelectVariant::Compare,
                    test_id: None,
                    on_select: move |version: i32| {
                        let mut next = state();
                        next.target = Some(version);
                        apply.call(next);
                    },
                }
                MaxChangesField {
                    max_changes: current.max_changes,
                    truncated,
                    on_commit: move |value: Option<i64>| {
                        let mut next = state();
                        next.max_changes = value;
                        apply.call(next);
                    },
                }
            }
            if current.base.is_none() || current.target.is_none() {
                p { class: "dag-versions__prompt", {shell.t("dag", "versions.selectPrompt")} }
            } else {
                ErrorAlert { error: error.clone() }
                // The reference keeps the progress bar in the flow (visibility toggled), so the
                // table starts 6 px lower even when the comparison already loaded.
                div {
                    class: "dag-versions__progress",
                    role: "progressbar",
                    style: if diff_query.is_loading() { "visibility:visible" } else { "visibility:hidden" },
                    div { class: "dag-versions__progress-range" }
                }
                if let Some(diff) = diff.clone() {
                    VersionDiffView { diff }
                }
            }
        }
    }
}

/// `MaxChangesField`: the Chakra NumberInput (input plus its stepper control).
#[component]
fn MaxChangesField(
    max_changes: Option<i64>,
    truncated: bool,
    on_commit: EventHandler<Option<i64>>,
) -> Element {
    let shell = use_shell();
    let mut draft = use_signal(|| max_changes.map(|value| value.to_string()).unwrap_or_default());
    let mut generation = use_signal(|| 0u64);
    let limit_title = shell.t_args(
        "dag",
        "versions.limitReached.title",
        &TranslateArgs::new().var("limit", max_changes.unwrap_or(DEFAULT_MAX_CHANGES)),
    );
    let description = shell.t(
        "dag",
        if max_changes.is_none() {
            "versions.limitReached.descriptionDefault"
        } else {
            "versions.limitReached.description"
        },
    );
    let draft_number = draft().parse::<i64>().ok();
    let invalid = !draft().is_empty()
        && !draft_number.is_some_and(|value| (1..=MAX_CHANGES_LIMIT).contains(&value));

    rsx! {
        div { class: "dag-versions__max-changes",
            div { class: "dag-versions__max-changes-row",
                p { class: "dag-versions__max-changes-label", {shell.t("dag", "versions.maxChanges")} }
                if truncated {
                    span {
                        class: "dag-versions__truncated",
                        role: "img",
                        aria_label: limit_title.clone(),
                        title: format!("{limit_title}\n{description}"),
                        "data-testid": "max-changes-truncated",
                        {warning_icon()}
                    }
                }
            }
            div { class: "dag-versions__number",
                input {
                    r#type: "text",
                    inputmode: "decimal",
                    role: "spinbutton",
                    class: if invalid { "dag-versions__number-input dag-versions__number-input--invalid" } else { "dag-versions__number-input" },
                    autocomplete: "off",
                    aria_roledescription: "numberfield",
                    aria_valuemin: "1",
                    aria_valuemax: "{MAX_CHANGES_LIMIT}",
                    aria_label: shell.t("dag", "versions.maxChanges"),
                    placeholder: shell.t("dag", "versions.maxChangesDefault"),
                    value: draft(),
                    oninput: move |event: FormEvent| {
                        let value = event.value();
                        draft.set(value.clone());
                        let next_generation = *generation.peek() + 1;
                        generation.set(next_generation);
                        spawn(async move {
                            debounce().await;
                            if *generation.peek() != next_generation {
                                return;
                            }
                            on_commit.call(
                                positive_int(Some(value.as_str()))
                                    .map(|value| value.min(MAX_CHANGES_LIMIT)),
                            );
                        });
                    },
                }
                span { class: "dag-versions__steppers",
                    button {
                        r#type: "button",
                        tabindex: "-1",
                        class: "dag-versions__stepper dag-versions__stepper--up",
                        aria_label: "increment value",
                        onclick: move |_| {
                            let next = draft().parse::<i64>().unwrap_or(0) + 1;
                            commit_draft(&mut draft, &mut generation, &on_commit, next);
                        },
                        {step_icon(true)}
                    }
                    button {
                        r#type: "button",
                        tabindex: "-1",
                        class: "dag-versions__stepper dag-versions__stepper--down",
                        aria_label: "decrease value",
                        disabled: draft().parse::<i64>().map(|value| value <= 1).unwrap_or(true),
                        onclick: move |_| {
                            let next = (draft().parse::<i64>().unwrap_or(2) - 1).max(1);
                            commit_draft(&mut draft, &mut generation, &on_commit, next);
                        },
                        {step_icon(false)}
                    }
                }
            }
        }
    }
}

/// Writes a stepper value and commits it immediately.
fn commit_draft(
    draft: &mut Signal<String>,
    generation: &mut Signal<u64>,
    on_commit: &EventHandler<Option<i64>>,
    value: i64,
) {
    let value = value.min(MAX_CHANGES_LIMIT);
    draft.set(value.to_string());
    *generation.write() += 1;
    on_commit.call(Some(value));
}

fn step_icon(up: bool) -> Element {
    // Chakra's NumberInput steppers: the 12 px chevrons are stroked, not filled.
    let path = if up { "m18 15-6-6-6 6" } else { "m6 9 6 6 6-6" };
    rsx! {
        svg {
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            path { d: path }
        }
    }
}

/// `VersionDiff`: the change table, or the alert that the comparison is unavailable.
#[component]
fn VersionDiffView(diff: DagVersionDiff) -> Element {
    let shell = use_shell();
    if diff.mode == "unavailable" {
        return rsx! {
            DiffUnavailableAlert { reason: diff.unavailable_reason.clone() }
        };
    }
    let values_shown = diff.values_status == "available";
    let mut columns = vec![
        DataTableColumn::text("path", shell.t("dag", "versions.columns.path")).not_sortable(),
        DataTableColumn::text("operation", shell.t("dag", "versions.columns.operation"))
            .not_sortable(),
        DataTableColumn::text("category", shell.t("dag", "versions.columns.category"))
            .not_sortable(),
        DataTableColumn::text("impact", shell.t("dag", "versions.columns.impact")).not_sortable(),
    ];
    if values_shown {
        columns.push(
            DataTableColumn::text("before_value", shell.t("dag", "versions.columns.before"))
                .not_sortable(),
        );
        columns.push(
            DataTableColumn::text("after_value", shell.t("dag", "versions.columns.after"))
                .not_sortable(),
        );
    }
    let rows = diff
        .changes
        .iter()
        .enumerate()
        .map(|(index, change)| {
            let mut cells = vec![
                rsx! { PathText { change: change.clone(), truncated: diff.truncated } },
                rsx! { {operation_label(&shell, &change.operation)} },
                rsx! { {category_label(&shell, &change.category)} },
                rsx! {
                    Badge {
                        palette: impact_palette(&change.impact),
                        {impact_label(&shell, &change.impact)}
                    }
                },
            ];
            if values_shown {
                cells.push(rsx! { DiffValue { value: change.value("before_value").cloned() } });
                cells.push(rsx! { DiffValue { value: change.value("after_value").cloned() } });
            }
            DataTableRow::new(format!("{index}-{}", change.path), cells)
        })
        .collect::<Vec<_>>();
    let summary = if diff.truncated {
        shell.t_args(
            "dag",
            "versions.summaryAtLeast",
            &TranslateArgs::new().count(diff.total_changes as f64),
        )
    } else {
        shell.t_args(
            "dag",
            "versions.summary",
            &TranslateArgs::new().count(diff.total_changes as f64),
        )
    };
    let schema_changed = diff.serializer_versions.base != diff.serializer_versions.target;
    let base_schema = diff
        .serializer_versions
        .base
        .map(|value| value.to_string())
        .unwrap_or_else(|| "?".to_string());
    let target_schema = diff
        .serializer_versions
        .target
        .map(|value| value.to_string())
        .unwrap_or_else(|| "?".to_string());
    let schema = schema_changed.then(|| {
        shell.t_args(
            "dag",
            "versions.schemaChange",
            &TranslateArgs::new()
                .var("baseSchema", base_schema.as_str())
                .var("targetSchema", target_schema.as_str()),
        )
    });
    let heading = shell.t_args(
        "dag",
        "versions.heading",
        &TranslateArgs::new()
            .var("base", diff.base_version_number)
            .var("target", diff.target_version_number),
    );
    let heading_extra = rsx! {
        div { class: "dag-versions__heading",
            h2 { class: "dag-versions__title", "{heading}" }
            p { class: "dag-versions__summary",
                "{summary}"
                if let Some(schema) = schema {
                    " · {schema}"
                }
            }
        }
    };
    let values_hidden = (!values_shown).then(|| {
        let label = shell.t("dag", "versions.valuesHidden");
        let tooltip = shell.t("dag", "versions.codeAccess");
        rsx! {
            span { title: tooltip,
                Badge { palette: Palette::None, "{label}" }
            }
        }
    });
    let total = diff.changes.len();

    rsx! {
        DataTable {
            columns,
            rows,
            model_name: shell.t_args(
                "dag",
                "versions.record",
                &TranslateArgs::new().count(total as f64),
            ),
            display_mode: TableDisplay::Table,
            hide_row_count_heading: true,
            heading_extra,
            presentation_actions: values_hidden,
            total: Some(total),
            no_rows_message: rsx! { "{shell.t(\"dag\", \"versions.noChanges\")}" },
            labels: table_labels(&shell),
        }
    }
}

/// `DiffUnavailableAlert`: the info alert with the machine reason as code.
#[component]
fn DiffUnavailableAlert(reason: Option<String>) -> Element {
    let shell = use_shell();
    rsx! {
        div { class: "dag-versions__unavailable", role: "alert",
            div { class: "dag-versions__unavailable-title", {shell.t("dag", "versions.unavailable.title")} }
            div { class: "dag-versions__unavailable-body",
                {shell.t("dag", "versions.unavailable.description")}
                " "
                if let Some(reason) = reason {
                    code { class: "dag-versions__unavailable-reason", "{reason}" }
                } else {
                    {shell.t("dag", "versions.unavailable.withoutReason")}
                }
            }
        }
    }
}

/// `PathText`: the path broken at its separators, plus the occurrence count when merged.
#[component]
fn PathText(change: DagVersionDiffChange, truncated: bool) -> Element {
    let shell = use_shell();
    let segments = change
        .path
        .split('/')
        .enumerate()
        .map(|(index, segment)| {
            let separator = (index > 0).then(|| rsx! { "/" });
            rsx! {
                {separator}
                wbr {}
                "{segment}"
            }
        })
        .collect::<Vec<_>>();
    let occurrences = change.occurrence_count;
    let count_label = shell.t_args(
        "dag",
        if truncated {
            "versions.pathOccurrencesAtLeast"
        } else {
            "versions.pathOccurrences"
        },
        &TranslateArgs::new().count(occurrences as f64),
    );
    rsx! {
        div { class: "dag-versions__path",
            span { class: "dag-versions__mono", {segments.into_iter()} }
            if occurrences > 1 {
                span { class: "dag-versions__occurrences", title: count_label,
                    Badge {
                        palette: Palette::Purple,
                        size: airflow_ui_kit::BadgeSize::Sm,
                        variant: airflow_ui_kit::BadgeVariant::Outline,
                        if truncated { "×{occurrences}+" } else { "×{occurrences}" }
                    }
                }
            }
        }
    }
}

/// `DiffValue`: an absent side is blank; a stored null and an empty string are values.
#[component]
fn DiffValue(#[props(default)] value: Option<serde_json::Value>) -> Element {
    let Some(value) = value else {
        return rsx! {};
    };
    let entries = value.as_object().map(serde_json::Map::len).unwrap_or_default();
    if (value.is_object() || value.is_array()) && entries > 0 {
        let pretty = serde_json::to_string_pretty(&value).unwrap_or_default();
        return rsx! {
            details { class: "dag-versions__json",
                summary { "JSON" }
                pre { "{pretty}" }
            }
        };
    }
    let text = match &value {
        serde_json::Value::String(text) if text.is_empty() => "\"\"".to_string(),
        serde_json::Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    let truncated = text.chars().count() > MAX_VALUE_LENGTH;
    let text = if truncated {
        format!("{}…", text.chars().take(MAX_VALUE_LENGTH).collect::<String>())
    } else {
        text
    };
    rsx! {
        span { class: "dag-versions__mono dag-versions__value", "{text}" }
    }
}

/// `MAX_VALUE_LENGTH` in `DiffValue.tsx`.
const MAX_VALUE_LENGTH: usize = 120;

fn operation_label(shell: &crate::shell::ShellContext, operation: &str) -> String {
    translated_or(shell, "versions.operations", operation)
}

fn category_label(shell: &crate::shell::ShellContext, category: &str) -> String {
    translated_or(shell, "versions.categories", category)
}

fn impact_label(shell: &crate::shell::ShellContext, impact: &str) -> String {
    translated_or(shell, "versions.impacts", impact)
}

/// `translate(key, { defaultValue: value })`: a value the bundle does not name stays raw.
fn translated_or(shell: &crate::shell::ShellContext, prefix: &str, value: &str) -> String {
    let key = format!("{prefix}.{value}");
    let text = shell.t("dag", &key);
    if text == key { value.to_string() } else { text }
}

/// `IMPACT_COLORS`: authorization orange, execution red, metadata blue, the rest gray.
fn impact_palette(impact: &str) -> Palette {
    match impact {
        "authorization" => Palette::Orange,
        "execution" => Palette::Red,
        "metadata" => Palette::Blue,
        _ => Palette::None,
    }
}

async fn debounce() {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        gloo_timers::future::TimeoutFuture::new(400).await;
    }
}

/// `setSearchParams(next, { replace: true })`.
fn replace_url(path: &str, params: &QueryParams) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let query = params.to_query_string();
        let url = if query.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{query}")
        };
        if let Some(window) = web_sys::window()
            && let Ok(history) = window.history()
        {
            let _ = history.replace_state_with_url(
                &wasm_bindgen::JsValue::NULL,
                "",
                Some(&airflow_ui_api::with_base(&url)),
            );
        }
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    {
        let _ = (path, params);
    }
}

fn warning_icon() -> Element {
    rsx! {
        svg { class: "airflow-icon", width: "16", height: "16", view_box: "0 0 24 24",
            fill: "none", stroke: "currentColor", stroke_width: "2", stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "M10.29 3.86 1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z" }
            path { d: "M12 9v4M12 17h.01" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_state_round_trips_through_the_url() {
        let params = QueryParams::parse(
            "base_version_number=2&target_version_number=1&max_changes=8000",
        );
        let state = VersionsState::read(&params);
        assert_eq!(state.base, Some(2));
        assert_eq!(state.target, Some(1));
        // Clamped, not passed through: a hand-edited link cannot make the endpoint reject it.
        assert_eq!(state.max_changes, Some(MAX_CHANGES_LIMIT));
        let mut written = QueryParams::new();
        state.write(&mut written);
        assert_eq!(
            written.to_query_string(),
            "base_version_number=2&target_version_number=1&max_changes=5000"
        );
    }

    #[test]
    fn the_diff_query_waits_for_both_versions() {
        assert_eq!(VersionsState::default().query(), None);
        assert_eq!(
            VersionsState {
                base: Some(1),
                target: None,
                max_changes: None,
            }
            .query(),
            None
        );
        assert_eq!(
            VersionsState {
                base: Some(1),
                target: Some(1),
                max_changes: None,
            }
            .query()
            .as_deref(),
            Some("base_version_number=1&target_version_number=1")
        );
    }

    #[test]
    fn impact_palettes_follow_the_reference_colors() {
        assert_eq!(impact_palette("authorization"), Palette::Orange);
        assert_eq!(impact_palette("execution"), Palette::Red);
        assert_eq!(impact_palette("metadata"), Palette::Blue);
        assert_eq!(impact_palette("unknown"), Palette::None);
    }
}
