//! RT-10: the Dag Code tab.
//!
//! Ports `pages/Dag/Code/Code.tsx`, `FileLocation.tsx` and `CodeDiffViewer.tsx` (Apache Airflow
//! 3.4.0): the parsed-at / parse-duration / bundle-version header, the version selector, the wrap,
//! diff, fullscreen and copy controls, the file-location bar and the source viewer, plus the
//! compare-with-another-version mode.
//!
//! Monaco is replaced by the FND-14 viewer (`airflow_ui_widgets::code`), the accepted replacement
//! for the read-only editor (ADR-111): highlighting, line numbers, wrap and copy are kept; folding
//! and the Monaco find widget are not. The page keeps the wrap/copy/fullscreen controls in its own
//! header like `Code.tsx`, so the viewer renders without its toolbar.
//!
//! Named stand-ins:
//! - The `w`/`f` keyboard shortcuts are not bound; the buttons remain.
//! - The compare dropdown is a plain menu instead of a Chakra popover.
//! - Fullscreen is a fixed overlay instead of a Chakra modal, with the same header and viewer.
//!
//! `Bundle Version` keeps the reference's own bug: `Code.tsx` reads
//! `translate("dagDetails.bundleVersion")` from the `dag` namespace, where the key does not exist,
//! so the heading shows the raw key. The port renders the same text.

use dioxus::prelude::*;

use airflow_ui_api::QueryKey;
use airflow_ui_api::dto::runs::DagVersionResponse;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{ErrorAlert, Time, render_duration};
use airflow_ui_widgets::code::{CODE_CSS, CodeDiffView, CodeView};

use crate::data::config::use_config;
use crate::data::detail::DagDetails;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::{
    self, DagSourceRow, DagVersionCollection, dag_source_key, dag_versions_key,
};
use crate::shell::use_shell;

use super::query::{current_query, push_url};

/// `useSelectedVersion` on the Code page: the URL's `version_number`, else the Dag's latest version.
pub(crate) fn selected_version(dag: Option<&DagDetails>) -> Option<i32> {
    let url = current_query()
        .get(QueryKey::VersionNumber)
        .and_then(|value| value.parse::<i32>().ok());
    url.or_else(|| latest_version_number(dag))
}

/// `dagData.latest_dag_version.version_number` from the Dag details payload.
pub(crate) fn latest_version_number(dag: Option<&DagDetails>) -> Option<i32> {
    dag?.extra
        .get("latest_dag_version")?
        .get("version_number")?
        .as_i64()
        .map(|value| value as i32)
}

/// The Dag Code tab.
#[component]
pub(crate) fn CodeTab(
    dag_id: String,
    dag: Option<DagDetails>,
    /// The URL the version selector writes; detail shells keep their own tab path.
    #[props(default)] path: Option<String>,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let config = use_config()?;
    let default_wrap = config
        .data
        .as_ref()
        .map(|config| config.default_wrap)
        .unwrap_or(false);

    let initial = use_hook(|| selected_version(dag.as_ref()));
    let mut selected = use_signal(|| initial);
    let mut compare = use_signal(|| None::<i32>);
    let mut compare_open = use_signal(|| false);
    let mut fullscreen = use_signal(|| false);
    let mut wrap = use_signal(|| default_wrap);

    let version_number = selected();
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
    let selected_version_row = versions
        .iter()
        .find(|version| Some(version.version_number) == version_number)
        .cloned();
    let has_multiple_versions = versions.len() >= 2;

    let source_query = use_query(
        dag_source_key(&dag_id, version_number),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    server_fns::dag_source(dag_id, version_number)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let source: Option<DagSourceRow> = source_query.data.clone().flatten();
    let language = source
        .as_ref()
        .and_then(|source| source.language.clone())
        .unwrap_or_else(|| "python".to_string());
    let code = source
        .as_ref()
        .and_then(|source| source.content.clone())
        .unwrap_or_else(|| shell.t("dag", "code.noCode"));

    let compare_version = compare();
    let compare_query = use_query(
        dag_source_key(&dag_id, compare_version),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    server_fns::dag_source(dag_id, compare_version)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: compare_version.is_some(),
            ..QueryOptions::default()
        },
    )?;
    let compare_code = compare_query
        .data
        .clone()
        .flatten()
        .and_then(|source| source.content)
        .unwrap_or_else(|| shell.t("dag", "code.noCode"));

    let error = source_query
        .error
        .as_ref()
        .filter(|error| error.status != Some(404))
        .or(versions_query.error.as_ref())
        .or(compare_query
            .error
            .as_ref()
            .filter(|error| error.status != Some(404)))
        .map(|error| airflow_ui_kit::ApiError {
            status: error.status.unwrap_or(0),
            message: error.message.clone(),
            detail: None,
        });
    let loading = source_query.is_loading() || versions_query.is_loading();
    let last_parsed_time = extra_string(dag.as_ref(), "last_parsed_time");
    let parse_duration = dag
        .as_ref()
        .and_then(|dag| dag.extra.get("last_parse_duration"))
        .and_then(serde_json::Value::as_f64)
        .and_then(|seconds| render_duration(Some(seconds), &shell.language()));
    let fileloc = extra_string(dag.as_ref(), "fileloc");
    let relative_fileloc = extra_string(dag.as_ref(), "relative_fileloc");
    let bundle_version = selected_version_row
        .as_ref()
        .and_then(|version| version.bundle_version.clone());
    let bundle_url = selected_version_row
        .as_ref()
        .and_then(|version| version.bundle_url.clone());
    let wrap_label = shell.t(
        "common",
        if wrap() { "wrap.unwrap" } else { "wrap.wrap" },
    );
    let wrap_tooltip = shell.t_args(
        "common",
        "wrap.tooltip",
        &TranslateArgs::new().var("hotkey", "w"),
    );
    let diff_label = shell.t("common", "diff");
    let diff_exit_label = shell.t("common", "diffExit");
    let fullscreen_label = shell.t_args(
        "common",
        "fullscreen.tooltip",
        &TranslateArgs::new().var("hotkey", "f"),
    );
    let copy_label = shell.t("components", "clipboard.copy");
    let compare_label = shell.t("common", "diffCompareWith");
    let compare_placeholder = shell.t("common", "diffSelectVersionToCompare");
    let close_label = shell.t("common", "close");
    let code_path = path.unwrap_or_else(|| code_url(&dag_id));
    let select_path = code_path.clone();

    let header = rsx! {
        div { class: "dag-code__header",
            div { class: "dag-code__meta",
                if let Some(last_parsed_time) = last_parsed_time.clone() {
                    h4 { class: "dag-code__heading",
                        {shell.t("dag", "code.parsedAt")}
                        " "
                        Time { datetime: Some(last_parsed_time), timezone: timezone.clone() }
                    }
                }
                if let Some(parse_duration) = parse_duration.clone() {
                    h4 { class: "dag-code__heading",
                        {shell.t("dag", "code.parseDuration")}
                        " {parse_duration}"
                    }
                }
                if let Some(bundle_version) = bundle_version.clone() {
                    h4 { class: "dag-code__heading",
                        // `Code.tsx` reads this key from the `dag` namespace, where it is missing.
                        {shell.t("dag", "dagDetails.bundleVersion")}
                        ": "
                        if let Some(bundle_url) = bundle_url.clone() {
                            a {
                                class: "dag-code__bundle-link",
                                aria_label: shell.t("dag", "code.bundleUrl"),
                                href: bundle_url,
                                rel: "noopener noreferrer",
                                target: "_blank",
                                "{bundle_version}"
                            }
                        } else {
                            "{bundle_version}"
                        }
                    }
                }
            }
            div { class: "dag-code__controls",
                div { class: "dag-code__actions",
                    VersionSelect {
                        versions: versions.clone(),
                        selected: version_number,
                        label: None,
                        placeholder: shell.t("components", "versionSelect.allVersions"),
                        width: "250px",
                        variant: SelectVariant::Dag,
                        test_id: Some("dag-run-select".to_string()),
                        on_select: move |version: i32| {
                            selected.set(Some(version));
                            write_version(&select_path, Some(version));
                        },
                    }
                    div { class: "dag-code__buttons",
                        IconButton {
                            label: wrap_tooltip.clone(),
                            aria_label: wrap_label.clone(),
                            active: wrap(),
                            onclick: move |_| wrap.toggle(),
                            {wrap_icon()}
                        }
                        if has_multiple_versions {
                            IconButton {
                                label: diff_label.clone(),
                                aria_label: diff_label.clone(),
                                active: compare_open() || compare().is_some(),
                                onclick: move |_| compare_open.toggle(),
                                {diff_icon()}
                            }
                        }
                        if !fullscreen() {
                            IconButton {
                                label: fullscreen_label.clone(),
                                aria_label: fullscreen_label.clone(),
                                onclick: move |_| fullscreen.set(true),
                                {fullscreen_icon()}
                            }
                        }
                        CopyButton {
                            value: code.clone(),
                            label: copy_label.clone(),
                            large: true,
                        }
                        if compare().is_some() {
                            button {
                                r#type: "button",
                                class: "dag-code__button dag-code__button--solid",
                                aria_label: diff_exit_label.clone(),
                                onclick: move |_| {
                                    compare.set(None);
                                    compare_open.set(false);
                                },
                                "{diff_exit_label}"
                            }
                        }
                    }
                }
                if compare_open() {
                    div { class: "dag-code__compare",
                        VersionSelect {
                            versions: versions.clone(),
                            selected: compare(),
                            label: Some(compare_label.clone()),
                            placeholder: compare_placeholder.clone(),
                            width: "240px",
                            variant: SelectVariant::Compare,
                            test_id: None,
                            on_select: move |version: i32| {
                                compare.set(Some(version));
                                compare_open.set(false);
                            },
                        }
                    }
                }
            }
        }
    };

    rsx! {
        style { dangerous_inner_html: "{CODE_CSS}\n{CODE_CSS_DAG}" }
        div {
            class: if fullscreen() { "dag-code dag-code--fullscreen" } else { "dag-code" },
            if fullscreen() {
                div { class: "dag-code__fullscreen-bar", role: "dialog", aria_modal: "true",
                    h2 { class: "dag-code__fullscreen-title", "{dag_id}" }
                    button {
                        r#type: "button",
                        class: "dag-code__button",
                        aria_label: close_label.clone(),
                        onclick: move |_| fullscreen.set(false),
                        {close_label.clone()}
                    }
                }
            }
            {header}
            ErrorAlert { error: error.clone() }
            ProgressBar { visible: loading }
            CodeBody {
                fileloc: fileloc.clone(),
                relative_fileloc: relative_fileloc.clone(),
                code: code.clone(),
                compare_code: compare().map(|_| compare_code.clone()),
                language: language.clone(),
                wrap: wrap(),
                version_number,
                compare_version,
            }
        }
    }
}

/// `const orderBy: ["-version_number"]` of `DagVersionSelect` and `VersionCompareSelect`.
const VERSIONS_QUERY: &str = "order_by=-version_number";

fn extra_string(dag: Option<&DagDetails>, key: &str) -> Option<String> {
    dag?.extra
        .get(key)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// The file-location bar plus the viewer.
#[component]
fn CodeBody(
    fileloc: Option<String>,
    relative_fileloc: Option<String>,
    code: String,
    compare_code: Option<String>,
    language: String,
    wrap: bool,
    version_number: Option<i32>,
    compare_version: Option<i32>,
) -> Element {
    rsx! {
        div { class: "dag-code__body", dir: "ltr",
            if fileloc.is_some() || relative_fileloc.is_some() {
                FileLocation { fileloc: fileloc.clone(), relative_fileloc: relative_fileloc.clone() }
            }
            div { class: "dag-code__viewer",
                if let Some(compare_code) = compare_code.clone() {
                    CodeDiffView {
                        key: "diff-{version_number:?}-{compare_version:?}",
                        original: compare_code,
                        modified: code.clone(),
                        language: language.clone(),
                    }
                } else {
                    CodeView {
                        key: "code-{version_number:?}-{wrap}",
                        code: code.clone(),
                        language: language.clone(),
                        wrap,
                        show_toolbar: false,
                    }
                }
            }
        }
    }
}

/// Which Chakra select the instance reproduces: `DagVersionSelect` or `VersionCompareSelect`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SelectVariant {
    /// `DagVersionSelect`: a fixed 175 px value row, no label in the code header.
    Dag,
    /// `VersionCompareSelect`: a labelled select whose value row is `gap=2`.
    Compare,
}

/// `DagVersionSelect` / `VersionCompareSelect`, with the Ark/Chakra select geometry.
///
/// The closed content is rendered (hidden) because Chakra keeps the positioner in the DOM: the
/// `Time` of each option is part of the page's `time-display` elements either way.
#[component]
pub(crate) fn VersionSelect(
    versions: Vec<DagVersionResponse>,
    #[props(default)] selected: Option<i32>,
    #[props(default)] label: Option<String>,
    #[props(default)] placeholder: String,
    #[props(default = "240px".to_string())] width: String,
    variant: SelectVariant,
    #[props(default)] test_id: Option<String>,
    on_select: EventHandler<i32>,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let mut open = use_signal(|| false);
    let current = versions
        .iter()
        .find(|version| Some(version.version_number) == selected)
        .cloned();
    let disabled = versions.is_empty();
    let trigger_label = current
        .as_ref()
        .map(|version| version_code(&shell, version.version_number));
    let root_class = match variant {
        SelectVariant::Dag => "dag-select dag-select--dag",
        SelectVariant::Compare => "dag-select dag-select--compare",
    };
    rsx! {
        div { class: root_class, style: format!("width:{width}"), "data-testid": test_id.clone(),
            if let Some(label) = label.clone() {
                label { class: "dag-select__label", "{label}" }
            }
            div { class: "dag-select__control",
                button {
                    r#type: "button",
                    class: "dag-select__trigger",
                    role: "combobox",
                    aria_haspopup: "listbox",
                    aria_expanded: open(),
                    disabled,
                    onclick: move |_| open.toggle(),
                    span { class: "dag-select__value",
                        if let Some(version) = current.clone() {
                            div { class: "dag-select__value-inner",
                                p { class: "dag-select__code", "{trigger_label.clone().unwrap_or_default()}" }
                                Time { datetime: version.created_at.clone(), timezone: timezone.clone() }
                            }
                        } else {
                            span { class: "dag-select__placeholder", "{placeholder}" }
                        }
                    }
                }
                span { class: "dag-select__indicator", aria_hidden: "true",
                    {chevron_icon()}
                }
                div {
                    class: if open() { "dag-select__positioner" } else { "dag-select__positioner dag-select__positioner--closed" },
                    div { class: "dag-select__content", role: "listbox",
                        for version in versions.clone() {
                            {
                                let number = version.version_number;
                                rsx! {
                                    button {
                                        key: "{number}",
                                        r#type: "button",
                                        role: "option",
                                        class: "dag-select__option",
                                        aria_selected: selected == Some(number),
                                        onclick: move |_| {
                                            open.set(false);
                                            on_select.call(number);
                                        },
                                        p { class: "dag-select__code", "{version_code(&shell, number)}" }
                                        Time { datetime: version.created_at.clone(), timezone: timezone.clone() }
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

/// `versionSelect.versionCode` (`v{{versionCode}}`).
pub(crate) fn version_code(shell: &crate::shell::ShellContext, number: i32) -> String {
    shell.t_args(
        "components",
        "versionSelect.versionCode",
        &TranslateArgs::new().var("versionCode", number),
    )
}

/// `FileLocation.tsx`: the file name in a `Code` chip, its full path in the tooltip and a copy
/// control.
#[component]
fn FileLocation(fileloc: Option<String>, relative_fileloc: Option<String>) -> Element {
    let shell = use_shell();
    let full_path = fileloc
        .clone()
        .or_else(|| relative_fileloc.clone())
        .unwrap_or_default();
    let display = relative_fileloc
        .clone()
        .filter(|value| !value.is_empty())
        .or_else(|| {
            fileloc
                .as_deref()
                .and_then(|value| value.rsplit('/').next())
                .map(str::to_string)
        })
        .unwrap_or_default();
    let label = shell.t("components", "clipboard.copy");
    rsx! {
        div { class: "dag-code__fileloc",
            div { class: "dag-code__fileloc-row",
                code { class: "dag-code__filename", title: "{full_path}", "{display}" }
                CopyButton { value: full_path.clone(), label, large: false }
            }
        }
    }
}

/// `LazyClipboard`: copies after hydration; SSR renders the button without the browser call.
#[component]
fn CopyButton(value: String, label: String, large: bool) -> Element {
    let mut copied = use_signal(|| false);
    rsx! {
        button {
            r#type: "button",
            class: if large { "dag-code__icon-button dag-code__icon-button--md" } else { "dag-code__icon-button dag-code__icon-button--xs" },
            aria_label: label.clone(),
            title: label,
            onclick: move |_| {
                copy_to_clipboard(&value);
                copied.set(true);
            },
            if copied() { "✓" } else { {copy_icon()} }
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

/// `setSearchParams`: the version selector pushes `version_number`.
fn write_version(path: &str, version: Option<i32>) {
    let mut params = current_query();
    params.remove(QueryKey::VersionNumber);
    if let Some(version) = version {
        params.set(QueryKey::VersionNumber, version.to_string());
    }
    push_url(path, &params);
}

/// The code tab's own URL; a detail shell overrides it with its tab path.
fn code_url(dag_id: &str) -> String {
    format!("/dags/{dag_id}/code")
}

/// A Chakra `IconButton` (`sm` ghost, `solid` when active).
#[component]
fn IconButton(
    label: String,
    aria_label: String,
    #[props(default)] active: bool,
    onclick: EventHandler<MouseEvent>,
    children: Element,
) -> Element {
    rsx! {
        button {
            r#type: "button",
            class: if active { "dag-code__icon-button dag-code__icon-button--active" } else { "dag-code__icon-button" },
            title: label,
            aria_label,
            aria_pressed: active,
            onclick: move |event| onclick.call(event),
            {children}
        }
    }
}

/// The Chakra indeterminate `ProgressBar` (`size="xs"` is a 6 px track); hidden unless loading.
#[component]
fn ProgressBar(visible: bool) -> Element {
    rsx! {
        div {
            class: "dag-code__progress",
            role: "progressbar",
            style: if visible { "visibility:visible" } else { "visibility:hidden" },
            div { class: "dag-code__progress-track",
                div { class: "dag-code__progress-range" }
            }
        }
    }
}

fn chevron_icon() -> Element {
    // Chakra's select indicator: the 16 px chevron is stroked, not filled.
    rsx! {
        svg {
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            path { d: "m6 9 6 6 6-6" }
        }
    }
}

fn wrap_icon() -> Element {
    // `MdWrapText` of `react-icons/md` (Material `wrap_text`).
    rsx! {
        svg {
            stroke: "currentColor",
            fill: "currentColor",
            stroke_width: "0",
            view_box: "0 0 24 24",
            height: "1em",
            width: "1em",
            xmlns: "http://www.w3.org/2000/svg",
            path { fill: "none", d: "M0 0h24v24H0z" }
            path { d: "M4 19h6v-2H4zM20 5H4v2h16zm-3 6H4v2h13.25c1.1 0 2 .9 2 2s-.9 2-2 2H15v-2l-3 3 3 3v-2h2c2.21 0 4-1.79 4-4s-1.79-4-4-4" }
        }
    }
}

fn diff_icon() -> Element {
    // `MdOutlineDifference` of `react-icons/md`.
    rsx! {
        svg {
            stroke: "currentColor",
            fill: "currentColor",
            stroke_width: "0",
            view_box: "0 0 24 24",
            height: "1em",
            width: "1em",
            xmlns: "http://www.w3.org/2000/svg",
            path { fill: "none", d: "M0 0h24v24H0z" }
            path { d: "M18 4H6a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V6a2 2 0 0 0-2-2zm0 14H6V6h12v12zM8 9h8v2H8zm0 4h8v2H8z" }
        }
    }
}

fn fullscreen_icon() -> Element {
    // `MdOutlineOpenInFull` of `react-icons/md`.
    rsx! {
        svg {
            stroke: "currentColor",
            fill: "currentColor",
            stroke_width: "0",
            view_box: "0 0 24 24",
            height: "1em",
            width: "1em",
            xmlns: "http://www.w3.org/2000/svg",
            path { fill: "none", d: "M0 0h24v24H0z" }
            path { d: "M21 11V3h-8l3.29 3.29-10 10L3 13v8h8l-3.29-3.29 10-10z" }
        }
    }
}

fn copy_icon() -> Element {
    // `LuClipboard` of `react-icons/lu`, the icon of `ClipboardIconButton` / `LazyClipboard`.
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
            rect { width: "8", height: "4", x: "8", y: "2", rx: "1", ry: "1" }
            path { d: "M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2" }
        }
    }
}

pub(super) const CODE_CSS_DAG: &str = include_str!("code.css");

#[cfg(test)]
mod tests {
    use super::*;

    fn dag() -> DagDetails {
        DagDetails {
            dag_id: "d".into(),
            dag_display_name: "d".into(),
            is_paused: false,
            scheduling_state: "active".into(),
            is_stale: false,
            timetable_summary: None,
            timetable_partitioned: false,
            allowed_run_types: None,
            is_backfillable: false,
            start_date: None,
            end_date: None,
            params: serde_json::Value::Null,
            extra: serde_json::Map::new(),
        }
    }

    #[test]
    fn the_default_code_url_is_the_dag_tab() {
        assert_eq!(code_url("etl"), "/dags/etl/code");
    }

    #[test]
    fn the_latest_version_is_the_fallback_selection() {
        let mut dag = dag();
        assert_eq!(latest_version_number(Some(&dag)), None);
        dag.extra.insert(
            "latest_dag_version".to_string(),
            serde_json::json!({"version_number": 4}),
        );
        assert_eq!(latest_version_number(Some(&dag)), Some(4));
    }

    #[test]
    fn empty_extra_fields_are_absent() {
        let mut dag = dag();
        dag.extra
            .insert("relative_fileloc".to_string(), serde_json::json!(""));
        assert_eq!(extra_string(Some(&dag), "relative_fileloc"), None);
        dag.extra.insert(
            "relative_fileloc".to_string(),
            serde_json::json!("dags/a.py"),
        );
        assert_eq!(
            extra_string(Some(&dag), "relative_fileloc").as_deref(),
            Some("dags/a.py")
        );
    }
}
