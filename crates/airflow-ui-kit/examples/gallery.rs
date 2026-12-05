//! Static gallery: every foundation cell in light, dark and RTL layouts.
//!
//! Renders SSR HTML with the token sheet and component recipes inlined. This is
//! the fixture the visual-parity suite will screenshot once the app shell is
//! wired. Run:
//!
//! ```sh
//! cargo run -p airflow-ui-kit --example gallery
//! ```

use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::forms::{
    ConnectionField, ConnectionStandardFields, ConnectionStandardValues, FieldInput, FlexibleForm,
    FormModalPreview, FormState, ParamSpec, StandardFieldChange, StandardFieldSpec,
};
use airflow_ui_kit::{
    ActionBar, ActionBarCloseTrigger, ActionBarSelectionTrigger, ActionBarSeparator, ApiError,
    Badge, BadgeSize, BadgeVariant, Button, ButtonSize, ButtonVariant, DagRunState, DataTable,
    DataTableColumn, DataTableRow, DateRangeValue, DialogPreview, DialogSize, DurationCell,
    ErrorAlert, FilterBar, FilterConfig, FilterOption, FilterValue, FilterValues, Palette,
    PresetFilter, PresetFiltersMenu, RunStateLookback, RunStateValue, RunType, RunTypeIcon,
    SearchBar, StateBadge, TableDisplay, TaskState, Time, Toast, ToastKind, Toaster, TooltipSide,
    TruncatedText, stylesheet,
};
use dioxus::prelude::*;
use serde_json::json;
use std::fmt::Write as _;

fn main() {
    let output = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "target/ui-kit/gallery.html".to_string());
    let body = dioxus_ssr::render_element(rsx! { Gallery {} });
    let css = stylesheet(&Default::default());
    let mut html = String::with_capacity(css.len() + body.len() + 1_024);
    write!(
        html,
        "<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <title>Airflow UI kit gallery</title>\n<style>\n{css}\n{GALLERY_CSS}</style>\n\
         </head>\n<body>\n{body}\n</body>\n</html>\n"
    )
    .expect("writing to a String cannot fail");
    if let Some(parent) = std::path::Path::new(&output).parent() {
        std::fs::create_dir_all(parent)
            .unwrap_or_else(|error| panic!("cannot create {}: {error}", parent.display()));
    }
    std::fs::write(&output, html).unwrap_or_else(|error| panic!("cannot write {output}: {error}"));
    println!("wrote {output}");
}

fn state_label(state: TaskState) -> String {
    let mut label = state.as_str().replace('_', " ");
    if let Some(first) = label.get_mut(0..1) {
        first.make_ascii_uppercase();
    }
    label
}

fn run_label(run_type: RunType) -> &'static str {
    match run_type {
        RunType::Backfill => "Backfill",
        RunType::Scheduled => "Scheduled",
        RunType::Manual => "Manual",
        RunType::OperatorTriggered => "Operator triggered",
        RunType::AssetTriggered => "Asset triggered",
        RunType::AssetMaterialization => "Asset materialization",
    }
}

fn swatch_color(state: TaskState, role: &str) -> String {
    format!("background:var(--chakra-colors-{}-{role})", state.as_str())
}

#[component]
fn Gallery() -> Element {
    rsx! {
        header { class: "gallery-header",
            h1 { "Airflow 3.4.0 UI kit" }
            p {
                "Foundation cells rendered with the checked-in Chakra token sheet. "
                "Light, dark and RTL are the same markup; only the token scope changes."
            }
        }

        section { class: "airflow-gallery-panel light", id: "light",
            h2 { "Light" }

            h3 { "Task states" }
            div { class: "gallery-row",
                for state in TaskState::ALL {
                    StateBadge { state, "{state_label(state)}" }
                    StateBadge { state, size: BadgeSize::Xs, "{state_label(state)}" }
                    StateBadge { state }
                }
            }

            h3 { "DAG run states" }
            div { class: "gallery-row",
                for state in DagRunState::ALL {
                    StateBadge { state: Some(state.into()), "{state.as_str()}" }
                }
            }

            h3 { "State palette roles" }
            div { class: "gallery-swatches",
                for state in TaskState::ALL {
                    div { class: "gallery-swatch-group",
                        div { class: "gallery-swatch-label", "{state}" }
                        div { class: "gallery-swatch-row",
                            div { class: "gallery-swatch", style: swatch_color(state, "solid") }
                            div { class: "gallery-swatch", style: swatch_color(state, "subtle") }
                            div { class: "gallery-swatch", style: swatch_color(state, "emphasized") }
                            div { class: "gallery-swatch", style: swatch_color(state, "fg") }
                        }
                    }
                }
            }

            h3 { "Badges" }
            div { class: "gallery-row",
                Badge { "Default" }
                Badge { variant: BadgeVariant::Solid, "Solid" }
                Badge { variant: BadgeVariant::Outline, "Outline" }
                Badge { variant: BadgeVariant::Surface, "Surface" }
                Badge { variant: BadgeVariant::Plain, "Plain" }
                Badge { palette: Palette::Failed, variant: BadgeVariant::Solid, "Failed" }
                Badge { palette: Palette::Success, "Success" }
            }

            h3 { "Buttons" }
            div { class: "gallery-row",
                Button { "Default" }
                Button { variant: ButtonVariant::Subtle, "Subtle" }
                Button { variant: ButtonVariant::Outline, "Outline" }
                Button { variant: ButtonVariant::Ghost, "Ghost" }
                Button { variant: ButtonVariant::Plain, "Plain" }
                Button { palette: Palette::Danger, "Danger" }
                Button { size: ButtonSize::Xs, "Extra small" }
                Button { size: ButtonSize::Md, "Medium" }
                Button { size: ButtonSize::Lg, "Large" }
                Button { disabled: true, "Disabled" }
            }

            h3 { "DataTable — table mode" }
            div { class: "gallery-table-frame",
                DataTable {
                    columns: vec![
                        DataTableColumn::text("dag_id", "DAG"),
                        DataTableColumn::text("run_id", "Run"),
                        DataTableColumn::text("state", "State").not_sortable(),
                        DataTableColumn::text("owner", "Owner"),
                        DataTableColumn::text("logical_date", "Logical date"),
                        DataTableColumn::text("duration", "Duration").not_sortable(),
                    ],
                    rows: vec![
                        DataTableRow::new("run-1", vec![
                            rsx! { "daily_etl" },
                            rsx! { "manual__2026-12-04T15:01:47Z" },
                            rsx! { StateBadge { state: TaskState::Success, "Success" } },
                            rsx! { "alice" },
                            rsx! { Time { datetime: "2026-12-04T15:01:47Z".to_string() } },
                            rsx! { DurationCell { duration: 3_725.412 } },
                        ])
                        .with_sub_row(rsx! {
                            div { class: "gallery-sub-row",
                                span { "attempt 1" }
                                span { "executor: default" }
                                span { "queued 2s · running 1h 2m" }
                            }
                        }),
                        DataTableRow::new("run-2", vec![
                            rsx! { "hourly_assets" },
                            rsx! { "scheduled__2026-12-05T04:00:00Z" },
                            rsx! { StateBadge { state: TaskState::Running, "Running" } },
                            rsx! { "bob" },
                            rsx! { Time { datetime: "2026-12-05T04:00:00Z".to_string() } },
                            rsx! { DurationCell { duration: 412.0 } },
                        ]),
                        DataTableRow::new("run-3", vec![
                            rsx! { "weekly_report" },
                            rsx! { "backfill__2026-12-03T08:00:00Z" },
                            rsx! { StateBadge { state: TaskState::Failed, "Failed" } },
                            rsx! { "carol" },
                            rsx! { Time { datetime: "2026-12-03T08:00:00Z".to_string() } },
                            rsx! { DurationCell { duration: 92.004 } },
                        ]),
                    ],
                    model_name: "Dag run".to_string(),
                    model_name_for_count: Some(Callback::new(|count| {
                        if count == 1 { "Dag run".to_string() } else { "Dag runs".to_string() }
                    })),
                    model_name_no_count: Some("Dag runs".to_string()),
                    total: Some(25),
                    state: Some(TableState {
                        page_index: 0,
                        page_size: 10,
                        cursor: None,
                        sorting: vec![
                            Sort { id: "dag_id".to_string(), desc: true },
                            Sort { id: "owner".to_string(), desc: false },
                        ],
                    }),
                    selectable: true,
                    selected_rows: vec!["run-1".to_string()],
                    expandable: true,
                    initially_expanded: vec!["run-1".to_string()],
                    enable_multi_sort: true,
                    heading_extra: rsx! { Badge { variant: BadgeVariant::Solid, "4 running" } },
                    filter_actions: rsx! {
                        Button { variant: ButtonVariant::Outline, size: ButtonSize::Xs, "Filter runs" }
                    },
                    presentation_actions: rsx! {
                        Button { variant: ButtonVariant::Ghost, size: ButtonSize::Xs, "Alerts" }
                    },
                    primary_actions: rsx! {
                        Button { size: ButtonSize::Sm, "Trigger run" }
                    },
                    show_display_toggle: true,
                    on_display_toggle_change: move |_| {},
                }
            }

            h3 { "DataTable — card mode" }
            div { class: "gallery-table-frame",
                DataTable {
                    columns: vec![DataTableColumn::text("name", "Name")],
                    rows: vec![
                        DataTableRow::new("pool-1", vec![rsx! { "default" }]).with_card(rsx! {
                            div { class: "gallery-pool-card",
                                strong { "default" }
                                span { "4 / 16 slots used" }
                                div { class: "gallery-pool-bar",
                                    div { class: "gallery-pool-bar-fill", style: "width:25%" }
                                }
                            }
                        }),
                        DataTableRow::new("pool-2", vec![rsx! { "etl_heavy" }]).with_card(rsx! {
                            div { class: "gallery-pool-card",
                                strong { "etl_heavy" }
                                span { "11 / 12 slots used" }
                                div { class: "gallery-pool-bar",
                                    div { class: "gallery-pool-bar-fill gallery-pool-bar-fill--warning", style: "width:92%" }
                                }
                            }
                        }),
                        DataTableRow::new("pool-3", vec![rsx! { "maintenance" }]).with_card(rsx! {
                            div { class: "gallery-pool-card",
                                strong { "maintenance" }
                                span { "0 / 1 slots used" }
                                div { class: "gallery-pool-bar",
                                    div { class: "gallery-pool-bar-fill", style: "width:0%" }
                                }
                            }
                        }),
                    ],
                    model_name: "Pool".to_string(),
                    model_name_for_count: Some(Callback::new(|count| {
                        if count == 1 { "Pool".to_string() } else { "Pools".to_string() }
                    })),
                    model_name_no_count: Some("Pools".to_string()),
                    total: Some(3),
                    display_mode: TableDisplay::Card,
                    show_display_toggle: true,
                    on_display_toggle_change: move |_| {},
                }
            }

            h3 { "DataTable — loading" }
            div { class: "gallery-table-frame",
                DataTable {
                    columns: vec![
                        DataTableColumn::text("task_id", "Task"),
                        DataTableColumn::text("state", "State"),
                        DataTableColumn::text("try_number", "Try").skeleton_width(40),
                        DataTableColumn::text("duration", "Duration"),
                    ],
                    rows: vec![],
                    model_name: "Task instance".to_string(),
                    model_name_for_count: Some(Callback::new(|count| {
                        if count == 1 { "Task instance".to_string() } else { "Task instances".to_string() }
                    })),
                    model_name_no_count: Some("Task instances".to_string()),
                    total: Some(1_234),
                    is_loading: true,
                    skeleton_count: 4,
                }
            }

            h3 { "Time and durations" }
            table { class: "gallery-table",
                thead {
                    tr {
                        th { "Time (UTC)" }
                        th { "Time (Europe/Lisbon)" }
                        th { "Time (America/New_York)" }
                        th { "Duration" }
                        th { "Exact title" }
                    }
                }
                tbody {
                    tr {
                        td { Time { datetime: "2026-12-04T15:01:47Z".to_string() } }
                        td { Time { datetime: "2026-12-04T15:01:47Z".to_string(), timezone: "Europe/Lisbon".to_string() } }
                        td { Time { datetime: "2026-12-04T15:01:47Z".to_string(), timezone: "America/New_York".to_string() } }
                        td { DurationCell { duration: 3_725.412 } }
                        td { "1h 2m 5.412s" }
                    }
                    tr {
                        td { Time { datetime: "2026-12-04T15:01:47.500Z".to_string(), format: "%Y-%m-%d %H:%M:%S%.3f".to_string() } }
                        td { Time { datetime: "2026-12-04T15:01:47Z".to_string(), timezone: "Asia/Tokyo".to_string(), show_tooltip: false } }
                        td { Time { datetime: "2026-12-04T15:01:47Z".to_string(), timezone: "Asia/Kolkata".to_string() } }
                        td { DurationCell { duration: 0.083 } }
                        td { "83ms" }
                    }
                    tr {
                        td { Time { datetime: "2026-12-04".to_string() } }
                        td { Time { datetime: "not a date".to_string() } }
                        td { Time {} }
                        td { DurationCell { duration: 281_445.0 } }
                        td { "3d 6h 10m 45s" }
                    }
                }
            }

            h3 { "Run types" }
            div { class: "gallery-row",
                for run_type in RunType::ALL {
                    span { class: "gallery-run-type",
                        RunTypeIcon { run_type, size: 16 }
                        "{run_label(run_type)}"
                    }
                }
                span { class: "gallery-run-type", "Unknown (no icon)" RunTypeIcon {} }
            }

            h3 { "Truncated text" }
            div { class: "gallery-truncated",
                TruncatedText {
                    text: "This is a deliberately long value that wraps past two lines so the clamp is visible in the fixture: dag_id=example_very_long_dag_identifier_with_a_suffix and an even longer tail that must be hidden."
                }
            }

            h3 { "Error alert" }
            div { class: "gallery-stack",
                ErrorAlert {
                    error: ApiError {
                        status: 422,
                        message: "Unprocessable Entity".to_string(),
                        detail: Some("body.dag_id: field required".to_string()),
                    }
                }
            }

            h3 { "Tooltip recipe" }
            div { class: "gallery-row",
                span { class: "airflow-tooltip-root",
                    button { r#type: "button", class: "airflow-tooltip-trigger", "Hover target" }
                    div { class: "airflow-tooltip", role: "tooltip", "data-side": TooltipSide::Top.as_str(), "Delete dag" }
                }
            }

            h3 { "Dialog (static preview)" }
            div { class: "gallery-dialog-frame",
                DialogPreview {
                    open: true,
                    title: "Delete variable?".to_string(),
                    size: DialogSize::Xl,
                    footer: rsx! {
                        Button { "Confirm" }
                        Button { variant: ButtonVariant::Outline, "Cancel" }
                    },
                    "This action cannot be undone. The dialog uses the same chrome as the interactive component."
                }
            }

            h3 { "Confirmation chrome (inline)" }
            p { class: "gallery-note",
                "The interactive ConfirmationModal mounts through dioxus-primitives after hydration; "
                "the preview above shares its classes, so screenshot parity covers the recipe."
            }

            h3 { "Filters — every kind" }
            FiltersGallery {}
            p { class: "gallery-note",
                "Each pill is the collapsed state. Clicking (after hydration) opens its editor: "
                "text/number inputs, native select, checkbox multiselect with any/all toggle, "
                "the date-range calendar, and the Run state state+lookback pair."
            }

            h3 { "Search and preset filters" }
            div { class: "gallery-row",
                SearchBar {
                    default_value: "canary".to_string(),
                    placeholder: "Search Dags".to_string(),
                    hotkey: Some("⌘+K".to_string()),
                    advanced_search: Some(true),
                }
                SearchBar { placeholder: "Search Dags".to_string() }
                PresetFiltersMenu {
                    presets: vec![
                        PresetFilter::new("Failed runs", "dag_run_state=failed"),
                        PresetFilter::new("Team A", "tags=team-a&tags_match_mode=all"),
                    ],
                    default_preset: Some("Failed runs".to_string()),
                    current: QueryParams::parse("dag_id=canary"),
                }
            }
        }

        section { class: "airflow-gallery-panel dark", id: "dark",
            h2 { "Dark" }
            div { class: "gallery-row",
                for state in TaskState::ALL {
                    StateBadge { state, "{state_label(state)}" }
                }
            }
            div { class: "gallery-row",
                Button { "Default" }
                Button { variant: ButtonVariant::Outline, "Outline" }
                Button { palette: Palette::Danger, "Danger" }
                Badge { "Default" }
                Badge { variant: BadgeVariant::Solid, "Solid" }
            }
            div { class: "gallery-row",
                Time { datetime: "2026-12-04T15:01:47Z".to_string() }
                DurationCell { duration: 3_725.412 }
                span { class: "gallery-run-type", RunTypeIcon { run_type: RunType::Scheduled, size: 16 } "Scheduled" }
            }
            h3 { "DataTable" }
            DataTable {
                columns: vec![
                    DataTableColumn::text("dag_id", "DAG"),
                    DataTableColumn::text("owner", "Owner"),
                    DataTableColumn::text("state", "State").not_sortable(),
                ],
                rows: vec![
                    DataTableRow::new("dark-1", vec![
                        rsx! { "daily_etl" },
                        rsx! { "alice" },
                        rsx! { StateBadge { state: TaskState::Success, "Success" } },
                    ]),
                    DataTableRow::new("dark-2", vec![
                        rsx! { "hourly_assets" },
                        rsx! { "bob" },
                        rsx! { StateBadge { state: TaskState::Queued, "Queued" } },
                    ]),
                ],
                model_name: "Dag".to_string(),
                model_name_for_count: Some(Callback::new(|count| {
                    if count == 1 { "Dag".to_string() } else { "Dags".to_string() }
                })),
                model_name_no_count: Some("Dags".to_string()),
                total: Some(2),
            }
            ErrorAlert {
                error: ApiError {
                    status: 500,
                    message: "Internal Server Error".to_string(),
                    detail: None,
                }
            }
        }

        section { class: "airflow-gallery-panel light", id: "rtl",
            h2 { "RTL" }
            p { "Logical padding and inset properties flip with the document direction." }
            div { dir: "rtl", class: "gallery-stack",
                div { class: "gallery-row",
                    StateBadge { state: TaskState::Queued, "Queued" }
                    StateBadge { state: TaskState::Running, "Running" }
                    Button { "Default" }
                    Button { variant: ButtonVariant::Outline, "Outline" }
                    Badge { "شارة" }
                }
                div { class: "gallery-row",
                    Time { datetime: "2026-12-04T15:01:47Z".to_string() }
                    DurationCell { duration: 3_725.412 }
                }
                div { class: "gallery-actionbar-space",
                    ActionBar {
                        open: true,
                        ActionBarSelectionTrigger { "2 محدد" }
                        ActionBarSeparator {}
                        Button { "إجراء" }
                        ActionBarCloseTrigger {}
                    }
                }
                DataTable {
                    columns: vec![
                        DataTableColumn::text("dag_id", "DAG"),
                        DataTableColumn::text("state", "الحالة").not_sortable(),
                    ],
                    rows: vec![
                        DataTableRow::new("rtl-1", vec![
                            rsx! { "daily_etl" },
                            rsx! { StateBadge { state: TaskState::Success, "Success" } },
                        ]),
                        DataTableRow::new("rtl-2", vec![
                            rsx! { "hourly_assets" },
                            rsx! { StateBadge { state: TaskState::Queued, "Queued" } },
                        ]),
                    ],
                    model_name: "Dag".to_string(),
                    model_name_no_count: Some("Dags".to_string()),
                    total: Some(2),
                }
            }
        }

        section { class: "airflow-gallery-panel light", id: "forms",
            h2 { "Flexible forms" }
            p { class: "gallery-note",
                "Schema-driven fields, validation messages and section grouping. The JSON editors are "
                "textareas by ADR-111; the modal is the static DialogPreview surface."
            }
            FormsGallery {}

            h3 { "Connection standard fields (hook_meta overrides)" }
            ConnectionStandardFields {
                fields: sample_standard_fields(),
                values: ConnectionStandardValues {
                    description: "Warehouse loader".to_string(),
                    host: "db.internal".to_string(),
                    login: "airflow".to_string(),
                    port: "5432".to_string(),
                    ..Default::default()
                },
                labels: Default::default(),
                on_change: move |_change: StandardFieldChange| {},
            }

            h3 { "Form modal (static preview)" }
            div { class: "gallery-dialog-frame",
                FormModalPreview {
                    open: true,
                    title: "Edit connection".to_string(),
                    dirty: true,
                    children: rsx! {
                        p { "The save button is enabled only while the form is dirty and valid." }
                    },
                }
            }
        }

        section { class: "airflow-gallery-panel light", id: "overlays",
            h2 { "Selection and notifications" }
            h3 { "Action bar" }
            div { class: "gallery-actionbar-space",
                ActionBar {
                    open: true,
                    ActionBarSelectionTrigger { "3 selected" }
                    ActionBarSeparator {}
                    Button { variant: ButtonVariant::Subtle, "Mark as success" }
                    Button { variant: ButtonVariant::Outline, "Clear" }
                    ActionBarCloseTrigger {}
                }
            }
            h3 { "Toaster" }
            div { class: "gallery-toaster-space",
                Toaster {
                    toasts: vec![
                        Toast::new(1, ToastKind::Success, "Dag paused").description("The scheduler will stop creating runs."),
                        Toast::new(2, ToastKind::Error, "Request failed").description("409 Conflict: dag already exists"),
                        Toast::new(3, ToastKind::Warning, "Draining").description("Running tasks will finish first.").not_closable(),
                        Toast::new(4, ToastKind::Loading, "Clearing task instances").not_closable(),
                        Toast::new(5, ToastKind::Info, "Heads up").description("This is an information toast."),
                    ],
                }
            }
        }

        footer { class: "gallery-footer",
            "Token source: Airflow 3.4.0 theme.ts + Chakra UI 3.37. Icon source: react-icons 5.7.0."
        }
    }
}

fn sample_param(schema: serde_json::Value, value: serde_json::Value) -> ParamSpec {
    ParamSpec {
        description: None,
        schema: serde_json::from_value(schema).expect("the sample schema is valid"),
        value,
    }
}

fn sample_fields() -> Vec<(String, ParamSpec)> {
    vec![
        (
            "dag_id".to_string(),
            sample_param(
                json!({"type": "string", "title": "DAG id"}),
                serde_json::Value::Null,
            ),
        ),
        (
            "api_key".to_string(),
            sample_param(
                json!({"type": "string", "format": "password", "title": "API key"}),
                json!("s3cret"),
            ),
        ),
        (
            "retries".to_string(),
            sample_param(
                json!({"type": "integer", "minimum": 0, "title": "Retries"}),
                json!(3),
            ),
        ),
        (
            "catchup".to_string(),
            sample_param(json!({"type": "boolean", "title": "Catch up"}), json!(true)),
        ),
        (
            "priority".to_string(),
            sample_param(
                json!({"type": ["string", "null"], "enum": ["high", "normal", "low"],
                    "values_display": {"high": "High", "normal": "Normal", "low": "Low"},
                    "title": "Priority"}),
                json!("normal"),
            ),
        ),
        (
            "tags".to_string(),
            sample_param(
                json!({"type": "array", "examples": ["daily", "etl", "critical"], "title": "Tags"}),
                json!(["daily"]),
            ),
        ),
        (
            "window_start".to_string(),
            sample_param(
                json!({"type": "string", "format": "date-time", "title": "Window start"}),
                json!("2026-12-05T10:30"),
            ),
        ),
        (
            "timeout".to_string(),
            sample_param(
                json!({"type": "string", "format": "duration", "title": "Timeout"}),
                json!("PT1H"),
            ),
        ),
        (
            "conf".to_string(),
            sample_param(
                json!({"type": "object", "title": "Conf"}),
                json!({"retries": 3}),
            ),
        ),
        (
            "paths".to_string(),
            sample_param(
                json!({"type": "array", "items": {"type": "string"}, "title": "Paths",
                    "section": "Advanced"}),
                json!(["/data/a", "/data/b"]),
            ),
        ),
    ]
}

fn sample_standard_fields() -> Vec<StandardFieldSpec> {
    [
        (ConnectionField::Description, "Description"),
        (ConnectionField::Host, "Host"),
        (ConnectionField::Login, "Login"),
        (ConnectionField::Password, "Password"),
        (ConnectionField::Port, "Port"),
    ]
    .into_iter()
    .map(|(field, title)| StandardFieldSpec {
        field,
        hidden: false,
        title: title.to_string(),
        placeholder: None,
    })
    .collect()
}

#[component]
fn FormsGallery() -> Element {
    let mut form = use_signal(|| FormState::new(sample_fields()));
    let fields = form.read().fields().to_vec();
    let dirty = form.read().is_dirty();
    let valid = form.read().is_valid();
    rsx! {
        div { class: "gallery-forms",
            FlexibleForm {
                fields,
                sub_header: Some("Values are submitted only after client-side validation passes.".to_string()),
                on_input: move |(name, input): (String, FieldInput)| form.write().apply(&name, input),
            }
            p { class: "gallery-note",
                "dirty = {dirty}; valid = {valid}. Edit a field to watch validation and dirty state change."
            }
        }
    }
}

#[component]
fn FiltersGallery() -> Element {
    let configs = vec![
        FilterConfig::text(QueryKey::DagId, "Dag ID"),
        FilterConfig::select(
            QueryKey::Favorite,
            "Favorite",
            vec![
                FilterOption::new("Favorite", "true"),
                FilterOption::new("Unfavorite", "false"),
            ],
        ),
        FilterConfig::multi_select(
            QueryKey::Owners,
            "Owners",
            vec![FilterOption::new("alice", "alice")],
        ),
        FilterConfig::tags(QueryKey::Tags, "Tags"),
        FilterConfig::number(QueryKey::TryNumber, "Try Number").with_min(1.0),
        FilterConfig::boolean(QueryKey::NeedsReview, "Needs Review"),
        FilterConfig::date(QueryKey::RunAfterGte, "Run After"),
        FilterConfig::date_range(
            QueryKey::LogicalDateRange,
            "Logical Date",
            QueryKey::LogicalDateGte,
            QueryKey::LogicalDateLte,
        ),
        FilterConfig::run_state(
            QueryKey::RunState,
            "Run State",
            vec![
                FilterOption::new("Failed", "failed"),
                FilterOption::new("Success", "success"),
            ],
        ),
        FilterConfig::advanced_text(QueryKey::RunIdPattern, "Run ID"),
    ];
    let initial = FilterValues::from_entries([
        (QueryKey::DagId, FilterValue::text("canary")),
        (QueryKey::Favorite, FilterValue::text("true")),
        (QueryKey::Owners, FilterValue::list(["alice"])),
        (QueryKey::Tags, FilterValue::list(["team-a", "team-b"])),
        (QueryKey::TryNumber, FilterValue::number(3.0)),
        (QueryKey::NeedsReview, FilterValue::Boolean(true)),
        (
            QueryKey::RunAfterGte,
            FilterValue::text("2026-12-01T09:30:00.000Z"),
        ),
        (
            QueryKey::LogicalDateRange,
            FilterValue::DateRange(DateRangeValue::new(
                Some("2026-12-01T00:00:00.000Z".into()),
                Some("2026-12-02T00:00:00.000Z".into()),
            )),
        ),
        (
            QueryKey::RunState,
            RunStateValue::new("failed", RunStateLookback::Latest).into(),
        ),
        (QueryKey::RunIdPattern, FilterValue::text("manual_")),
    ]);

    rsx! {
        div { class: "gallery-filter-frame",
            FilterBar {
                configs,
                initial_values: initial,
                timezone: "UTC".to_string(),
                advanced_search: vec![(QueryKey::RunIdPattern, true)],
            }
        }
        p { class: "gallery-note", "Empty bar: the Add Filter menu and Reset are mutually exclusive." }
        div { class: "gallery-filter-frame",
            FilterBar {
                configs: vec![
                    FilterConfig::text(QueryKey::DagId, "Dag ID"),
                    FilterConfig::boolean(QueryKey::NeedsReview, "Needs Review"),
                ],
            }
        }
    }
}

const GALLERY_CSS: &str = r#"
/* The app shell owns Chakra's global reset; the gallery inlines the subset it needs. */
*,
*::before,
*::after {
  box-sizing: border-box;
}

body {
  margin: 0;
  background: var(--chakra-colors-bg-subtle);
  color: var(--chakra-colors-fg);
  font-family: var(--chakra-fonts-body);
  font-size: 16px;
  line-height: 1.5;
}

.gallery-header,
.gallery-footer {
  max-width: 1200px;
  margin: 0 auto;
  padding: 24px;
}

.gallery-header h1 {
  margin: 0 0 8px;
  font-size: 24px;
  line-height: 32px;
}

.gallery-header p,
.gallery-footer {
  color: var(--chakra-colors-fg-muted);
}

.airflow-gallery-panel {
  max-width: 1200px;
  margin: 0 auto 24px;
  padding: 24px;
  border: 1px solid var(--chakra-colors-border);
  border-radius: var(--chakra-radii-l3);
  background: var(--chakra-colors-bg);
  color: var(--chakra-colors-fg);
}

.airflow-gallery-panel > h2 {
  margin: 0 0 16px;
  font-size: 20px;
  line-height: 28px;
}

.airflow-gallery-panel > h3 {
  margin: 24px 0 8px;
  font-size: 14px;
  line-height: 20px;
  font-weight: 600;
  color: var(--chakra-colors-fg-muted);
}

.gallery-filter-frame {
  max-width: 1200px;
  padding: 4px 0;
}

.gallery-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}

.gallery-stack {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.gallery-swatches {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(160px, 1fr));
  gap: 8px;
}

.gallery-swatch-group {
  border: 1px solid var(--chakra-colors-border);
  border-radius: var(--chakra-radii-l2);
  padding: 8px;
}

.gallery-swatch-label {
  font-size: 12px;
  line-height: 16px;
  color: var(--chakra-colors-fg-muted);
  margin-bottom: 4px;
}

.gallery-swatch-row {
  display: flex;
  gap: 4px;
}

.gallery-swatch {
  width: 32px;
  height: 20px;
  border-radius: var(--chakra-radii-xs);
  border: 1px solid var(--chakra-colors-border);
}

.gallery-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 14px;
  line-height: 20px;
}

.gallery-table-frame {
  border: 1px dashed var(--chakra-colors-border);
  border-radius: var(--chakra-radii-l2);
  padding: 12px;
  min-height: 220px;
}

.gallery-sub-row {
  display: flex;
  flex-wrap: wrap;
  gap: 16px;
  color: var(--chakra-colors-fg-muted);
  font-size: 13px;
}

.gallery-pool-card {
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding: 12px;
  border: 1px solid var(--chakra-colors-border);
  border-radius: var(--chakra-radii-l2);
  background: var(--chakra-colors-bg);
}

.gallery-pool-card span {
  color: var(--chakra-colors-fg-muted);
  font-size: 13px;
}

.gallery-pool-bar {
  height: 8px;
  overflow: hidden;
  border-radius: var(--chakra-radii-full);
  background: var(--chakra-colors-bg-emphasized);
}

.gallery-pool-bar-fill {
  height: 100%;
  background: var(--chakra-colors-brand-solid);
}

.gallery-pool-bar-fill--warning {
  background: var(--chakra-colors-warning-solid);
}

.gallery-table th,
.gallery-table td {
  text-align: start;
  padding: 6px 8px;
  border-bottom: 1px solid var(--chakra-colors-border-muted);
}

.gallery-table th {
  color: var(--chakra-colors-fg-muted);
  font-weight: 500;
}

.gallery-run-type {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: 14px;
  line-height: 20px;
}

.gallery-truncated {
  max-width: 360px;
  border: 1px dashed var(--chakra-colors-border);
  border-radius: var(--chakra-radii-l2);
  padding: 8px;
}

.gallery-actionbar-space,
.gallery-toaster-space {
  position: relative;
  min-height: 120px;
  border: 1px dashed var(--chakra-colors-border);
  border-radius: var(--chakra-radii-l2);
  overflow: hidden;
}

.gallery-toaster-space {
  min-height: 460px;
}

.gallery-actionbar-space .airflow-actionbar,
.gallery-toaster-space .airflow-toaster {
  position: absolute;
  inset-inline: auto;
  inset-block-end: 16px;
}

.gallery-actionbar-space .airflow-actionbar {
  inset-inline: 0;
}

.gallery-toaster-space .airflow-toaster {
  inset-inline-end: 16px;
}

.gallery-dialog-frame {
  position: relative;
  min-height: 360px;
  border: 1px dashed var(--chakra-colors-border);
  border-radius: var(--chakra-radii-l2);
  overflow: hidden;
  background: var(--chakra-colors-bg-subtle);
}

.gallery-dialog-frame .airflow-dialog-overlay {
  position: absolute;
  inset: 0;
  padding: 16px;
}

.gallery-dialog-frame .airflow-dialog-overlay::before {
  position: absolute;
}

.gallery-dialog-frame .airflow-dialog {
  margin-block: 0;
}

.gallery-note {
  margin: 0;
  color: var(--chakra-colors-fg-muted);
  font-size: 14px;
  line-height: 20px;
}
"#;
