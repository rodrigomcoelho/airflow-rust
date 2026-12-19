//! `/events`: the global audit log (RT-29).
//!
//! Ports `pages/Events/Events.tsx` and `EventsFilters.tsx`: nine columns (when, event, owner,
//! extra, Dag/Run/Task id, map index, try number), URL-backed pagination/sorting, the eight
//! `FilterBar` filters from `constants/filterConfigs.tsx`, and the expandable `extra` JSON.
//!
//! With `core.multi_team` on, the Team column follows the owner column and the `teams` filter
//! follows the base filters. The JSON preview reproduces `JsonPreviewBadges`' collapsed badges and
//! swaps in a plain pretty-printed block when expanded instead of mounting Monaco.

use airflow_ui_api::dto::browse::EventLogCollection;
use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::filters::{FilterValue, FilterValues, apply_filter_values, read_filter_values};
use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, FilterConfig, FilterIcon, Palette,
    Time,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use super::{
    BROWSE_CSS, BrowseFilterBar, api_query, current_query, debounce, list_url_state, push_url,
    replace_url, write_table,
};
use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::EVENT_LOG_LIST;
use crate::shell::{table_labels, use_shell};

const PAGE_NAME: &str = "/events";

/// The `advanced_search` entries the page's search bars read (`useAdvancedSearch` keys).
const ADVANCED_KEYS: [QueryKey; 5] = [
    QueryKey::DagId,
    QueryKey::EventType,
    QueryKey::User,
    QueryKey::RunId,
    QueryKey::TaskId,
];

/// The page.
#[component]
pub(crate) fn EventsPage() -> Element {
    rsx! { EventsTable {} }
}

/// The audit-log table, mounted by the page and by the detail shells' Events tab.
///
/// The scope props mirror the reference's route params: a present id hides its column and filter
/// and narrows the query exactly, and `path` keeps the table state on the tab's own URL.
#[component]
pub(crate) fn EventsTable(
    #[props(default)] dag_id: Option<String>,
    #[props(default)] run_id: Option<String>,
    #[props(default)] task_id: Option<String>,
    #[props(default)] path: Option<String>,
    /// Extra column ids to hide on top of the scoped ones.
    #[props(default)] hidden_columns: Vec<String>,
    /// Extra filter keys to omit on top of the scoped ones.
    #[props(default)] hidden_filters: Vec<QueryKey>,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let page = path.unwrap_or_else(|| PAGE_NAME.to_string());
    let page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{} - {instance_name}", shell.t("common", "browse.auditLog"));

    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let team_options = crate::pages::teams::use_team_options(multi_team)?;
    let mut hidden = hidden_filters;
    for (id, key) in [
        (dag_id.as_ref(), QueryKey::DagId),
        (run_id.as_ref(), QueryKey::RunId),
        (task_id.as_ref(), QueryKey::TaskId),
    ] {
        if id.is_some() {
            hidden.push(key);
        }
    }
    let mut filters = filter_configs(|namespace, key| shell.t(namespace, key));
    if multi_team {
        let team = crate::pages::teams::filter_config(&shell, &team_options);
        let position = filters
            .iter()
            .position(|config| config.key == QueryKey::TryNumber)
            .map(|index| index + 1)
            .unwrap_or(filters.len());
        filters.insert(position, team);
    }
    let filters = filters
        .into_iter()
        .filter(|config| !hidden.contains(&config.key))
        .collect::<Vec<_>>();
    let mut hidden_columns = hidden_columns;
    for (id, present) in [
        ("dag_id", dag_id.is_some()),
        ("run_id", run_id.is_some()),
        ("task_id", task_id.is_some()),
    ] {
        if present {
            hidden_columns.push(id.to_string());
        }
    }
    let initial_url = use_hook(current_query);
    let mut table = use_signal(|| list_url_state(&initial_url, page_size, &page));
    let mut values = use_signal(|| read_filter_values(&filters, &initial_url));
    let mut advanced = use_signal(|| read_advanced(&initial_url));
    let mut url = use_signal(|| initial_url.clone());
    // `useDisclosure`: the page-level expand/collapse of every `extra` cell starts collapsed.
    let mut open = use_signal(|| false);

    let pairs = api_pairs(
        &table(),
        &values(),
        &advanced(),
        dag_id.as_deref(),
        run_id.as_deref(),
        task_id.as_deref(),
    );
    let key = CacheKey::new(EVENT_LOG_LIST).params(pairs.clone());
    let query_string = api_query(&pairs);
    let events = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                crate::data::server_fns::event_logs(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions::placeholder(),
    )?;

    let page_for_table = page.clone();
    let change_table = use_callback(move |next: TableState| {
        let next = changed_table(&table.peek(), next);
        table.set(next.clone());
        let mut next_url = url.peek().clone();
        write_table(&mut next_url, &next, page_size, &page_for_table);
        url.set(next_url.clone());
        replace_url(&page_for_table, &next_url);
    });

    let filters_for_change = filters.clone();
    let page_for_filters = page.clone();
    let mut filter_generation = use_signal(|| 0u64);
    let change_filters = use_callback(move |next_values: FilterValues| {
        let next_generation = *filter_generation.peek() + 1;
        filter_generation.set(next_generation);
        let configs = filters_for_change.clone();
        let page = page_for_filters.clone();
        // `useFiltersHandler` debounces filter changes by 100 ms.
        spawn(async move {
            if !next_values.is_empty() {
                debounce().await;
            }
            if *filter_generation.peek() != next_generation {
                return;
            }
            let mut next_table = table();
            next_table.page_index = 0;
            next_table.cursor = None;
            let mut next_url = url.peek().clone();
            apply_filter_values(&mut next_url, &configs, &next_values);
            write_table(&mut next_url, &next_table, page_size, &page);
            table.set(next_table);
            values.set(next_values);
            url.set(next_url.clone());
            push_url(&page, &next_url);
        });
    });

    let page_for_advanced = page.clone();
    let change_advanced = use_callback(move |(key, enabled): (QueryKey, bool)| {
        let mut next = advanced();
        match next.iter_mut().find(|(candidate, _)| *candidate == key) {
            Some(entry) => entry.1 = enabled,
            None => next.push((key, enabled)),
        }
        advanced.set(next);
        let mut next_url = url.peek().clone();
        next_url.set_advanced_search(key.as_str(), enabled);
        url.set(next_url.clone());
        push_url(&page_for_advanced, &next_url);
    });

    let filters_for_preset = filters.clone();
    let page_for_preset = page.clone();
    let apply_filter_preset = use_callback(move |params: QueryParams| {
        table.set(list_url_state(&params, page_size, &page_for_preset));
        values.set(read_filter_values(&filters_for_preset, &params));
        advanced.set(read_advanced(&params));
        url.set(params.clone());
        push_url(&page_for_preset, &params);
    });

    let is_loading = events.is_loading();
    let data = events.data.clone().filter(|_| !is_loading);
    let rendered = data.clone().unwrap_or(EventLogCollection {
        event_logs: Vec::new(),
        total_entries: 0,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    });
    let timezone = shell.timezone();
    let is_open = open();
    let column_order = event_column_order(multi_team);
    let rows: Vec<DataTableRow> = rendered
        .event_logs
        .iter()
        .map(|log| {
            let mut cells = vec![
                rsx! { Time { datetime: Some(log.when.clone()), timezone: timezone.clone() } },
                rsx! { "{log.event}" },
                rsx! { "{text(log.owner_display_name.as_deref())}" },
            ];
            if multi_team {
                cells.push(rsx! {
                    crate::pages::teams::TeamName { team_name: log.team_name.clone() }
                });
            }
            cells.extend([
                rsx! {
                    JsonField {
                        extra: log.extra.clone(),
                        open: is_open,
                        on_expand: move |_| open.set(true),
                    }
                },
                rsx! { "{text(log.dag_id.as_deref())}" },
                rsx! { "{text(log.run_id.as_deref())}" },
                rsx! { "{text(log.task_id.as_deref())}" },
                rsx! { "{number(log.map_index)}" },
                rsx! { "{number(log.try_number)}" },
            ]);
            DataTableRow::new(
                log.event_log_id.to_string(),
                visible_cells(cells, &hidden_columns, &column_order),
            )
        })
        .collect();
    let total = data.as_ref().map(|data| data.total_entries.max(0) as usize);
    let total_entries_limit = rendered
        .total_entries_limit
        .map(|limit| limit.max(0) as usize);
    let error = events.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model = shell.t_args(
        "common",
        "event",
        &airflow_ui_i18n::TranslateArgs::new().count(0.0),
    );
    let model_no_count = shell.t("common", "event_other");
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "common",
                "event",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };
    let expand_label = shell.t("common", "expandAllExtra");
    let collapse_label = shell.t("common", "collapseAllExtra");
    let has_rows = !rendered.event_logs.is_empty();

    rsx! {
        // Nested tabs inherit their parent page's title, like `useDocumentTitle` upstream.
        if dag_id.is_none() {
            Title { "{title}" }
        }
        style { dangerous_inner_html: BROWSE_CSS }
        DataTable {
            columns: columns(shell, &hidden_columns, multi_team),
            rows,
            model_name: model,
            model_name_for_count: Some(model_for_count),
            model_name_no_count: Some(model_no_count),
            state: Some(table()),
            on_state_change: move |next| change_table.call(next),
            total,
            total_entries_limit,
            next_cursor: rendered.next_cursor.clone(),
            previous_cursor: rendered.previous_cursor.clone(),
            is_loading,
            error_message: error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } }),
            filter_actions: rsx! {
                BrowseFilterBar {
                    configs: filters.clone(),
                    initial_values: values(),
                    current: url(),
                    path: page.clone(),
                    advanced_search: advanced(),
                    on_advanced_search_change: move |(key, enabled)| change_advanced.call((key, enabled)),
                    on_filters_change: move |values| change_filters.call(values),
                    on_apply: move |params| apply_filter_preset.call(params),
                }
            },
            presentation_actions: has_rows.then(|| rsx! {
                ExpandCollapseButtons {
                    open: is_open,
                    expand_label,
                    collapse_label,
                    on_expand: move |_| open.set(true),
                    on_collapse: move |_| open.set(false),
                }
            }),
            labels: table_labels(&shell),
        }
    }
}

/// The column order both the header and the rows use.
const EVENT_COLUMNS: [&str; 9] = [
    "when",
    "event",
    "owner",
    "extra",
    "dag_id",
    "run_id",
    "task_id",
    "map_index",
    "try_number",
];

fn event_column_order(multi_team: bool) -> Vec<&'static str> {
    let mut order = EVENT_COLUMNS.to_vec();
    if multi_team {
        order.insert(3, "team_name");
    }
    order
}

/// Drops the cells of hidden columns so the row stays aligned with `columns()`.
fn visible_cells(cells: Vec<Element>, hidden: &[String], order: &[&str]) -> Vec<Element> {
    cells
        .into_iter()
        .enumerate()
        .filter(|(index, _)| !hidden.iter().any(|id| id == order[*index]))
        .map(|(_, cell)| cell)
        .collect()
}

fn columns(
    shell: crate::shell::ShellContext,
    hidden: &[String],
    multi_team: bool,
) -> Vec<DataTableColumn> {
    let mut columns = vec![
        DataTableColumn::text("when", shell.t("browse", "auditLog.columns.when"))
            .skeleton_width(10),
        DataTableColumn::text("event", shell.t("browse", "auditLog.columns.event"))
            .skeleton_width(10),
        DataTableColumn::text("owner", shell.t("browse", "auditLog.columns.user"))
            .skeleton_width(10),
    ];
    if multi_team {
        columns.push(
            DataTableColumn::text("team_name", shell.t("common", "dagDetails.team"))
                .not_sortable()
                .skeleton_width(10),
        );
    }
    columns.extend([
        DataTableColumn::text("extra", shell.t("browse", "auditLog.columns.extra"))
            .not_sortable()
            .skeleton_width(200),
        DataTableColumn::text("dag_id", shell.t("common", "dagId")).skeleton_width(10),
        DataTableColumn::text("run_id", shell.t("common", "runId")).skeleton_width(10),
        DataTableColumn::text("task_id", shell.t("common", "taskId")).skeleton_width(10),
        DataTableColumn::text("map_index", shell.t("common", "mapIndex"))
            .not_sortable()
            .skeleton_width(10),
        DataTableColumn::text("try_number", shell.t("common", "tryNumber"))
            .not_sortable()
            .skeleton_width(10),
    ]);
    columns
        .into_iter()
        .filter(|column| !hidden.contains(&column.id))
        .collect()
}

/// The standalone page's filters in `EventsFilters.tsx:24-45` order.
fn filter_configs(translate: impl Fn(&str, &str) -> String) -> Vec<FilterConfig> {
    vec![
        FilterConfig::date_range(
            QueryKey::EventDateRange,
            translate("browse", "auditLog.columns.when"),
            QueryKey::After,
            QueryKey::Before,
        )
        .with_icon(FilterIcon::DateRange),
        FilterConfig::advanced_text(
            QueryKey::EventType,
            translate("browse", "auditLog.filters.eventType"),
        ),
        FilterConfig::advanced_text(QueryKey::User, translate("common", "user"))
            .with_icon(FilterIcon::User),
        FilterConfig::number(QueryKey::MapIndex, translate("common", "mapIndex")).with_min(-1.0),
        FilterConfig::number(QueryKey::TryNumber, translate("common", "tryNumber")).with_min(1.0),
        FilterConfig::advanced_text(QueryKey::DagId, translate("common", "dagId")).without_hotkey(),
        FilterConfig::advanced_text(QueryKey::RunId, translate("common", "runId")).without_hotkey(),
        FilterConfig::advanced_text(QueryKey::TaskId, translate("common", "taskId"))
            .without_hotkey(),
    ]
}

/// The `/api/v2/eventLogs` query and its cache key parameters.
fn api_pairs(
    table: &TableState,
    values: &FilterValues,
    advanced: &[(QueryKey, bool)],
    dag_id: Option<&str>,
    run_id: Option<&str>,
    task_id: Option<&str>,
) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "cursor".to_string(),
            table.cursor.clone().unwrap_or_default(),
        ),
        ("order_by".to_string(), order_by(table)),
    ];
    // A detail route passes its ids exactly, like `dagId`/`runId`/`taskId` to `eventLogs`.
    for (name, value) in [
        ("dag_id", dag_id),
        ("run_id", run_id),
        ("task_id", task_id),
    ] {
        if let Some(value) = value.filter(|value| !value.is_empty()) {
            pairs.push((name.to_string(), value.to_string()));
        }
    }
    let advanced_for = |key: QueryKey| {
        advanced
            .iter()
            .find(|(candidate, _)| *candidate == key)
            .is_some_and(|(_, enabled)| *enabled)
    };
    if let Some(FilterValue::DateRange(range)) = values.get(QueryKey::EventDateRange) {
        if let Some(value) = range.start_date.as_ref().filter(|value| !value.is_empty()) {
            pairs.push(("after".to_string(), value.clone()));
        }
        if let Some(value) = range.end_date.as_ref().filter(|value| !value.is_empty()) {
            pairs.push(("before".to_string(), value.clone()));
        }
    }
    // `useAdvancedSearchArg`: `*_pattern` for match-anywhere, `*_prefix_pattern` otherwise.
    for (key, pattern, prefix) in [
        (QueryKey::EventType, "event_pattern", "event_prefix_pattern"),
        (
            QueryKey::User,
            "owner_display_name_pattern",
            "owner_display_name_prefix_pattern",
        ),
        (QueryKey::DagId, "dag_id_pattern", "dag_id_prefix_pattern"),
        (QueryKey::RunId, "run_id_pattern", "run_id_prefix_pattern"),
        (
            QueryKey::TaskId,
            "task_id_pattern",
            "task_id_prefix_pattern",
        ),
    ] {
        if let Some(FilterValue::Text(value)) = values.get(key)
            && !value.is_empty()
        {
            pairs.push((
                (if advanced_for(key) { pattern } else { prefix }).to_string(),
                value.clone(),
            ));
        }
    }
    for (key, name) in [
        (QueryKey::MapIndex, "map_index"),
        (QueryKey::TryNumber, "try_number"),
    ] {
        if let Some(FilterValue::Number(value)) = values.get(key) {
            pairs.push((name.to_string(), (*value as i64).to_string()));
        }
    }
    pairs.extend(crate::pages::teams::pairs(values));
    pairs
}

/// A changed sort starts a new cursor list at its first page; paging keeps the sort.
fn changed_table(previous: &TableState, mut next: TableState) -> TableState {
    if previous.sorting != next.sorting {
        next.cursor = None;
        next.page_index = 0;
    }
    next
}

/// Upstream reads only the first sort term and defaults to `-when`.
fn order_by(table: &TableState) -> String {
    match table.sorting.first() {
        Some(Sort { id, desc }) => format!("{}{id}", if *desc { "-" } else { "" }),
        None => "-when".to_string(),
    }
}

/// The explicit `advanced_search` choices in the URL; absent keys default to off.
fn read_advanced(params: &QueryParams) -> Vec<(QueryKey, bool)> {
    ADVANCED_KEYS
        .iter()
        .map(|key| (*key, params.advanced_search(key.as_str()).unwrap_or(false)))
        .collect()
}

fn text(value: Option<&str>) -> &str {
    value.unwrap_or_default()
}

fn number(value: Option<i32>) -> String {
    value.map(|value| value.to_string()).unwrap_or_default()
}

/// The page-level expand/collapse pair (`ExpandCollapseButtons.tsx`).
#[component]
fn ExpandCollapseButtons(
    open: bool,
    expand_label: String,
    collapse_label: String,
    on_expand: EventHandler<()>,
    on_collapse: EventHandler<()>,
) -> Element {
    rsx! {
        div { class: "browse-expand-group",
            button {
                r#type: "button",
                class: if open {
                    "airflow-button airflow-button--solid airflow-button--sm airflow-icon-button"
                } else {
                    "airflow-button airflow-button--outline airflow-button--sm airflow-icon-button"
                },
                "data-testid": "expand-all-button",
                aria_label: expand_label.clone(),
                title: expand_label,
                style: Palette::Brand.css_vars(),
                onclick: move |_| on_expand.call(()),
                svg {
                    class: "airflow-icon",
                    "aria-hidden": "true",
                    "focusable": "false",
                    width: "16",
                    height: "16",
                    view_box: "0 0 24 24",
                    fill: "currentColor",
                    path { d: "M4 20h16v2H4zM4 2h16v2H4zm9 7h3l-4-4-4 4h3v6H8l4 4 4-4h-3z" }
                }
            }
            button {
                r#type: "button",
                class: if open {
                    "airflow-button airflow-button--outline airflow-button--sm airflow-icon-button"
                } else {
                    "airflow-button airflow-button--solid airflow-button--sm airflow-icon-button"
                },
                "data-testid": "collapse-all-button",
                aria_label: collapse_label.clone(),
                title: collapse_label,
                style: Palette::Brand.css_vars(),
                onclick: move |_| on_collapse.call(()),
                svg {
                    class: "airflow-icon",
                    "aria-hidden": "true",
                    "focusable": "false",
                    width: "16",
                    height: "16",
                    view_box: "0 0 24 24",
                    fill: "currentColor",
                    path { d: "M8 19h3v3h2v-3h3l-4-4-4 4zm8-15h-3V1h-2v3H8l4 4 4-4zM4 9v2h16V9H4zM4 12h16v2H4z" }
                }
            }
        }
    }
}

/// One `extra` cell: the collapsed badge preview, or the pretty-printed payload when the page is
/// expanded. `RenderedJsonField` uses Monaco for the expanded state; a `<pre>` is the stand-in.
#[component]
fn JsonField(extra: Option<String>, open: bool, on_expand: EventHandler<()>) -> Element {
    let shell = use_shell();
    let Some(raw) = extra else {
        return rsx! {};
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return rsx! { code { "{raw}" } };
    };
    if open {
        let pretty = serde_json::to_string_pretty(&value).unwrap_or(raw);
        return rsx! {
            div { class: "browse-json-field browse-json-field--expanded",
                pre { class: "browse-json-full", dir: "ltr", "{pretty}" }
                JsonClipboard {}
            }
        };
    }
    let Some(entries) = json_preview(&value) else {
        return rsx! {};
    };
    // `JsonPreviewBadges` fills one line up to 380 px and leaves the rest to the expand button.
    // The width is an estimate from the 12 px badge font (7.3 px per glyph) plus the badge chrome,
    // like the reference's own measurement.
    let mut badges: Vec<BadgeText> = Vec::new();
    let mut used_width = 0.0;
    for (index, entry) in entries.iter().enumerate() {
        let text = entry.display_text(&shell);
        let label_chars = entry
            .label
            .as_ref()
            .map_or(0, |label| label.chars().count() + 1);
        let width = (text.chars().count() + label_chars) as f64 * 7.3 + 20.0;
        let needs_button =
            index + 1 < entries.len() || entry.complex || badges.iter().any(|badge| badge.complex);
        if !badges.is_empty() && used_width + width + if needs_button { 64.0 } else { 0.0 } > 380.0
        {
            break;
        }
        let elided = text.chars().count() > 40;
        let mut short = text.chars().take(40).collect::<String>();
        if elided {
            short.push('…');
        }
        badges.push(BadgeText {
            entry: entry.clone(),
            text: short,
            complex: entry.complex,
        });
        used_width += width;
    }
    let hidden = entries.len() - badges.len();
    let can_expand = hidden > 0 || badges.iter().any(|badge| badge.complex);
    let preview_width = (used_width + if can_expand { 64.0 } else { 0.0 }).min(380.0);
    rsx! {
        div { class: "browse-json-field",
        div {
            class: "browse-json-preview",
            "data-testid": "json-preview-badges",
            style: "min-width: {preview_width}px",
            for badge in badges {
                span {
                    key: "{badge.entry.id}",
                    class: "airflow-badge airflow-badge--surface airflow-badge--sm browse-json-badge",
                    style: Palette::Gray.css_vars(),
                    title: badge.entry.full.clone(),
                    if let Some(label) = badge.entry.label.as_ref() {
                        span { class: "browse-json-label", "{label}:" }
                    }
                    span {
                        class: if badge.complex { "browse-json-value browse-json-value--muted" } else { "browse-json-value" },
                        "{badge.text}"
                    }
                }
            }
            if can_expand {
                button {
                    r#type: "button",
                    class: "browse-json-more",
                    "data-testid": "json-preview-more",
                    onclick: move |_| on_expand.call(()),
                    if hidden > 0 {
                        {shell.t_args(
                            "components",
                            "limitedList",
                            &airflow_ui_i18n::TranslateArgs::new().count(hidden as f64),
                        )}
                    } else {
                        {shell.t("common", "expand.expand")}
                    }
                }
            }
        }
        JsonClipboard {}
        }
    }
}

/// The invisible copy control `RenderedJsonField` keeps mounted (it appears on hover/focus).
/// It carries the reference's `json-clipboard-reveal` hook and its 28 px button, which is what
/// gives the extra cell its height in the collapsed preview.
#[component]
fn JsonClipboard() -> Element {
    let shell = use_shell();
    let label = shell.t("components", "clipboard.copy");
    rsx! {
        div { class: "browse-json-clipboard", "data-testid": "json-clipboard-reveal",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--ghost airflow-button--xs airflow-icon-button browse-json-clipboard-button",
                tabindex: "-1",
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
                    rect { width: "8", height: "4", x: "8", y: "2", rx: "1", ry: "1" }
                    path { d: "M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2" }
                }
                span { class: "airflow-visually-hidden", "{label}" }
            }
        }
    }
}

/// A rendered badge: the entry plus its display text and whether it stands for a nested value.
#[derive(Clone)]
struct BadgeText {
    entry: JsonPreviewEntry,
    text: String,
    complex: bool,
}

/// One flattened top-level JSON value, the `JsonPreviewEntry` of `utils/jsonPreview.ts`.
#[derive(Clone, PartialEq)]
struct JsonPreviewEntry {
    id: String,
    label: Option<String>,
    text: String,
    full: String,
    /// Nested objects and arrays are hinted at, never shown inline.
    complex: bool,
    /// Whole-array summaries are translated at render with their item count.
    item_count: Option<usize>,
}

impl JsonPreviewEntry {
    fn display_text(&self, shell: &crate::shell::ShellContext) -> String {
        self.item_count
            .map(|count| {
                shell.t_args(
                    "components",
                    "jsonPreview.items",
                    &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
                )
            })
            .unwrap_or_else(|| self.text.clone())
    }
}

/// `getJsonPreviewEntries`: one entry per top-level value; `None` for an empty payload.
fn json_preview(value: &serde_json::Value) -> Option<Vec<JsonPreviewEntry>> {
    use serde_json::Value;
    match value {
        Value::Object(map) if map.is_empty() => None,
        Value::Array(items) if items.is_empty() => None,
        Value::Array(items) if items.iter().all(is_primitive) => Some(
            items
                .iter()
                .enumerate()
                .map(|(index, item)| {
                    let (text, full, _) = primitive(item);
                    JsonPreviewEntry {
                        id: index.to_string(),
                        label: None,
                        text,
                        full,
                        complex: false,
                        item_count: None,
                    }
                })
                .collect(),
        ),
        Value::Array(items) => Some(vec![JsonPreviewEntry {
            id: "items".into(),
            label: None,
            text: "[…]".into(),
            full: "[…]".into(),
            complex: true,
            item_count: Some(items.len()),
        }]),
        Value::Object(map) => Some(
            map.iter()
                .map(|(key, value)| {
                    let (is_complex, text, full) = match value {
                        Value::Array(_) | Value::Object(_) => {
                            let (text, full, _) = nested(value);
                            (true, text, full)
                        }
                        _ => {
                            let (text, full, _) = primitive(value);
                            (false, text, full)
                        }
                    };
                    JsonPreviewEntry {
                        id: key.clone(),
                        label: Some(key.clone()),
                        text,
                        full,
                        complex: is_complex,
                        item_count: if is_complex {
                            array_len(value).filter(|len| *len > 0)
                        } else {
                            None
                        },
                    }
                })
                .collect(),
        ),
        // A bare primitive is not an object; upstream never sees one (content is typed `object`).
        _ => None,
    }
}

fn is_primitive(value: &serde_json::Value) -> bool {
    matches!(
        value,
        serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::String(_)
    )
}

fn primitive(value: &serde_json::Value) -> (String, String, bool) {
    let text = match value {
        serde_json::Value::String(value) if value.is_empty() => "\"\"".to_string(),
        serde_json::Value::String(value) => value.clone(),
        other => other.to_string(),
    };
    (text.clone(), text, false)
}

fn nested(value: &serde_json::Value) -> (String, String, bool) {
    match value {
        serde_json::Value::Array(items) => {
            let text = if items.is_empty() { "[]" } else { "[…]" }.to_string();
            (text.clone(), text, true)
        }
        serde_json::Value::Object(map) => {
            let text = if map.is_empty() { "{}" } else { "{…}" }.to_string();
            (text.clone(), text, true)
        }
        _ => primitive(value),
    }
}

fn array_len(value: &serde_json::Value) -> Option<usize> {
    value.as_array().map(Vec::len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;

    #[component]
    fn Fixture(children: Element) -> Element {
        use_context_provider(crate::data::QueryClient::new);
        let _ = crate::shell::provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    /// A `JsonField` with its event handler built inside a render.
    #[component]
    fn JsonFixture(extra: Option<String>, open: bool) -> Element {
        rsx! {
            JsonField { extra, open, on_expand: move |_| {} }
        }
    }

    fn state() -> TableState {
        TableState {
            page_index: 1,
            page_size: 25,
            cursor: None,
            sorting: vec![Sort {
                id: "event".into(),
                desc: true,
            }],
        }
    }

    #[test]
    fn the_api_query_carries_pagination_sorting_and_filters() {
        let values = FilterValues::from_entries([
            (
                QueryKey::EventDateRange,
                FilterValue::DateRange(airflow_ui_kit::DateRangeValue::new(
                    Some("2026-01-01T00:00:00Z".into()),
                    Some("2026-01-02T00:00:00Z".into()),
                )),
            ),
            (QueryKey::EventType, FilterValue::text("task_instance")),
            (QueryKey::User, FilterValue::text("airflow")),
            (QueryKey::MapIndex, FilterValue::number(-1.0)),
            (QueryKey::TryNumber, FilterValue::number(2.0)),
            (QueryKey::DagId, FilterValue::text("canary")),
            (QueryKey::RunId, FilterValue::text("manual__1")),
            (QueryKey::TaskId, FilterValue::text("consume")),
        ]);
        let advanced = vec![(QueryKey::DagId, true)];
        let pairs = api_pairs(&state(), &values, &advanced, None, None, None);
        assert!(pairs.contains(&("limit".into(), "25".into())));
        assert!(pairs.contains(&("cursor".into(), "".into())));
        assert!(!pairs.iter().any(|(key, _)| key == "offset"));
        assert!(pairs.contains(&("order_by".into(), "-event".into())));
        assert!(pairs.contains(&("after".into(), "2026-01-01T00:00:00Z".into())));
        assert!(pairs.contains(&("before".into(), "2026-01-02T00:00:00Z".into())));
        assert!(pairs.contains(&("event_prefix_pattern".into(), "task_instance".into())));
        assert!(pairs.contains(&("owner_display_name_prefix_pattern".into(), "airflow".into())));
        assert!(pairs.contains(&("map_index".into(), "-1".into())));
        assert!(pairs.contains(&("try_number".into(), "2".into())));
        assert!(pairs.contains(&("dag_id_pattern".into(), "canary".into())));
        assert!(pairs.contains(&("run_id_prefix_pattern".into(), "manual__1".into())));
        assert!(pairs.contains(&("task_id_prefix_pattern".into(), "consume".into())));
    }

    #[component]
    fn ColumnsProbe(hidden: Vec<String>, multi_team: bool) -> Element {
        let shell = use_shell();
        let ids = columns(shell, &hidden, multi_team)
            .iter()
            .map(|column| column.id.clone())
            .collect::<Vec<_>>()
            .join(",");
        rsx! { "{ids}" }
    }

    #[test]
    fn a_scoped_query_sends_and_hides_the_route_ids() {
        let values = FilterValues::default();
        let pairs = api_pairs(
            &state(),
            &values,
            &[],
            Some("dag"),
            Some("run"),
            Some("task"),
        );
        assert!(pairs.contains(&("dag_id".into(), "dag".into())));
        assert!(pairs.contains(&("run_id".into(), "run".into())));
        assert!(pairs.contains(&("task_id".into(), "task".into())));
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                ColumnsProbe {
                    hidden: vec!["dag_id".into(), "run_id".into(), "task_id".into()],
                    multi_team: false,
                }
            }
        });
        assert_eq!(html, "when,event,owner,extra,map_index,try_number");
        let with_team = dioxus_ssr::render_element(rsx! {
            Fixture {
                ColumnsProbe { hidden: Vec::new(), multi_team: true }
            }
        });
        assert_eq!(
            with_team,
            "when,event,owner,team_name,extra,dag_id,run_id,task_id,map_index,try_number"
        );
    }

    #[test]
    fn the_default_order_is_when_descending() {
        let mut table = state();
        table.sorting.clear();
        assert_eq!(order_by(&table), "-when");
    }

    #[test]
    fn a_cursor_page_sends_the_token_and_changes_the_cache_key() {
        let mut table = state();
        table.cursor = Some("page-2".into());
        let pairs = api_pairs(&table, &FilterValues::default(), &[], None, None, None);
        assert!(pairs.contains(&("cursor".into(), "page-2".into())));
        assert!(!pairs.iter().any(|(key, _)| key == "offset"));
        let key = CacheKey::new(EVENT_LOG_LIST).params(pairs.clone());
        let first_key = CacheKey::new(EVENT_LOG_LIST).params(api_pairs(
            &state(),
            &FilterValues::default(),
            &[],
            None,
            None,
            None,
        ));
        assert_ne!(key, first_key);
        assert!(api_query(&pairs).contains("cursor=page-2"));
        assert!(api_query(&api_pairs(
            &state(),
            &FilterValues::default(),
            &[],
            None,
            None,
            None
        ))
        .contains("cursor=&"));
    }

    #[test]
    fn changing_sort_clears_the_cursor_and_page_index() {
        let mut previous = state();
        previous.cursor = Some("page-2".into());
        let mut same_sort = previous.clone();
        same_sort.cursor = Some("page-3".into());
        let paged = changed_table(&previous, same_sort);
        assert_eq!(paged.cursor.as_deref(), Some("page-3"));
        assert_eq!(paged.page_index, 1);

        let mut resort = previous.clone();
        resort.sorting = vec![Sort {
            id: "event".into(),
            desc: false,
        }];
        let reset = changed_table(&previous, resort);
        assert_eq!(reset.cursor, None);
        assert_eq!(reset.page_index, 0);
        assert_eq!(reset.sorting[0].id, "event");
    }

    #[test]
    fn the_eight_filters_keep_the_reference_order() {
        let configs = filter_configs(|_, key| key.to_string());
        assert_eq!(configs[0].label, "auditLog.columns.when");
        assert_eq!(
            configs.iter().map(|config| config.key).collect::<Vec<_>>(),
            [
                QueryKey::EventDateRange,
                QueryKey::EventType,
                QueryKey::User,
                QueryKey::MapIndex,
                QueryKey::TryNumber,
                QueryKey::DagId,
                QueryKey::RunId,
                QueryKey::TaskId,
            ]
        );
        assert_eq!(
            configs[0].filter_type,
            airflow_ui_kit::FilterType::DateRange
        );
        assert_eq!(configs[1].filter_type, airflow_ui_kit::FilterType::Text);
        assert!(configs[1].supports_advanced_search);
        assert_eq!(configs[3].filter_type, airflow_ui_kit::FilterType::Number);
        assert_eq!(configs[3].min, Some(-1.0));
        assert_eq!(configs[4].min, Some(1.0));
    }

    #[test]
    fn the_advanced_entries_are_read_per_key() {
        let params = QueryParams::parse("advanced_search=dag_id&advanced_search=-user");
        let advanced = read_advanced(&params);
        assert!(advanced.contains(&(QueryKey::DagId, true)));
        assert!(advanced.contains(&(QueryKey::User, false)));
        assert!(advanced.contains(&(QueryKey::EventType, false)));
    }

    #[test]
    fn the_json_preview_flattens_top_level_values() {
        let value = serde_json::json!({"state": "success", "count": 2, "ok": true});
        let entries = json_preview(&value).unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| (entry.label.clone(), entry.text.clone()))
                .collect::<Vec<_>>(),
            [
                (Some("state".to_string()), "success".to_string()),
                (Some("count".to_string()), "2".to_string()),
                (Some("ok".to_string()), "true".to_string()),
            ]
        );
    }

    #[test]
    fn empty_payloads_render_nothing() {
        assert!(json_preview(&serde_json::json!({})).is_none());
        assert!(json_preview(&serde_json::json!([])).is_none());
        let items = json_preview(&serde_json::json!([1, "a", null])).unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[1].text, "a");
        assert_eq!(items[2].text, "null");
        let nested = json_preview(&serde_json::json!({"a": [1, {"b": 2}]})).unwrap();
        assert_eq!(nested[0].text, "[…]");
        assert_eq!(nested[0].item_count, Some(2));
    }

    #[test]
    fn ssr_renders_the_badge_preview_of_an_extra_payload() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { JsonFixture { extra: Some(r#"{"state": "success"}"#.into()), open: false } }
        });
        assert!(html.contains("json-preview-badges"), "{html}");
        assert!(html.contains("state:"), "{html}");
        assert!(html.contains("success"), "{html}");
        assert!(html.contains("airflow-badge--surface"), "{html}");
        // `RenderedJsonField` keeps the invisible copy control mounted; it sets the cell height.
        assert!(html.contains("json-clipboard-reveal"), "{html}");
        assert!(html.contains("airflow-visually-hidden"), "{html}");
        assert!(html.contains(">Copy<"), "{html}");
    }

    #[test]
    fn ssr_renders_a_plain_block_for_unparseable_json() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { JsonFixture { extra: Some("not json".into()), open: false } }
        });
        assert!(html.contains("<code>not json</code>"), "{html}");
    }

    #[test]
    fn ssr_renders_the_pretty_payload_when_expanded() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { JsonFixture { extra: Some(r#"{"state": "success"}"#.into()), open: true } }
        });
        assert!(html.contains("browse-json-full"), "{html}");
        assert!(
            html.contains("&#34;state&#34;: &#34;success&#34;"),
            "{html}"
        );
    }
}
