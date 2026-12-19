//! `DataTable`: table/card lists with sorting, paging, selection and expanding.
//!
//! Ported from `airflow-core/src/airflow/ui/src/components/DataTable/` at
//! `apache/airflow@3.4.0`. The React component delegates behavior to TanStack
//! Table 9; this port keeps the observable pieces pages rely on:
//!
//! - controlled URL state (`state` + `on_state_change`) for pagination, cursor
//!   and multi-sort, with the exact write rules from `searchParams.ts`;
//! - column visibility persisted per `modelName` under
//!   `dataTable:<modelName>:columnVisibility`;
//! - offset pagination when a total is known, cursor pagination when the API
//!   returns `next_cursor`/`previous_cursor`;
//! - row selection keyed by stable row ids, and expandable sub-rows that stay
//!   open across refetches because the open set lives on the component;
//! - skeleton mocks, card fallback, and the empty/error slots.
//!
//! Cells are supplied in column order as [`Element`]s, which keeps the table
//! independent of every page's response type. Hiding a column removes the cell
//! at the same index, so rows are built from the same column list as headers.

use std::collections::{BTreeMap, BTreeSet};

use airflow_ui_api::TableState;
use dioxus::prelude::*;

use crate::ButtonVariant;
use crate::icons_gen::{
    fi_align_justify, fi_chevron_down, fi_chevron_right, fi_grid, hi_chevron_left,
    hi_chevron_right, hi_mini_ellipsis_horizontal, lu_columns3, lucheck, ti_arrow_sorted_down,
    ti_arrow_sorted_up, ti_arrow_unsorted,
};

use super::model::{
    DEFAULT_PAGE_SIZE, all_rows_selected, format_number, has_cursor_pagination,
    has_offset_pagination, is_capped, is_column_visible, merge_column_visibility, next_sorting,
    page_items, select_all_rows, selection_keys, sort_desc, sort_index, toggle_selected,
    total_pages,
};

/// How a DataTable renders the records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TableDisplay {
    /// The dense, striped table (Airflow's list default).
    #[default]
    Table,
    /// One card per record; needs a card element on every row.
    Card,
}

impl TableDisplay {
    /// The `displayMode` value pages persist in their own settings.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Card => "card",
        }
    }
}

/// The labels DataTable renders outside a page's own columns.
///
/// Defaults are the English strings from the `components` and `common`
/// namespaces, so SSR fixtures are deterministic. The app passes translated
/// values when the i18n context is available.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableLabels {
    /// `components:sort`.
    pub sort: String,
    /// `components:sortedAscending`.
    pub sorted_ascending: String,
    /// `components:sortedDescending`.
    pub sorted_descending: String,
    /// `components:sortedUnsorted`.
    pub sorted_unsorted: String,
    /// `components:sortMultiColumnHint`.
    pub sort_multi_column_hint: String,
    /// `common:table.filterColumns`.
    pub filter_columns: String,
    /// `components:toggleCardView`.
    pub toggle_card_view: String,
    /// `components:toggleTableView`.
    pub toggle_table_view: String,
    /// The previous-page trigger's accessible label.
    pub previous_page: String,
    /// The next-page trigger's accessible label.
    pub next_page: String,
    /// The row checkbox's accessible label.
    pub select_row: String,
    /// The header checkbox's accessible label.
    pub select_all_rows: String,
    /// The row expander's accessible label when closed.
    pub expand_row: String,
    /// The row expander's accessible label when open.
    pub collapse_row: String,
    /// `common:noItemsFound`; `{{modelName}}` is replaced with the zero-count name.
    pub no_items_found: String,
}

impl Default for TableLabels {
    fn default() -> Self {
        Self {
            sort: "sort".to_string(),
            sorted_ascending: "sorted ascending".to_string(),
            sorted_descending: "sorted descending".to_string(),
            sorted_unsorted: "unsorted".to_string(),
            sort_multi_column_hint: "Shift-click to sort by multiple columns".to_string(),
            filter_columns: "Filter table columns".to_string(),
            toggle_card_view: "Show card view".to_string(),
            toggle_table_view: "Show table view".to_string(),
            previous_page: "Previous page".to_string(),
            next_page: "Next page".to_string(),
            select_row: "Select row".to_string(),
            select_all_rows: "Select all rows".to_string(),
            expand_row: "Expand row".to_string(),
            collapse_row: "Collapse row".to_string(),
            no_items_found: "No {{modelName}} found".to_string(),
        }
    }
}

/// One table column: a header cell plus the visibility/sort flags.
///
/// `sortable` corresponds to `enableSorting` and `hideable` to `enableHiding`
/// in a TanStack column definition. Selection and expander columns are added
/// by the component itself.
#[derive(Clone, Debug, PartialEq)]
pub struct DataTableColumn {
    /// Column id; this is the id sent in `sort` query parameters.
    pub id: String,
    /// Rendered header content.
    pub header: Element,
    /// Whether the header shows a sort toggle.
    pub sortable: bool,
    /// Whether the columns menu may hide it.
    pub hideable: bool,
    /// Replaces the default 16 px skeleton in this cell.
    pub skeleton: Option<Element>,
    /// Width of the default skeleton, matching `meta.skeletonWidth`.
    pub skeleton_width: Option<u32>,
}

impl DataTableColumn {
    /// A sortable, hideable column with a custom header element.
    pub fn new(id: impl Into<String>, header: Element) -> Self {
        Self {
            id: id.into(),
            header,
            sortable: true,
            hideable: true,
            skeleton: None,
            skeleton_width: None,
        }
    }

    /// A sortable, hideable column with a plain text header.
    pub fn text(id: impl Into<String>, text: impl Into<String>) -> Self {
        let text = text.into();
        Self::new(id, rsx! { "{text}" })
    }

    /// Mark the column as not sortable (`enableSorting: false`).
    #[must_use]
    pub fn not_sortable(mut self) -> Self {
        self.sortable = false;
        self
    }

    /// Hide the column from the menu (`enableHiding: false`).
    #[must_use]
    pub fn not_hideable(mut self) -> Self {
        self.hideable = false;
        self
    }

    /// Override the skeleton width in pixels.
    #[must_use]
    pub fn skeleton_width(mut self, width: u32) -> Self {
        self.skeleton_width = Some(width);
        self
    }

    /// Replace the default skeleton element.
    #[must_use]
    pub fn skeleton(mut self, skeleton: Element) -> Self {
        self.skeleton = Some(skeleton);
        self
    }
}

/// One record in the table: stable id, cells in column order, and optional
/// card/sub-row content.
#[derive(Clone, Debug, PartialEq)]
pub struct DataTableRow {
    /// Stable row id used for selection and the expanded set.
    pub id: String,
    /// Cells aligned with the columns passed to [`DataTable`]. Extra cells are
    /// ignored and missing cells render empty.
    pub cells: Vec<Element>,
    /// Card content for [`TableDisplay::Card`]; without it the table falls back
    /// to the table layout.
    pub card: Option<Element>,
    /// Full-width content rendered under the row while it is expanded.
    pub sub_row: Option<Element>,
}

impl DataTableRow {
    /// A row with its cells in column order.
    pub fn new(id: impl Into<String>, cells: Vec<Element>) -> Self {
        Self {
            id: id.into(),
            cells,
            card: None,
            sub_row: None,
        }
    }

    /// Attach the card rendering used by [`TableDisplay::Card`].
    #[must_use]
    pub fn with_card(mut self, card: Element) -> Self {
        self.card = Some(card);
        self
    }

    /// Attach the content shown while the row is expanded.
    #[must_use]
    pub fn with_sub_row(mut self, sub_row: Element) -> Self {
        self.sub_row = Some(sub_row);
        self
    }
}

/// A controlled Airflow DataTable.
///
/// `state` and `on_state_change` drive the URL-backed slices exactly like
/// `initialState` and `onStateChange` upstream; `TableUrlState` reads and
/// writes those slices. One page may omit `on_state_change` for a static
/// fixture, in which case the header and pager only render the supplied state.
#[component]
pub fn DataTable(
    columns: Vec<DataTableColumn>,
    rows: Vec<DataTableRow>,
    /// Human-readable model name already localized by the page.
    model_name: String,
    /// The model key used for the persisted column visibility (`dataTable:<key>:...`). Defaults to
    /// `model_name`; pages whose display name is translated pass the reference key here.
    #[props(default)]
    storage_model_name: Option<String>,
    /// Localized model name for a specific count (plural rules live in i18n).
    #[props(default)]
    model_name_for_count: Option<Callback<usize, String>>,
    /// Localized plural used when the API returns no total.
    #[props(default)]
    model_name_no_count: Option<String>,
    #[props(default)] display_mode: TableDisplay,
    #[props(default)] state: Option<TableState>,
    #[props(default)] on_state_change: Option<EventHandler<TableState>>,
    #[props(default)] next_cursor: Option<String>,
    #[props(default)] previous_cursor: Option<String>,
    #[props(default)] total: Option<usize>,
    #[props(default)] total_entries_limit: Option<usize>,
    #[props(default)] is_loading: bool,
    #[props(default = 10)] skeleton_count: usize,
    #[props(default)] error_message: Option<Element>,
    #[props(default)] no_rows_message: Option<Element>,
    #[props(default)] hide_row_count_heading: bool,
    #[props(default)] heading_extra: Option<Element>,
    #[props(default)] filter_actions: Option<Element>,
    #[props(default)] presentation_actions: Option<Element>,
    #[props(default)] primary_actions: Option<Element>,
    #[props(default)] enable_multi_sort: bool,
    #[props(default)] show_columns_menu: Option<bool>,
    #[props(default)] show_display_toggle: bool,
    #[props(default)] on_display_toggle_change: Option<EventHandler<TableDisplay>>,
    /// Render the leading selection checkbox column.
    #[props(default)]
    selectable: bool,
    /// Selected row ids; controlled by the page's bulk-action state.
    #[props(default)]
    selected_rows: Vec<String>,
    #[props(default)] on_selection_change: Option<EventHandler<Vec<String>>>,
    /// Render the leading row expander column.
    #[props(default)]
    expandable: bool,
    /// Render the expander as the last column under this header instead of a leading blank one.
    /// Off by default, so pages that already pair with the reference keep their exact layout.
    #[props(default)]
    expander_header: Option<String>,
    /// The trailing expander cell's `data-testid`, when the reference names the column cell.
    #[props(default)]
    expander_test_id: Option<String>,
    /// Rows open on first render; the open set then lives in the component.
    #[props(default)]
    initially_expanded: Vec<String>,
    /// Page defaults merged under the persisted visibility.
    #[props(default)]
    initial_column_visibility: BTreeMap<String, bool>,
    /// Skeleton used while card mode loads; defaults to an 80 px block.
    #[props(default)]
    card_skeleton: Option<Element>,
    #[props(default)] labels: TableLabels,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    let state_value = state.unwrap_or_else(default_table_state);
    let labels = labels;

    let visibility_defaults: Vec<(&str, bool)> = columns
        .iter()
        .map(|column| (column.id.as_str(), column.hideable))
        .collect();
    let initial_visibility = merge_column_visibility(
        &visibility_defaults,
        &initial_column_visibility,
        &BTreeMap::new(),
    );
    let mut visibility = use_signal(|| initial_visibility);
    let mut columns_menu_open = use_signal(|| false);
    let mut expanded = use_signal(|| {
        initially_expanded
            .iter()
            .cloned()
            .collect::<BTreeSet<String>>()
    });

    let storage_model = storage_model_name.unwrap_or_else(|| model_name.clone());
    let effect_model = storage_model.clone();
    let effect_columns = columns.clone();
    let effect_initial = initial_column_visibility.clone();
    use_effect(move || {
        if let Some(next) =
            stored_column_visibility(&effect_model, &effect_columns, &effect_initial)
            && *visibility.peek() != next
        {
            visibility.set(next);
        }
    });

    let persist_model = storage_model;
    let toggle_column = EventHandler::new(move |(column_id, checked): (String, bool)| {
        let mut next = (*visibility.read()).clone();
        next.insert(column_id, checked);
        visibility.set(next.clone());
        persist_column_visibility(&persist_model, &next);
    });

    let visibility_now = (*visibility.read()).clone();
    let visible_columns: Vec<(usize, DataTableColumn)> = columns
        .iter()
        .enumerate()
        .filter(|(_, column)| is_column_visible(&visibility_now, &column.id))
        .map(|(index, column)| (index, column.clone()))
        .collect();
    let visible_flat_count =
        visible_columns.len() + usize::from(selectable) + usize::from(expandable);
    let inline_expander = expandable && expander_header.is_some();
    let leading_expander = expandable && !inline_expander;
    let render_card = display_mode == TableDisplay::Card
        && (rows.is_empty() || rows.iter().all(|row| row.card.is_some()));
    let render_columns_menu = !render_card
        && show_columns_menu
            .unwrap_or(columns.len() + usize::from(selectable) + usize::from(expandable) > 5)
        && columns.iter().any(|column| column.hideable);

    let on_state_change = on_state_change;
    let change_state = EventHandler::new(move |next: TableState| {
        if let Some(handler) = on_state_change {
            handler.call(next);
        }
    });
    let selected: BTreeSet<String> = selected_rows.iter().cloned().collect();
    let on_selection_change = on_selection_change;
    let change_selection = EventHandler::new(move |next: BTreeSet<String>| {
        if let Some(handler) = on_selection_change {
            handler.call(selection_keys(&next));
        }
    });

    let row_ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    let count_total = total.filter(|_| !is_loading);
    let heading_text = if let Some(count) = count_total {
        let name = model_name_for_count
            .map(|formatter| formatter.call(count))
            .unwrap_or_else(|| model_name.clone());
        format!(
            "{}{} {}",
            format_number(count),
            if is_capped(total, total_entries_limit) {
                "+"
            } else {
                ""
            },
            name
        )
    } else {
        model_name_no_count
            .clone()
            .unwrap_or_else(|| model_name.clone())
    };
    let no_rows_node = no_rows_message.unwrap_or_else(|| {
        let model = model_name_for_count
            .map(|formatter| formatter.call(0))
            .unwrap_or_else(|| model_name.clone());
        let text = labels.no_items_found.replace("{{modelName}}", &model);
        rsx! { "{text}" }
    });

    let mut header_cells: Vec<Element> = Vec::new();
    if selectable {
        let selected_for_header = selected.clone();
        let row_ids_for_header = row_ids.clone();
        let checked = all_rows_selected(&selected, &row_ids);
        header_cells.push(rsx! {
            th { class: "airflow-table-select", scope: "col",
                {table_checkbox(
                    checked,
                    rows.is_empty(),
                    &labels.select_all_rows,
                    move |checked| {
                        let mut next = selected_for_header.clone();
                        select_all_rows(&mut next, &row_ids_for_header, checked);
                        change_selection.call(next);
                    },
                    None,
                )}
            }
        });
    }
    if leading_expander {
        header_cells.push(rsx! {
            th { class: "airflow-table-expand", scope: "col",
                span { class: "airflow-visually-hidden", "{labels.expand_row}" }
            }
        });
    }
    for (_, column) in &visible_columns {
        let header = column.header.clone();
        if !column.sortable {
            header_cells.push(rsx! {
                // The React `Table.ColumnHeader` has no test id; adding one here would create a
                // selector in the Rust capture that the parity gate cannot pair with React.
                th {
                    class: "airflow-table-header-cell",
                    scope: "col",
                    {header}
                }
            });
            continue;
        }

        let direction = sort_desc(&state_value.sorting, &column.id);
        let (icon, icon_label, sorted_class) = match direction {
            Some(true) => (
                ti_arrow_sorted_down(Some(12)),
                labels.sorted_descending.clone(),
                " airflow-table-sort--sorted",
            ),
            Some(false) => (
                ti_arrow_sorted_up(Some(12)),
                labels.sorted_ascending.clone(),
                " airflow-table-sort--sorted",
            ),
            None => (
                ti_arrow_unsorted(Some(12)),
                labels.sorted_unsorted.clone(),
                "",
            ),
        };
        let index = sort_index(&state_value.sorting, &column.id);
        let show_index = state_value.sorting.len() > 1 && index.is_some();
        let sort_state = state_value.clone();
        let column_id = column.id.clone();
        let title = enable_multi_sort.then(|| labels.sort_multi_column_hint.clone());
        let aria_label = labels.sort.clone();
        header_cells.push(rsx! {
            th {
                class: "airflow-table-header-cell",
                scope: "col",
                button {
                    r#type: "button",
                    class: format!("airflow-button airflow-button--plain airflow-button--sm airflow-table-sort{sorted_class}"),
                    aria_label,
                    title,
                    onclick: move |event: MouseEvent| {
                        let mut next = sort_state.clone();
                        next.sorting = next_sorting(
                            &next.sorting,
                            &column_id,
                            event.modifiers().shift(),
                            enable_multi_sort,
                        );
                        change_state.call(next);
                    },
                    {header}
                    span {
                        class: "airflow-table-sort-icon",
                        role: "img",
                        aria_label: icon_label,
                        {icon}
                    }
                    if show_index {
                        span {
                            class: "airflow-table-sort-index",
                            "data-testid": format!("sort-index-{}", column.id),
                            "{index.unwrap() + 1}"
                        }
                    }
                }
            }
        });
    }
    if inline_expander {
        let header = expander_header.clone().unwrap_or_default();
        header_cells.push(rsx! {
            th { class: "airflow-table-expand airflow-table-expand--inline", scope: "col", "{header}" }
        });
    }

    let visible_colspan = visible_columns.len() + usize::from(selectable) + usize::from(expandable);
    let mut body_rows: Vec<Element> = Vec::new();
    if is_loading {
        for row_index in 0..skeleton_count {
            let mut cells: Vec<Element> = Vec::new();
            if selectable {
                cells.push(rsx! {
                    td { class: "airflow-table-select", "data-testid": "table-cell-select",
                        span { class: "airflow-skeleton", "data-testid": "skeleton", style: "height:16px;width:10px" }
                    }
                });
            }
            if leading_expander {
                cells.push(rsx! {
                    td { class: "airflow-table-expand",
                        span { class: "airflow-skeleton", "data-testid": "skeleton", style: "height:16px;width:10px" }
                    }
                });
            }
            for (_, column) in &visible_columns {
                cells.push(rsx! {
                    td { "data-testid": format!("table-cell-{}", column.id),
                        {cell_skeleton(column)}
                    }
                });
            }
            if inline_expander {
                cells.push(rsx! {
                    td { class: "airflow-table-expand airflow-table-expand--inline",
                        span { class: "airflow-skeleton", "data-testid": "skeleton", style: "height:16px;width:10px" }
                    }
                });
            }
            body_rows.push(rsx! {
                tr { key: "skeleton-{row_index}", {cells.into_iter()} }
            });
        }
    } else if rows.is_empty() {
        body_rows.push(rsx! {
            tr { "data-testid": "table-no-rows",
                td { colspan: visible_colspan.to_string(), class: "airflow-table-empty", {no_rows_node.clone()} }
            }
        });
    } else {
        for row in &rows {
            let is_expanded = expanded.read().contains(&row.id);
            let mut cells: Vec<Element> = Vec::new();
            if selectable {
                let row_id = row.id.clone();
                let selected_for_row = selected.clone();
                let aria_label = format!("{} {}", labels.select_row, row.id);
                cells.push(rsx! {
                    td { class: "airflow-table-select", "data-testid": "table-cell-select",
                        {table_checkbox(
                            selected.contains(&row.id),
                            false,
                            &aria_label,
                            move |checked| {
                                let mut next = selected_for_row.clone();
                                toggle_selected(&mut next, &row_id, checked);
                                change_selection.call(next);
                            },
                            None,
                        )}
                    }
                });
            }
            if leading_expander {
                let row_id = row.id.clone();
                let aria_label = if is_expanded {
                    labels.collapse_row.clone()
                } else {
                    labels.expand_row.clone()
                };
                cells.push(rsx! {
                    td { class: "airflow-table-expand",
                        button {
                            r#type: "button",
                            class: "airflow-button airflow-button--ghost airflow-button--xs airflow-icon-button",
                            aria_label: aria_label.clone(),
                            title: aria_label,
                            aria_expanded: if is_expanded { "true" } else { "false" },
                            "data-testid": format!("expand-{}", row.id),
                            onclick: move |_| {
                                let mut next = (*expanded.read()).clone();
                                if !next.remove(&row_id) {
                                    next.insert(row_id.clone());
                                }
                                expanded.set(next);
                            },
                            {if is_expanded {
                                fi_chevron_down(Some(16))
                            } else {
                                fi_chevron_right(Some(16))
                            }}
                        }
                    }
                });
            }
            for (index, column) in &visible_columns {
                let content = row.cells.get(*index).cloned().unwrap_or_else(|| rsx! {});
                cells.push(rsx! {
                    td { "data-testid": format!("table-cell-{}", column.id), {content} }
                });
            }
            if inline_expander {
                let row_id = row.id.clone();
                let label = expander_header.clone().unwrap_or_default();
                cells.push(rsx! {
                    td { class: "airflow-table-expand airflow-table-expand--inline", "data-testid": expander_test_id.clone(),
                        button {
                            r#type: "button",
                            class: "airflow-button airflow-button--ghost airflow-button--xs",
                            aria_label: label.clone(),
                            aria_expanded: if is_expanded { "true" } else { "false" },
                            onclick: move |_| {
                                let mut next = (*expanded.read()).clone();
                                if !next.remove(&row_id) {
                                    next.insert(row_id.clone());
                                }
                                expanded.set(next);
                            },
                            {if is_expanded {
                                fi_chevron_down(Some(14))
                            } else {
                                fi_chevron_right(Some(14))
                            }}
                            span { "{label}" }
                        }
                    }
                });
            }
            body_rows.push(rsx! {
                tr { key: "{row.id}", class: "airflow-table-row", {cells.into_iter()} }
            });
            if is_expanded && let Some(sub_row) = &row.sub_row {
                body_rows.push(rsx! {
                    tr { key: "sub-{row.id}", "data-testid": "table-sub-row", class: "airflow-table-sub-row",
                        td { colspan: visible_colspan.to_string(), {sub_row.clone()} }
                    }
                });
            }
        }
    }

    let cursor_pagination =
        has_cursor_pagination(next_cursor.as_deref(), previous_cursor.as_deref());
    let offset_pagination =
        has_offset_pagination(total, state_value.page_index, rows.len(), cursor_pagination);

    let mut offset_items: Vec<Element> = Vec::new();
    if offset_pagination {
        let page_count = total_pages(total.unwrap_or_default(), state_value.page_size);
        let current = state_value.page_index + 1;
        for item in page_items(current, page_count, 1, 1) {
            match item {
                super::model::PageItem::Page(page) => {
                    let is_current = page == current;
                    let page_state = state_value.clone();
                    offset_items.push(rsx! {
                        button {
                            r#type: "button",
                            class: format!(
                                "airflow-button airflow-button--{} airflow-button--sm airflow-pagination-item",
                                if is_current { "outline" } else { "ghost" }
                            ),
                            "data-testid": format!("page-{page}"),
                            aria_current: is_current.then_some("page"),
                            onclick: move |_| {
                                let mut next = page_state.clone();
                                next.page_index = page.saturating_sub(1);
                                change_state.call(next);
                            },
                            "{format_number(page)}"
                        }
                    });
                }
                super::model::PageItem::Ellipsis => {
                    offset_items.push(rsx! {
                        span {
                            class: "airflow-button airflow-button--plain airflow-button--sm airflow-pagination-ellipsis",
                            aria_hidden: "true",
                            {hi_mini_ellipsis_horizontal(Some(16))}
                        }
                    });
                }
            }
        }
    }

    let mut menu_items: Vec<Element> = Vec::new();
    if render_columns_menu {
        for column in columns.iter().filter(|column| column.hideable) {
            let checked = is_column_visible(&visibility_now, &column.id);
            menu_items.push(column_menu_item(
                &column.id,
                column.header.clone(),
                checked,
                checked && visible_flat_count < 2,
                format!("{} {}", labels.filter_columns, column.id),
                toggle_column,
            ));
        }
    }

    let mut card_items: Vec<Element> = Vec::new();
    if render_card {
        if is_loading {
            for index in 0..skeleton_count {
                let skeleton = card_skeleton.clone().unwrap_or_else(|| {
                    rsx! {
                        div { class: "airflow-skeleton airflow-skeleton--card", "data-testid": "skeleton" }
                    }
                });
                card_items.push(rsx! {
                    div { key: "card-skeleton-{index}", class: "airflow-card", {skeleton} }
                });
            }
        } else {
            for row in &rows {
                card_items.push(rsx! {
                    div { key: "{row.id}", class: "airflow-card", {row.card.clone().unwrap_or_else(|| rsx! {})} }
                });
            }
        }
    }

    let display_toggle = show_display_toggle && on_display_toggle_change.is_some();
    let render_header_row = !hide_row_count_heading
        || heading_extra.is_some()
        || presentation_actions.is_some()
        || filter_actions.is_some()
        || primary_actions.is_some()
        || render_columns_menu
        || display_toggle;

    rsx! {
        div { class: "airflow-data-table", ..attributes,
            if render_header_row {
                div { class: "airflow-data-table-header", "data-testid": "data-table-header",
                    div { class: "airflow-data-table-header-main",
                        if !hide_row_count_heading || heading_extra.is_some() {
                            div { class: "airflow-data-table-heading-row",
                                if !hide_row_count_heading {
                                    h2 { class: "airflow-data-table-heading", "{heading_text}" }
                                }
                                if let Some(extra) = heading_extra.clone() {
                                    {extra}
                                }
                            }
                        }
                        if let Some(filters) = filter_actions.clone() {
                            div { class: "airflow-data-table-filters", {filters} }
                        }
                    }
                    div { class: "airflow-data-table-header-actions",
                        if let Some(primary) = primary_actions.clone() {
                            div { class: "airflow-data-table-primary-actions", {primary} }
                        }
                        div { class: "airflow-data-table-actions",
                            if let Some(presentation) = presentation_actions.clone() {
                                {presentation}
                            }
                            if render_columns_menu {
                                // A controlled popover: the React Menu content is not mounted
                                // while closed, so hiding it here keeps the DOM and the body
                                // text identical (and avoids duplicate header labels).
                                div { class: "airflow-menu-root",
                                    button {
                                        r#type: "button",
                                        class: "airflow-button airflow-button--outline airflow-button--sm airflow-icon-button",
                                        aria_label: labels.filter_columns.clone(),
                                        aria_haspopup: "true",
                                        aria_expanded: columns_menu_open(),
                                        title: labels.filter_columns.clone(),
                                        onclick: move |_| columns_menu_open.toggle(),
                                        {lu_columns3(Some(14))}
                                    }
                                    if columns_menu_open() {
                                        div {
                                            class: "airflow-menu-content",
                                            role: "group",
                                            aria_label: labels.filter_columns.clone(),
                                            {menu_items.into_iter()}
                                        }
                                    }
                                }
                            }
                            if display_toggle {
                                div { class: "airflow-button-group",
                                    button {
                                        r#type: "button",
                                        class: format!(
                                            "airflow-button airflow-button--{} airflow-button--sm airflow-icon-button",
                                            if render_card { "solid" } else { "outline" }
                                        ),
                                        aria_label: labels.toggle_card_view.clone(),
                                        title: labels.toggle_card_view.clone(),
                                        onclick: move |_| {
                                            if let Some(handler) = on_display_toggle_change {
                                                handler.call(TableDisplay::Card);
                                            }
                                        },
                                        {fi_grid(Some(16))}
                                    }
                                    button {
                                        r#type: "button",
                                        class: format!(
                                            "airflow-button airflow-button--{} airflow-button--sm airflow-icon-button",
                                            if render_card { "outline" } else { "solid" }
                                        ),
                                        aria_label: labels.toggle_table_view.clone(),
                                        title: labels.toggle_table_view.clone(),
                                        onclick: move |_| {
                                            if let Some(handler) = on_display_toggle_change {
                                                handler.call(TableDisplay::Table);
                                            }
                                        },
                                        {fi_align_justify(Some(16))}
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if let Some(error) = error_message.clone() {
                {error}
            }
            div { class: "airflow-data-table-scroll",
                if render_card {
                    if !is_loading && rows.is_empty() {
                        div { class: "airflow-card-no-rows", "data-testid": "card-no-rows", {no_rows_node.clone()} }
                    } else {
                        div { class: "airflow-card-list", "data-testid": "card-list",
                            {card_items.into_iter()}
                        }
                    }
                } else {
                    table { class: "airflow-table airflow-table--sm airflow-table--striped airflow-table--line", "data-testid": "table-list",
                        thead { class: "airflow-table-header",
                            tr { {header_cells.into_iter()} }
                        }
                        tbody { {body_rows.into_iter()} }
                    }
                }
            }
            if offset_pagination {
                div { class: "airflow-pagination", role: "navigation", aria_label: "pagination",
                    {table_icon_button(
                        &labels.previous_page,
                        ButtonVariant::Ghost,
                        state_value.page_index == 0,
                        Some("prev".to_string()),
                        {
                            let pager_state = state_value.clone();
                            EventHandler::new(move |_| {
                                let mut next = pager_state.clone();
                                next.page_index = next.page_index.saturating_sub(1);
                                change_state.call(next);
                            })
                        },
                        hi_chevron_left(Some(16)),
                    )}
                    {offset_items.into_iter()}
                    {table_icon_button(
                        &labels.next_page,
                        ButtonVariant::Ghost,
                        state_value.page_index + 1 >= total_pages(total.unwrap_or_default(), state_value.page_size),
                        Some("next".to_string()),
                        {
                            let pager_state = state_value.clone();
                            EventHandler::new(move |_| {
                                let mut next = pager_state.clone();
                                next.page_index += 1;
                                change_state.call(next);
                            })
                        },
                        hi_chevron_right(Some(16)),
                    )}
                }
            }
            if cursor_pagination {
                div { class: "airflow-pagination airflow-pagination--cursor", role: "navigation", aria_label: "pagination",
                    {table_icon_button(
                        &labels.previous_page,
                        ButtonVariant::Ghost,
                        previous_cursor.is_none(),
                        Some("prev".to_string()),
                        {
                            let pager_state = state_value.clone();
                            let cursor = previous_cursor.clone();
                            EventHandler::new(move |_| {
                                if let Some(cursor) = &cursor {
                                    let mut next = pager_state.clone();
                                    next.cursor = Some(cursor.clone());
                                    change_state.call(next);
                                }
                            })
                        },
                        hi_chevron_left(Some(16)),
                    )}
                    {table_icon_button(
                        &labels.next_page,
                        ButtonVariant::Ghost,
                        next_cursor.is_none(),
                        Some("next".to_string()),
                        {
                            let pager_state = state_value.clone();
                            let cursor = next_cursor.clone();
                            EventHandler::new(move |_| {
                                if let Some(cursor) = &cursor {
                                    let mut next = pager_state.clone();
                                    next.cursor = Some(cursor.clone());
                                    change_state.call(next);
                                }
                            })
                        },
                        hi_chevron_right(Some(16)),
                    )}
                }
            }
        }
    }
}

fn default_table_state() -> TableState {
    TableState {
        page_index: 0,
        page_size: DEFAULT_PAGE_SIZE,
        cursor: None,
        sorting: Vec::new(),
    }
}

fn cell_skeleton(column: &DataTableColumn) -> Element {
    if let Some(custom) = &column.skeleton {
        return custom.clone();
    }
    let width = column.skeleton_width.unwrap_or(200);
    rsx! {
        span { class: "airflow-skeleton", "data-testid": "skeleton", style: "height:16px;width:{width}px" }
    }
}

fn table_checkbox(
    checked: bool,
    disabled: bool,
    aria_label: &str,
    on_change: impl FnMut(bool) + 'static,
    label: Option<Element>,
) -> Element {
    let mut on_change = on_change;
    let class = if disabled {
        "airflow-checkbox airflow-checkbox--xs airflow-checkbox--disabled"
    } else {
        "airflow-checkbox airflow-checkbox--xs"
    };
    rsx! {
        label { class,
            input {
                r#type: "checkbox",
                class: "airflow-checkbox-input",
                checked,
                disabled,
                aria_label: aria_label.to_string(),
                onchange: move |event: FormEvent| on_change(event.checked()),
            }
            span { class: "airflow-checkbox-control", aria_hidden: "true", {lucheck(Some(12))} }
            if let Some(label) = label {
                span { class: "airflow-checkbox-label", {label} }
            }
        }
    }
}

fn column_menu_item(
    column_id: &str,
    header: Element,
    checked: bool,
    disabled: bool,
    aria_label: String,
    on_toggle: EventHandler<(String, bool)>,
) -> Element {
    let column_id = column_id.to_string();
    let class = if disabled {
        "airflow-checkbox airflow-menu-item airflow-checkbox--disabled"
    } else {
        "airflow-checkbox airflow-menu-item"
    };
    // The React `FilterMenuButton` items have no test id; one here would only exist in the Rust
    // capture and break the parity selector pairing.
    rsx! {
        label { class,
            input {
                r#type: "checkbox",
                class: "airflow-checkbox-input",
                checked,
                disabled,
                aria_label,
                onchange: move |event: FormEvent| on_toggle.call((column_id.clone(), event.checked())),
            }
            span { class: "airflow-checkbox-control", aria_hidden: "true", {lucheck(Some(12))} }
            span { class: "airflow-checkbox-label", {header} }
        }
    }
}

fn table_icon_button(
    label: &str,
    variant: ButtonVariant,
    disabled: bool,
    test_id: Option<String>,
    onclick: EventHandler<MouseEvent>,
    icon: Element,
) -> Element {
    rsx! {
        button {
            r#type: "button",
            class: format!(
                "airflow-button airflow-button--{} airflow-button--sm airflow-icon-button",
                variant.as_str()
            ),
            aria_label: label.to_string(),
            disabled,
            "data-testid": test_id,
            onclick: move |event| onclick.call(event),
            {icon}
        }
    }
}

#[cfg(target_arch = "wasm32")]
fn browser_storage() -> impl airflow_ui_api::LocalStorage {
    struct BrowserStorage;

    impl airflow_ui_api::LocalStorage for BrowserStorage {
        fn get(&self, key: &str) -> Option<String> {
            web_sys::window()?
                .local_storage()
                .ok()
                .flatten()?
                .get_item(key)
                .ok()
                .flatten()
        }

        fn set(&mut self, key: &str, value: &str) {
            if let Some(storage) =
                web_sys::window().and_then(|window| window.local_storage().ok().flatten())
            {
                let _ = storage.set_item(key, value);
            }
        }

        fn remove(&mut self, key: &str) {
            if let Some(storage) =
                web_sys::window().and_then(|window| window.local_storage().ok().flatten())
            {
                let _ = storage.remove_item(key);
            }
        }
    }

    BrowserStorage
}

#[cfg(target_arch = "wasm32")]
fn stored_column_visibility(
    model_name: &str,
    columns: &[DataTableColumn],
    initial: &BTreeMap<String, bool>,
) -> Option<BTreeMap<String, bool>> {
    let stored = super::model::load_column_visibility(&browser_storage(), model_name);
    if stored.is_empty() {
        return None;
    }
    let defaults: Vec<(&str, bool)> = columns
        .iter()
        .map(|column| (column.id.as_str(), column.hideable))
        .collect();
    Some(merge_column_visibility(&defaults, initial, &stored))
}

#[cfg(not(target_arch = "wasm32"))]
fn stored_column_visibility(
    _model_name: &str,
    _columns: &[DataTableColumn],
    _initial: &BTreeMap<String, bool>,
) -> Option<BTreeMap<String, bool>> {
    None
}

#[cfg(target_arch = "wasm32")]
fn persist_column_visibility(model_name: &str, visibility: &BTreeMap<String, bool>) {
    super::model::store_column_visibility(&mut browser_storage(), model_name, visibility);
}

#[cfg(not(target_arch = "wasm32"))]
fn persist_column_visibility(_model_name: &str, _visibility: &BTreeMap<String, bool>) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[component]
    fn ItemProbe() -> Element {
        column_menu_item(
            "owner",
            rsx! { "Owner" },
            true,
            false,
            "Filter table columns owner".to_string(),
            EventHandler::new(|_| {}),
        )
    }

    #[test]
    fn a_column_menu_item_renders_its_label_and_state() {
        let html = dioxus_ssr::render_element(rsx! { ItemProbe {} });
        assert!(html.contains("Owner"), "{html}");
        assert!(
            html.contains(r#"aria-label="Filter table columns owner""#),
            "{html}"
        );
        assert!(html.contains("checked"), "{html}");
    }
}
