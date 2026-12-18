//! Pure DataTable state: sorting, row selection, column visibility and paging.
//!
//! The React UI gives these jobs to TanStack Table 9 and to the page's
//! `useRowSelection` hook. The algorithms below are ports of the code that
//! determines the observable behavior, so tests pin the same edge cases.
//!
//! Sources:
//! - `airflow-core/src/airflow/ui/src/components/DataTable/DataTable.tsx`
//! - `airflow-core/src/airflow/ui/src/components/DataTable/useRowSelection.tsx`
//! - `@tanstack/table-core@9.3.1` `rowSortingFeature.utils.ts`
//! - `@zag-js/pagination@1.31.1` `getRange` (Chakra's Pagination engine)
//! - `airflow-core/src/airflow/ui/src/constants/localStorage.ts`

use std::collections::{BTreeMap, BTreeSet};

use airflow_ui_api::{LocalStorage, Sort, storage::table_sort_key};
use serde::{Deserialize, Serialize};

pub use airflow_ui_api::column_visibility_key;

/// `fallback_page_limit`'s default when a page does not pass its own size.
pub const DEFAULT_PAGE_SIZE: usize = 50;

/// The next sorting state after a header click, matching TanStack's toggle.
///
/// `sortDescFirst` is `false` in `DataTable.tsx`, so a column starts ascending,
/// then descends, then leaves the sort. Shift-click participates in multi-sort
/// only when the table enables it and another column is already sorted; its
/// position in the list is preserved while its direction flips.
#[must_use]
pub fn next_sorting(
    sorting: &[Sort],
    column_id: &str,
    shift: bool,
    enable_multi_sort: bool,
) -> Vec<Sort> {
    let existing = sorting.iter().position(|sort| sort.id == column_id);
    let next_desc = match existing {
        None => Some(false),
        Some(index) if sorting[index].desc => None,
        Some(_) => Some(true),
    };
    let is_multi = !sorting.is_empty() && enable_multi_sort && shift;

    match (is_multi, existing, next_desc) {
        (true, Some(index), Some(desc)) => {
            let mut next = sorting.to_vec();
            next[index].desc = desc;
            next
        }
        (true, Some(index), None) => {
            let mut next = sorting.to_vec();
            next.remove(index);
            next
        }
        (true, None, Some(desc)) => {
            let mut next = sorting.to_vec();
            next.push(Sort {
                id: column_id.to_string(),
                desc,
            });
            next
        }
        (true, None, None) => sorting.to_vec(),
        (false, _, Some(desc)) => vec![Sort {
            id: column_id.to_string(),
            desc,
        }],
        (false, _, None) => Vec::new(),
    }
}

/// The position of `column_id` in a multi-sort, rendered as its 1-based index.
#[must_use]
pub fn sort_index(sorting: &[Sort], column_id: &str) -> Option<usize> {
    sorting.iter().position(|sort| sort.id == column_id)
}

/// The direction of `column_id`; `None` means unsorted.
#[must_use]
pub fn sort_desc(sorting: &[Sort], column_id: &str) -> Option<bool> {
    sorting
        .iter()
        .find(|sort| sort.id == column_id)
        .map(|sort| sort.desc)
}

/// Set or clear one row in a selection without touching other pages.
pub fn toggle_selected(selected: &mut BTreeSet<String>, row_id: &str, checked: bool) {
    if checked {
        selected.insert(row_id.to_string());
    } else {
        selected.remove(row_id);
    }
}

/// `useRowSelection.handleSelectAll`: only the rows currently on screen change.
pub fn select_all_rows(selected: &mut BTreeSet<String>, row_ids: &[String], checked: bool) {
    for row_id in row_ids {
        if checked {
            selected.insert(row_id.clone());
        } else {
            selected.remove(row_id);
        }
    }
}

/// `useRowSelection.allRowsSelected`: an empty table never counts as selected.
#[must_use]
pub fn all_rows_selected(selected: &BTreeSet<String>, row_ids: &[String]) -> bool {
    !row_ids.is_empty() && row_ids.iter().all(|row_id| selected.contains(row_id))
}

/// Stable, sorted keys for the page's bulk actions and the `on_selection_change`.
#[must_use]
pub fn selection_keys(selected: &BTreeSet<String>) -> Vec<String> {
    selected.iter().cloned().collect()
}

/// Selected rows retained across pages, keyed by the row id (`useRowSelection.tsx`).
///
/// The shared hook stores the item, not just its key, so bulk actions receive every selected
/// row even after paging; [`Self::selected_items`] refreshes rows visible on the current page.
#[derive(Clone, Debug)]
pub struct RetainedSelection<T> {
    items: Vec<(String, T)>,
}

impl<T> Default for RetainedSelection<T> {
    fn default() -> Self {
        Self { items: Vec::new() }
    }
}

impl<T: Clone> RetainedSelection<T> {
    /// An empty selection.
    pub fn new() -> Self {
        Self::default()
    }

    /// The selected row keys in retained order.
    pub fn keys(&self) -> Vec<String> {
        self.items.iter().map(|(key, _)| key.clone()).collect()
    }

    /// The number of selected rows across pages.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether nothing is selected.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Drops every retained row.
    pub fn clear(&mut self) {
        self.items.clear();
    }

    /// Drops the given keys (`deselectKeys`).
    pub fn deselect(&mut self, keys: &[String]) {
        self.items.retain(|(key, _)| !keys.contains(key));
    }

    /// Applies the table's next key set against the current page.
    ///
    /// Existing selections keep their retained order even when their row is not on this page;
    /// newly selected keys come from the current page in row order. Unknown keys are ignored.
    pub fn sync(&mut self, selected_keys: &[String], data: &[T], get_key: impl Fn(&T) -> String) {
        let selected: BTreeSet<&str> = selected_keys.iter().map(String::as_str).collect();
        let current: BTreeMap<String, &T> = data.iter().map(|item| (get_key(item), item)).collect();
        self.items
            .retain(|(key, _)| selected.contains(key.as_str()));
        for (key, item) in &mut self.items {
            if let Some(fresh) = current.get(key.as_str()) {
                *item = (*fresh).clone();
            }
        }
        for item in data {
            let key = get_key(item);
            if selected.contains(key.as_str()) && !self.items.iter().any(|(kept, _)| *kept == key) {
                self.items.push((key, item.clone()));
            }
        }
    }

    /// The selected rows, replacing entries visible on the current page with its fresh data.
    pub fn selected_items(&self, data: &[T], get_key: impl Fn(&T) -> String) -> Vec<T> {
        let current: BTreeMap<String, &T> = data.iter().map(|item| (get_key(item), item)).collect();
        self.items
            .iter()
            .map(|(key, item)| {
                current
                    .get(key)
                    .map_or_else(|| item.clone(), |fresh| (*fresh).clone())
            })
            .collect()
    }
}

/// Read the stored visibility object; malformed JSON behaves like an empty one.
#[must_use]
pub fn load_column_visibility(
    storage: &impl LocalStorage,
    model_name: &str,
) -> BTreeMap<String, bool> {
    storage
        .get(&column_visibility_key(model_name))
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default()
}

/// Write the visibility object exactly where `usehooks-ts` stores it.
pub fn store_column_visibility(
    storage: &mut impl LocalStorage,
    model_name: &str,
    visibility: &BTreeMap<String, bool>,
) {
    if let Ok(encoded) = serde_json::to_string(visibility) {
        storage.set(&column_visibility_key(model_name), &encoded);
    }
}

/// `buildColumnVisibility`: stored values win, then the page defaults, and
/// columns with hiding disabled always show. Unknown stored ids are dropped.
#[must_use]
pub fn merge_column_visibility(
    columns: &[(&str, bool)],
    initial: &BTreeMap<String, bool>,
    stored: &BTreeMap<String, bool>,
) -> BTreeMap<String, bool> {
    let mut merged = initial.clone();
    merged.extend(stored.iter().map(|(id, visible)| (id.clone(), *visible)));
    merged.retain(|id, _| {
        columns
            .iter()
            .any(|(column_id, hideable)| *column_id == id && *hideable)
    });
    merged
}

/// A missing entry means visible, like TanStack's `column.getIsVisible()`.
#[must_use]
pub fn is_column_visible(visibility: &BTreeMap<String, bool>, column_id: &str) -> bool {
    visibility.get(column_id).copied().unwrap_or(true)
}

/// `formatNumber`'s visible result for the default `en` locale.
///
/// The kit does not own the active locale; pages that need grouping separators
/// from another locale pass their own heading formatter.
#[must_use]
pub fn format_number(value: usize) -> String {
    let digits = value.to_string();
    let mut formatted = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            formatted.push(',');
        }
        formatted.push(digit);
    }
    formatted
}

/// Chakra/Ark `totalPages` from a count and a page size.
#[must_use]
pub fn total_pages(total: usize, page_size: usize) -> usize {
    if page_size == 0 {
        0
    } else {
        total.div_ceil(page_size)
    }
}

/// One item in the offset pagination range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageItem {
    /// A 1-based page number.
    Page(usize),
    /// The collapsed gap between two page runs.
    Ellipsis,
}

/// Port of Ark's `getRange` with the `siblingCount={1}` the DataTable passes.
///
/// It keeps the first and last page, one sibling on each side of the current
/// page, and collapses a two-page gap instead of showing an ellipsis.
#[must_use]
pub fn page_items(
    current: usize,
    pages: usize,
    sibling_count: usize,
    boundary_count: usize,
) -> Vec<PageItem> {
    if pages == 0 {
        return Vec::new();
    }
    if pages == 1 {
        return vec![PageItem::Page(1)];
    }

    let first = 1;
    let last = pages;
    let left_sibling = current.saturating_sub(sibling_count).max(first);
    let right_sibling = (current + sibling_count).min(last);
    let total_page_numbers = (sibling_count * 2 + 3 + boundary_count * 2).min(pages);
    if pages <= total_page_numbers {
        return (first..=last).map(PageItem::Page).collect();
    }

    let item_count = total_page_numbers - 1 - boundary_count;
    let show_left = left_sibling > first + boundary_count + 1
        && left_sibling.abs_diff(first) > boundary_count + 1;
    let show_right = right_sibling < last - boundary_count - 1
        && last.abs_diff(right_sibling) > boundary_count + 1;

    let mut items = Vec::new();
    if !show_left && show_right {
        items.extend((first..=item_count).map(PageItem::Page));
        items.push(PageItem::Ellipsis);
        items.extend((last - boundary_count + 1..=last).map(PageItem::Page));
    } else if show_left && !show_right {
        items.extend((first..=first + boundary_count - 1).map(PageItem::Page));
        items.push(PageItem::Ellipsis);
        items.extend((last - item_count + 1..=last).map(PageItem::Page));
    } else if show_left && show_right {
        items.extend((first..=first + boundary_count - 1).map(PageItem::Page));
        items.push(PageItem::Ellipsis);
        items.extend((left_sibling..=right_sibling).map(PageItem::Page));
        items.push(PageItem::Ellipsis);
        items.extend((last - boundary_count + 1..=last).map(PageItem::Page));
    } else {
        items.extend((first..=last).map(PageItem::Page));
    }

    for index in 0..items.len() {
        if items[index] != PageItem::Ellipsis {
            continue;
        }
        let previous = match items.get(index.wrapping_sub(1)) {
            Some(PageItem::Page(page)) => *page,
            _ => 0,
        };
        let next = match items.get(index + 1) {
            Some(PageItem::Page(page)) => *page,
            _ => last + 1,
        };
        if next - previous == 2 {
            items[index] = PageItem::Page(previous + 1);
        }
    }

    items
}

/// Cursor endpoints are the API's `next_cursor` / `previous_cursor` strings.
#[must_use]
pub fn has_cursor_pagination(next_cursor: Option<&str>, previous_cursor: Option<&str>) -> bool {
    next_cursor.is_some() || previous_cursor.is_some()
}

/// `DataTable.tsx:263-267`: offset paging only exists when a total is known,
/// there is no cursor, and either another page or a partial page is on screen.
#[must_use]
pub fn has_offset_pagination(
    total: Option<usize>,
    page_index: usize,
    row_count: usize,
    has_cursor: bool,
) -> bool {
    !has_cursor && total.is_some_and(|total| page_index != 0 || row_count != total)
}

/// A total that reaches `total_entries_limit` means "at least this many".
#[must_use]
pub fn is_capped(total: Option<usize>, total_entries_limit: Option<usize>) -> bool {
    matches!((total, total_entries_limit), (Some(total), Some(limit)) if total >= limit)
}

#[derive(Deserialize, Serialize)]
struct StoredSort {
    id: String,
    desc: bool,
}

/// `useTableURLState`'s localStorage default: `<page>-table-sort`.
#[must_use]
pub fn load_table_sorting(storage: &impl LocalStorage, page_name: &str) -> Vec<Sort> {
    storage
        .get(&table_sort_key(page_name))
        .and_then(|raw| serde_json::from_str::<Vec<StoredSort>>(&raw).ok())
        .map(|sorts| {
            sorts
                .into_iter()
                .map(|sort| Sort {
                    id: sort.id,
                    desc: sort.desc,
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Persist sorting in the same JSON shape `usehooks-ts` writes.
pub fn store_table_sorting(storage: &mut impl LocalStorage, page_name: &str, sorting: &[Sort]) {
    let stored: Vec<StoredSort> = sorting
        .iter()
        .map(|sort| StoredSort {
            id: sort.id.clone(),
            desc: sort.desc,
        })
        .collect();
    if let Ok(encoded) = serde_json::to_string(&stored) {
        storage.set(&table_sort_key(page_name), &encoded);
    }
}
