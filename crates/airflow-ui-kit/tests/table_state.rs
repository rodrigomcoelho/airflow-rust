//! Unit tests for the pure DataTable state engine and URL synchronization.

use std::collections::{BTreeMap, BTreeSet};

use airflow_ui_api::{
    LocalStorage, MemoryStorage, QueryKey, QueryParams, Sort, TableDefaults, TableState,
};
use airflow_ui_kit::{
    PageItem, RetainedSelection, TableUrlState, all_rows_selected, column_visibility_key,
    format_number, has_cursor_pagination, has_offset_pagination, is_capped, is_column_visible,
    load_column_visibility, load_table_sorting, merge_column_visibility, next_sorting, page_items,
    select_all_rows, selection_keys, sort_desc, sort_index, store_column_visibility,
    store_table_sorting, toggle_selected, total_pages,
};

fn sort(id: &str, desc: bool) -> Sort {
    Sort {
        id: id.to_string(),
        desc,
    }
}

#[test]
fn sorting_cycles_asc_desc_none_like_tanstack() {
    let mut sorting = next_sorting(&[], "name", false, true);
    assert_eq!(sorting, [sort("name", false)]);

    sorting = next_sorting(&sorting, "name", false, true);
    assert_eq!(sorting, [sort("name", true)]);

    sorting = next_sorting(&sorting, "name", false, true);
    assert!(sorting.is_empty());
}

#[test]
fn shift_click_appends_and_flips_without_moving_the_index() {
    let sorting = vec![sort("name", false)];
    let sorting = next_sorting(&sorting, "owner", true, true);
    assert_eq!(sorting, [sort("name", false), sort("owner", false)]);
    assert_eq!(sort_index(&sorting, "owner"), Some(1));

    let sorting = next_sorting(&sorting, "owner", true, true);
    assert_eq!(sorting, [sort("name", false), sort("owner", true)]);

    let sorting = next_sorting(&sorting, "owner", true, true);
    assert_eq!(sorting, [sort("name", false)]);
}

#[test]
fn shift_click_adds_a_second_sort_to_a_single_sort() {
    // `isMultiMode` only needs a non-empty sorting list, not two entries.
    let sorting = next_sorting(&[sort("name", true)], "owner", true, true);
    assert_eq!(sorting, [sort("name", true), sort("owner", false)]);
}

#[test]
fn shift_is_ignored_when_multi_sort_is_disabled() {
    let sorting = next_sorting(&[sort("name", false)], "owner", true, false);
    assert_eq!(sorting, [sort("owner", false)]);
}

#[test]
fn sort_helpers_report_index_and_direction() {
    let sorting = vec![sort("name", false), sort("owner", true)];
    assert_eq!(sort_index(&sorting, "owner"), Some(1));
    assert_eq!(sort_index(&sorting, "missing"), None);
    assert_eq!(sort_desc(&sorting, "name"), Some(false));
    assert_eq!(sort_desc(&sorting, "owner"), Some(true));
    assert_eq!(sort_desc(&sorting, "missing"), None);
}

#[test]
fn selection_only_changes_keys_that_are_passed_in() {
    let mut selected = BTreeSet::new();
    toggle_selected(&mut selected, "a", true);
    toggle_selected(&mut selected, "b", true);
    assert_eq!(selection_keys(&selected), ["a", "b"]);

    select_all_rows(&mut selected, &["b".to_string(), "c".to_string()], true);
    assert_eq!(selection_keys(&selected), ["a", "b", "c"]);

    select_all_rows(&mut selected, &["b".to_string(), "c".to_string()], false);
    assert_eq!(selection_keys(&selected), ["a"]);

    toggle_selected(&mut selected, "a", false);
    assert!(selected.is_empty());
}

#[derive(Clone, Debug, PartialEq)]
struct SelectionItem {
    id: &'static str,
    state: &'static str,
}

fn selection_key(item: &SelectionItem) -> String {
    item.id.to_string()
}

#[test]
fn retained_selection_keeps_rows_from_previous_pages() {
    let first = SelectionItem {
        id: "first",
        state: "queued",
    };
    let second = SelectionItem {
        id: "second",
        state: "success",
    };
    let first_page = std::slice::from_ref(&first);
    let second_page = std::slice::from_ref(&second);
    let mut selection = RetainedSelection::<SelectionItem>::new();
    selection.sync(&[first.id.to_string()], first_page, selection_key);
    selection.sync(
        &[first.id.to_string(), second.id.to_string()],
        second_page,
        selection_key,
    );
    assert_eq!(
        selection.selected_items(second_page, selection_key),
        vec![first.clone(), second.clone()]
    );

    selection.sync(&[first.id.to_string()], second_page, selection_key);
    assert_eq!(
        selection.selected_items(second_page, selection_key),
        vec![first.clone()]
    );
}

#[test]
fn retained_selection_removes_items_with_deselect_and_clear() {
    let first = SelectionItem {
        id: "first",
        state: "queued",
    };
    let second = SelectionItem {
        id: "second",
        state: "success",
    };
    let mut selection = RetainedSelection::new();
    selection.sync(
        &["first".to_string()],
        std::slice::from_ref(&first),
        selection_key,
    );
    selection.sync(
        &["first".to_string(), "second".to_string()],
        std::slice::from_ref(&second),
        selection_key,
    );
    selection.deselect(&["first".to_string()]);
    assert_eq!(selection.keys(), ["second"]);
    selection.clear();
    assert!(selection.is_empty());
    assert_eq!(selection.len(), 0);
}

#[test]
fn retained_selection_uses_fresh_data_for_current_rows() {
    let first = SelectionItem {
        id: "first",
        state: "queued",
    };
    let updated = SelectionItem {
        id: "first",
        state: "success",
    };
    let mut selection = RetainedSelection::new();
    selection.sync(&["first".to_string()], &[first], selection_key);
    assert_eq!(
        selection.selected_items(std::slice::from_ref(&updated), selection_key),
        vec![updated]
    );
}

#[test]
fn retained_selection_ignores_keys_absent_from_current_data() {
    let first = SelectionItem {
        id: "first",
        state: "queued",
    };
    let mut selection = RetainedSelection::new();
    selection.sync(&["missing".to_string()], &[first], selection_key);
    assert!(selection.is_empty());
    assert!(selection.keys().is_empty());
}

#[test]
fn select_all_never_marks_an_empty_page_as_selected() {
    assert!(!all_rows_selected(&BTreeSet::new(), &[]));
    let selected: BTreeSet<String> = ["a".to_string()].into_iter().collect();
    assert!(!all_rows_selected(&selected, &[]));
    assert!(!all_rows_selected(
        &selected,
        &["a".to_string(), "b".to_string()]
    ));
}

#[test]
fn visibility_key_matches_the_upstream_local_storage_name() {
    assert_eq!(
        column_visibility_key("common:dagRun"),
        "dataTable:common:dagRun:columnVisibility"
    );
}

#[test]
fn stored_visibility_wins_but_unhideable_and_unknown_columns_are_dropped() {
    let columns = [("name", true), ("owner", true), ("select", false)];
    let initial = BTreeMap::from([
        ("name".to_string(), false),
        ("owner".to_string(), true),
        ("select".to_string(), false),
    ]);
    let stored = BTreeMap::from([
        ("name".to_string(), true),
        ("select".to_string(), false),
        ("removed".to_string(), false),
    ]);
    let merged = merge_column_visibility(&columns, &initial, &stored);
    assert_eq!(
        merged,
        BTreeMap::from([("name".to_string(), true), ("owner".to_string(), true)])
    );
    assert!(is_column_visible(&merged, "name"));
    assert!(is_column_visible(&merged, "select"));
    assert!(is_column_visible(&merged, "not-in-the-map"));
}

#[test]
fn visibility_round_trips_through_the_storage_trait() {
    let mut storage = MemoryStorage::new();
    let visibility = BTreeMap::from([("added".to_string(), false)]);
    store_column_visibility(&mut storage, "task", &visibility);
    assert_eq!(
        storage.get(&column_visibility_key("task")),
        Some(r#"{"added":false}"#.to_string())
    );
    assert_eq!(load_column_visibility(&storage, "task"), visibility);
    assert!(load_column_visibility(&storage, "other").is_empty());

    storage.insert(column_visibility_key("broken"), "nope");
    assert!(load_column_visibility(&storage, "broken").is_empty());
}

#[test]
fn sorting_persists_at_the_pathname_scoped_key() {
    let mut storage = MemoryStorage::new();
    let sorting = vec![sort("dag_id", true), sort("owner", false)];
    store_table_sorting(&mut storage, "/dags", &sorting);
    assert!(storage.get("dags-table-sort").is_some());
    assert_eq!(load_table_sorting(&storage, "/dags"), sorting);
    assert!(load_table_sorting(&storage, "/other").is_empty());

    storage.insert("dags-table-sort", "not json");
    assert!(load_table_sorting(&storage, "/dags").is_empty());
}

#[test]
fn number_formatting_groups_thousands() {
    assert_eq!(format_number(0), "0");
    assert_eq!(format_number(1), "1");
    assert_eq!(format_number(999), "999");
    assert_eq!(format_number(1_000), "1,000");
    assert_eq!(format_number(50_000), "50,000");
    assert_eq!(format_number(1_234_567), "1,234,567");
}

#[test]
fn page_count_and_range_match_ark_with_one_sibling() {
    assert_eq!(total_pages(0, 10), 0);
    assert_eq!(total_pages(1, 10), 1);
    assert_eq!(total_pages(25, 10), 3);
    assert_eq!(total_pages(25, 0), 0);

    assert_eq!(page_items(1, 0, 1, 1), []);
    assert_eq!(page_items(1, 1, 1, 1), [PageItem::Page(1)]);
    assert_eq!(
        page_items(3, 5, 1, 1),
        [
            PageItem::Page(1),
            PageItem::Page(2),
            PageItem::Page(3),
            PageItem::Page(4),
            PageItem::Page(5)
        ]
    );
    assert_eq!(
        page_items(1, 20, 1, 1),
        [
            PageItem::Page(1),
            PageItem::Page(2),
            PageItem::Page(3),
            PageItem::Page(4),
            PageItem::Page(5),
            PageItem::Ellipsis,
            PageItem::Page(20)
        ]
    );
    assert_eq!(
        page_items(10, 20, 1, 1),
        [
            PageItem::Page(1),
            PageItem::Ellipsis,
            PageItem::Page(9),
            PageItem::Page(10),
            PageItem::Page(11),
            PageItem::Ellipsis,
            PageItem::Page(20)
        ]
    );
    assert_eq!(
        page_items(20, 20, 1, 1),
        [
            PageItem::Page(1),
            PageItem::Ellipsis,
            PageItem::Page(16),
            PageItem::Page(17),
            PageItem::Page(18),
            PageItem::Page(19),
            PageItem::Page(20)
        ]
    );
}

#[test]
fn pagination_and_cap_flags_follow_the_upstream_conditions() {
    assert!(has_cursor_pagination(Some("next"), None));
    assert!(has_cursor_pagination(None, Some("prev")));
    assert!(!has_cursor_pagination(None, None));

    assert!(!has_offset_pagination(None, 0, 2, false));
    assert!(has_offset_pagination(Some(25), 0, 10, false));
    assert!(!has_offset_pagination(Some(2), 0, 2, false));
    assert!(has_offset_pagination(Some(2), 1, 2, false));
    assert!(!has_offset_pagination(Some(25), 0, 10, true));

    assert!(is_capped(Some(50_000), Some(50_000)));
    assert!(!is_capped(Some(49_999), Some(50_000)));
    assert!(!is_capped(None, Some(50_000)));
}

#[test]
fn url_state_reads_url_then_default_then_stored_sorting() {
    let mut storage = MemoryStorage::new();
    store_table_sorting(&mut storage, "/dags", &[sort("name", true)]);
    let url = TableUrlState::new(50);

    let state = url.read(&QueryParams::new(), "/dags", &storage);
    assert_eq!(state.page_index, 0);
    assert_eq!(state.page_size, 50);
    assert_eq!(state.sorting, [sort("name", true)]);

    let params = QueryParams::parse("offset=2&limit=25&sort=-dag_id&sort=owner");
    let state = url.read(&params, "/dags", &storage);
    assert_eq!(state.page_index, 2);
    assert_eq!(state.page_size, 25);
    assert_eq!(state.sorting, [sort("dag_id", true), sort("owner", false)]);

    let explicit = url.with_default_sorting(vec![sort("id", false)]);
    let state = explicit.read(&QueryParams::new(), "/dags", &storage);
    assert_eq!(state.sorting, [sort("id", false)]);
}

#[test]
fn url_state_writes_the_upstream_query_and_keeps_cursor_and_sorting() {
    let mut storage = MemoryStorage::new();
    let url = TableUrlState::new(50);
    let mut params = QueryParams::parse("filter=x&sort=old&limit=99&offset=4&cursor=old");
    let state = TableState {
        page_index: 2,
        page_size: 25,
        cursor: Some("abc".to_string()),
        sorting: vec![sort("dag_id", true), sort("owner", false)],
    };
    url.write(&mut params, &state, "/dags", &mut storage);

    assert_eq!(
        params.to_query_string(),
        "filter=x&limit=25&offset=2&cursor=abc&sort=-dag_id&sort=owner"
    );
    assert_eq!(
        load_table_sorting(&storage, "/dags"),
        [sort("dag_id", true), sort("owner", false)]
    );

    let defaults = TableState {
        page_index: TableDefaults::default().page_index,
        page_size: TableDefaults::default().page_size,
        cursor: None,
        sorting: Vec::new(),
    };
    url.write(&mut params, &defaults, "/dags", &mut storage);
    assert_eq!(params.to_query_string(), "filter=x");
    assert!(load_table_sorting(&storage, "/dags").is_empty());
}

#[test]
fn url_state_round_trips_and_keeps_the_cursor() {
    let mut storage = MemoryStorage::new();
    let url = TableUrlState::new(25);
    let state = TableState {
        page_index: 3,
        page_size: 25,
        cursor: Some("next-token".to_string()),
        sorting: vec![sort("logical_date", true)],
    };
    let mut params = QueryParams::new();
    url.write(&mut params, &state, "/dag_runs", &mut storage);
    let read = url.read(&params, "/dag_runs", &storage);
    assert_eq!(read, state);
    assert_eq!(params.get(QueryKey::Cursor), Some("next-token"));
}
