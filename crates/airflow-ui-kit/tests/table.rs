//! SSR coverage for the DataTable markup and recipes.

use std::collections::BTreeMap;

use airflow_ui_api::{Sort, TableState};
use airflow_ui_kit::{COMPONENTS_CSS, DataTable, DataTableColumn, DataTableRow, TableDisplay};
use dioxus::prelude::*;

fn render(element: Element) -> String {
    dioxus_ssr::render_element(element)
}

fn column(id: &str, title: &str) -> DataTableColumn {
    DataTableColumn::text(id, title)
}

fn wide_columns() -> Vec<DataTableColumn> {
    vec![
        column("name", "Name"),
        column("owner", "Owner"),
        column("state", "State"),
        column("duration", "Duration"),
        column("start_date", "Start date"),
        column("end_date", "End date"),
    ]
}

fn row(id: &str, name: &str, owner: &str) -> DataTableRow {
    DataTableRow::new(
        id,
        vec![rsx! { "{name}" }, rsx! { "{owner}" }, rsx! { "success" }],
    )
}

fn state(page_index: usize, page_size: usize, sorting: Vec<Sort>) -> TableState {
    TableState {
        page_index,
        page_size,
        cursor: None,
        sorting,
    }
}

#[test]
fn renders_headers_rows_and_cell_test_ids() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name"), column("owner", "Owner")],
            rows: vec![row("1", "John Doe", "alice"), row("2", "Jane Doe", "bob")],
            model_name: "task".to_string(),
            total: Some(2),
            state: Some(state(0, 10, vec![])),
        }
    });

    assert!(html.contains(r#"data-testid="table-list""#), "{html}");
    assert!(html.contains(r#"data-testid="table-cell-name""#));
    assert!(html.contains("John Doe"));
    assert!(html.contains("Jane Doe"));
    assert!(html.contains(r#"scope="col""#));
    assert!(html.contains("<h2"));
    assert!(html.contains("2 task"));
}

#[test]
fn sortable_headers_render_direction_and_multi_sort_index() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name"), column("owner", "Owner")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            state: Some(state(
                0,
                10,
                vec![
                    Sort { id: "name".to_string(), desc: false },
                    Sort { id: "owner".to_string(), desc: true },
                ],
            )),
        }
    });

    assert!(html.contains(r#"aria-label="sorted ascending""#), "{html}");
    assert!(html.contains(r#"aria-label="sorted descending""#));
    assert!(html.contains(r#"data-testid="sort-index-name""#));
    assert!(html.contains(r#"data-testid="sort-index-owner""#));
    assert!(html.contains(">1</span>"));
    assert!(html.contains(">2</span>"));
}

#[test]
fn unsorted_headers_show_the_unsorted_icon() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            enable_multi_sort: true,
            state: Some(state(0, 10, vec![])),
        }
    });

    assert!(html.contains(r#"aria-label="unsorted""#));
    assert!(html.contains(r#"title="Shift-click to sort by multiple columns""#));
}

#[test]
fn non_sortable_headers_have_no_button() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name").not_sortable()],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
        }
    });

    assert!(html.contains("Name"));
    assert!(!html.contains("airflow-table-sort"));
}

#[test]
fn row_count_heading_handles_totals_caps_loading_and_hiding() {
    let capped = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            total: Some(50_000),
            total_entries_limit: Some(50_000),
        }
    });
    assert!(capped.contains("50,000+ task"), "{capped}");

    let without_total = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            model_name_no_count: Some("tasks".to_string()),
        }
    });
    assert!(without_total.contains(">tasks</h2>"), "{without_total}");

    let loading = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![],
            model_name: "task".to_string(),
            total: Some(3),
            is_loading: true,
        }
    });
    assert!(loading.contains(">task</h2>"), "{loading}");
    assert!(!loading.contains("3 task"));

    let hidden = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            hide_row_count_heading: true,
        }
    });
    assert!(!hidden.contains("<h2"), "{hidden}");
    assert!(!hidden.contains("data-table-header"));
}

#[test]
fn empty_state_keeps_headers_and_spans_every_column() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name"), column("owner", "Owner").not_hideable()],
            rows: vec![],
            model_name: "task".to_string(),
            total: Some(0),
        }
    });

    assert!(html.contains(r#"data-testid="table-no-rows""#), "{html}");
    assert!(html.contains("colspan=\"2\""));
    assert!(html.contains("No task found"));
    assert!(html.contains("Owner"));
}

#[test]
fn custom_empty_message_replaces_the_default() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![],
            model_name: "task".to_string(),
            no_rows_message: rsx! { "nothing here" },
        }
    });

    assert!(html.contains("nothing here"));
    assert!(!html.contains("No task found"));
}

#[test]
fn loading_renders_one_skeleton_per_visible_cell() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name"), column("owner", "Owner")],
            rows: vec![],
            model_name: "task".to_string(),
            is_loading: true,
            skeleton_count: 3,
        }
    });

    assert_eq!(
        html.matches(r#"data-testid="skeleton""#).count(),
        6,
        "{html}"
    );
}

#[test]
fn card_mode_renders_cards_and_hides_the_table() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![
                DataTableRow::new("1", vec![]).with_card(rsx! { "card one" }),
                DataTableRow::new("2", vec![]).with_card(rsx! { "card two" }),
            ],
            model_name: "task".to_string(),
            display_mode: TableDisplay::Card,
        }
    });

    assert!(html.contains(r#"data-testid="card-list""#), "{html}");
    assert!(html.contains("card one"));
    assert!(html.contains("card two"));
    assert!(!html.contains(r#"data-testid="table-list""#));
}

#[test]
fn card_mode_falls_back_to_the_table_without_card_elements() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            display_mode: TableDisplay::Card,
        }
    });

    assert!(html.contains(r#"data-testid="table-list""#), "{html}");
    assert!(!html.contains(r#"data-testid="card-list""#));
}

#[test]
fn card_mode_empty_and_loading_states_use_the_card_surface() {
    let empty = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![],
            model_name: "task".to_string(),
            display_mode: TableDisplay::Card,
        }
    });
    assert!(empty.contains(r#"data-testid="card-no-rows""#), "{empty}");
    assert!(empty.contains("No task found"));

    let loading = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![],
            model_name: "task".to_string(),
            display_mode: TableDisplay::Card,
            is_loading: true,
            skeleton_count: 2,
        }
    });
    assert!(loading.contains(r#"data-testid="card-list""#));
    assert_eq!(loading.matches(r#"data-testid="skeleton""#).count(), 2);
}

#[test]
fn columns_menu_defaults_to_more_than_five_columns() {
    let wide = render(rsx! {
        DataTable {
            columns: wide_columns(),
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
        }
    });
    assert!(
        wide.contains(r#"aria-label="Filter table columns""#),
        "{wide}"
    );

    let narrow = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name"), column("owner", "Owner")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
        }
    });
    assert!(!narrow.contains(r#"aria-label="Filter table columns""#));

    let forced = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name"), column("owner", "Owner")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            show_columns_menu: Some(true),
        }
    });
    assert!(forced.contains(r#"aria-label="Filter table columns""#));

    let hidden = render(rsx! {
        DataTable {
            columns: wide_columns(),
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            show_columns_menu: Some(false),
        }
    });
    assert!(!hidden.contains(r#"aria-label="Filter table columns""#));

    let cards = render(rsx! {
        DataTable {
            columns: wide_columns(),
            rows: vec![DataTableRow::new("1", vec![]).with_card(rsx! { "card" })],
            model_name: "task".to_string(),
            display_mode: TableDisplay::Card,
        }
    });
    assert!(!cards.contains(r#"aria-label="Filter table columns""#));
}

#[test]
fn columns_menu_counts_the_selection_and_expander_columns() {
    let html = render(rsx! {
        DataTable {
            columns: vec![
                column("one", "One"),
                column("two", "Two"),
                column("three", "Three"),
                column("four", "Four"),
                column("five", "Five"),
            ],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            selectable: true,
        }
    });

    assert!(
        html.contains(r#"aria-label="Filter table columns""#),
        "{html}"
    );
}

#[test]
fn column_menu_mounts_its_items_only_when_open() {
    let html = render(rsx! {
        DataTable {
            columns: vec![
                column("name", "Name").not_hideable(),
                column("owner", "Owner"),
                column("state", "State"),
            ],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            show_columns_menu: Some(true),
        }
    });

    // The React `Menu.Content` is not mounted closed; the trigger is an icon button.
    assert!(
        html.contains(r#"aria-label="Filter table columns""#),
        "{html}"
    );
    // The reference menu is portalled and unmounted while closed; the style/geometry parity
    // snapshot must not find its items in the initial DOM.
    assert!(
        !html.contains(r#"data-testid="column-toggle-owner""#),
        "{html}"
    );
    assert!(!html.contains(r#"data-testid="column-toggle-state""#));
    assert!(html.contains(r#"aria-haspopup="true""#), "{html}");
    assert!(
        !html.contains(r#"aria-label="Filter table columns owner""#),
        "{html}"
    );
    assert!(!html.contains("airflow-menu-content"), "{html}");
}

#[test]
fn initial_visibility_hides_columns_and_unhideable_columns_always_show() {
    let html = render(rsx! {
        DataTable {
            columns: vec![
                column("name", "Name").not_hideable(),
                column("owner", "Owner"),
            ],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            initial_column_visibility: BTreeMap::from([
                ("name".to_string(), false),
                ("owner".to_string(), false),
            ]),
        }
    });

    assert!(html.contains("Name"), "{html}");
    assert!(!html.contains("Owner"));
}

#[test]
fn header_slots_render_in_upstream_order() {
    let html = render(rsx! {
        DataTable {
            columns: wide_columns(),
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            total: Some(1),
            heading_extra: rsx! { span { "heading extra" } },
            filter_actions: rsx! { button { "filter slot" } },
            presentation_actions: rsx! { button { "presentation slot" } },
            primary_actions: rsx! { button { "primary slot" } },
        }
    });

    assert!(
        html.contains(r#"data-testid="data-table-header""#),
        "{html}"
    );
    assert!(html.contains("1 task"));
    assert!(html.contains("heading extra"));
    let filter = html.find("filter slot").unwrap();
    let primary = html.find("primary slot").unwrap();
    let presentation = html.find("presentation slot").unwrap();
    let columns = html.find("Filter table columns").unwrap();
    assert!(filter < primary);
    assert!(primary < presentation);
    assert!(presentation < columns);
}

#[test]
fn header_slots_render_when_the_heading_is_hidden() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![],
            model_name: "task".to_string(),
            hide_row_count_heading: true,
            heading_extra: rsx! { span { "heading extra" } },
            filter_actions: rsx! { button { "filter slot" } },
            presentation_actions: rsx! { button { "presentation slot" } },
            primary_actions: rsx! { button { "primary slot" } },
        }
    });

    assert!(
        html.contains(r#"data-testid="data-table-header""#),
        "{html}"
    );
    assert!(!html.contains("<h2"));
    assert!(html.contains("heading extra"));
    assert!(html.contains("filter slot"));
}

#[component]
fn DisplayToggleHarness() -> Element {
    rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            show_display_toggle: true,
            on_display_toggle_change: move |_| {},
        }
    }
}

#[test]
fn display_toggle_renders_both_icons_when_enabled() {
    let html = render(rsx! { DisplayToggleHarness {} });

    assert!(html.contains(r#"aria-label="Show card view""#), "{html}");
    assert!(html.contains(r#"aria-label="Show table view""#));
    assert!(html.contains("airflow-button-group"));
}

#[test]
fn offset_pagination_renders_pages_and_prev_next_state() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![
                row("1", "John Doe", "alice"),
                row("2", "Jane Doe", "bob"),
                row("3", "Jim Doe", "carol"),
            ],
            model_name: "task".to_string(),
            total: Some(25),
            state: Some(state(0, 10, vec![])),
        }
    });

    assert!(html.contains(r#"data-testid="page-1""#), "{html}");
    assert!(html.contains(r#"data-testid="page-2""#));
    assert!(html.contains(r#"data-testid="page-3""#));
    assert!(html.contains(r#"aria-current="page""#));
    assert!(html.contains(r#"data-testid="prev""#));
    assert!(html.contains(r#"data-testid="next""#));
}

#[test]
fn offset_pagination_is_hidden_when_the_first_page_holds_everything() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice"), row("2", "Jane Doe", "bob")],
            model_name: "task".to_string(),
            total: Some(2),
            state: Some(state(0, 10, vec![])),
        }
    });

    assert!(!html.contains("airflow-pagination"), "{html}");
}

#[test]
fn cursor_pagination_uses_plain_prev_next_buttons() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            next_cursor: Some("next".to_string()),
            previous_cursor: None,
            total: Some(2),
            state: Some(state(0, 10, vec![])),
        }
    });

    assert!(html.contains("airflow-pagination--cursor"), "{html}");
    assert!(html.contains(r#"data-testid="prev""#));
    assert!(html.contains(r#"data-testid="next""#));
    assert!(!html.contains(r#"data-testid="page-1""#));
}

#[test]
fn selection_renders_header_and_row_checkboxes() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice"), row("2", "Jane Doe", "bob")],
            model_name: "task".to_string(),
            selectable: true,
            selected_rows: vec!["1".to_string()],
        }
    });

    assert!(html.contains(r#"aria-label="Select all rows""#), "{html}");
    assert!(html.contains(r#"aria-label="Select row 1""#));
    assert!(html.contains(r#"aria-label="Select row 2""#));
    assert!(html.contains("airflow-table-select"));
    assert_eq!(html.matches(r#"class="airflow-table-row""#).count(), 2);
}

#[test]
fn expanded_rows_render_their_sub_component_under_the_row() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![
                DataTableRow::new("1", vec![rsx! { "John Doe" }])
                    .with_sub_row(rsx! { "details of John" }),
                DataTableRow::new("2", vec![rsx! { "Jane Doe" }])
                    .with_sub_row(rsx! { "details of Jane" }),
            ],
            model_name: "task".to_string(),
            expandable: true,
            initially_expanded: vec!["1".to_string()],
        }
    });

    assert_eq!(html.matches(r#"data-testid="table-sub-row""#).count(), 1);
    assert_eq!(html.matches(r#"class="airflow-table-row""#).count(), 2);
    assert!(html.contains("details of John"));
    assert!(!html.contains("details of Jane"));
    assert!(html.contains(r#"aria-expanded="true""#));
    assert!(html.contains(r#"aria-expanded="false""#));
}

#[test]
fn error_message_renders_between_the_header_and_the_table() {
    let html = render(rsx! {
        DataTable {
            columns: vec![column("name", "Name")],
            rows: vec![row("1", "John Doe", "alice")],
            model_name: "task".to_string(),
            error_message: rsx! { div { "boom" } },
        }
    });

    let header = html.find("data-table-header").unwrap();
    let error = html.find("boom").unwrap();
    let table = html.find("table-list").unwrap();
    assert!(header < error);
    assert!(error < table);
}

#[test]
fn stylesheet_ships_the_table_recipes() {
    for selector in [
        ".airflow-data-table",
        ".airflow-table",
        ".airflow-table tbody tr.airflow-table-row:hover > td",
        ".airflow-table-sort",
        ".airflow-skeleton",
        ".airflow-checkbox-control",
        ".airflow-menu-content",
        ".airflow-pagination",
    ] {
        assert!(
            COMPONENTS_CSS.contains(selector),
            "missing {selector} in components stylesheet"
        );
    }
}
