//! FND-06 `table`: the Airflow 3.4.0 DataTable for the Dioxus UI.
//!
//! The module keeps the state engine ([`model`]), the URL/localStorage
//! synchronization ([`url_state`]) and the renderer ([`DataTable`]) separate so
//! the toggle and paging rules are unit-testable without a browser.
//!
//! Sources:
//! - `airflow-core/src/airflow/ui/src/components/DataTable/DataTable.tsx`
//! - `DataTable/TableList.tsx`, `CardList.tsx`, `FilterMenuButton.tsx`,
//!   `ToggleTableDisplay.tsx`, `skeleton.tsx`, `types.ts`, `searchParams.ts`
//! - `DataTable/useTableUrlState.ts`, `useRowSelection.tsx`

mod data_table;
mod model;
mod url_state;

pub use data_table::{DataTable, DataTableColumn, DataTableRow, TableDisplay, TableLabels};
pub use model::{
    DEFAULT_PAGE_SIZE, PageItem, RetainedSelection, all_rows_selected, column_visibility_key,
    format_number, has_cursor_pagination, has_offset_pagination, is_capped, is_column_visible,
    load_column_visibility, load_table_sorting, merge_column_visibility, next_sorting, page_items,
    select_all_rows, selection_keys, sort_desc, sort_index, store_column_visibility,
    store_table_sorting, toggle_selected, total_pages,
};
pub use url_state::TableUrlState;
